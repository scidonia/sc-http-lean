/-
  C9a-e: the pinned `serveH1CarrierGroupPinnedStreaming` route and the caller-owned `serveH1SinglePinnedBuffered` route apply the caller's
  configured request limits and refuse a request that
  exceeds them at the boundary the limit governs.

  Actor: a package consumer that supplies its own handler context and `PinnedStreamingHandler` for the
  pinned `serveH1CarrierGroupPinnedStreaming` route, and that owns the caller's loop, executor, and `ServerContext` created
  through `ServerContext.create` for the caller-owned route, together with a repository-local
  loopback client.

  Boundary: the public pinned `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming` route on its own carrier group, and the
  public `HttpServerLeanin.serveH1SinglePinnedBuffered` route called on the owning thread of the same
  `Runtime.withCarrierLoop` continuation that created the context, with the caller's
  `RequestLimits` passed as the route's optional argument and a harness recorder passed as
  `onBodyFailure`. The route binds and announces its listener; the check's client runs on a
  carrier loop of its own. Every observation is of a real TCP exchange on `127.0.0.1`; no
  internal adapter call, external network, model, or file is used. A `HarnessClock` supplies the
  shared route's pool controls with a fixed instant, so no assertion here observes elapsed time;
  the route binds and accepts on the caller's loop.

  Given: each route run starts a fresh route with its own executor, limits, handler, and handler
  results (the caller-owned run also builds its own loop and context, and the route binds its own
  listener). The handler records the target of every request it is invoked for and answers the
  in-limit control target with a finite, in-memory body. The caller-owned route's `onBodyFailure`
  records each contained per-connection body failure, so a scenario can assert that reporter
  fired for a refusal and stayed quiet otherwise. Each request is sent on its own fresh socket and
  every client is closed before the route returns. A request the route refuses before dispatch is
  followed by a distinct valid request on the same socket, so the route's closure is observed as
  end-of-stream rather than as a timeout.

  When and Then:
    C9a — with one configured `RequestLimits.maxHeadBytes`, the in-limit head control's parsed
          status and body equal its handler result, and a head one octet over the cap receives
          431, exactly one `Connection: close`, end-of-stream, and no handler invocation.
    C9b — with `maxHeaderFields := 1`, a one-field head control is served from its handler
          result, and a two-field head receives 431, exactly one close, end-of-stream, and no
          handler invocation.
    C9c — with `maxBodyBytes := some 3`, a `Content-Length: 3` control is served from its handler
          result, and a `Content-Length: 4` request receives 413, exactly one close,
          end-of-stream, and no handler invocation.
    C9d — with `maxBodyBytes := some 3`, a chunked three-octet control is served from its handler
          result, and a validly framed four-octet chunked request leaves the streaming handler's
          reader reporting the configured body-cap error after at most three decoded octets; that
          handler's response is suppressed and the socket closes without a status. On the
          buffered route the same request never reaches the handler and no response is written.
    C9e — with `maxHeaderFields := 2` and no body cap, a chunked control with a two-field request
          head and two trailers is served from its handler result. The same head with three
          trailers receives 431, exactly one close, end-of-stream, and no dispatch on the
          buffered route; the streaming route has dispatched already, so its reader reports the
          trailer field-limit error, the body never completes, its response is suppressed, and
          the socket closes without a status.

  Both routes produce the same outcomes where the outcome is defined before dispatch. The in-limit
  control in each run is the same-run affirmation of the route and response detectors.

  Why: a configured request limit is a promise about what the route reads, and a request over it
  must be refused at the boundary it governs rather than served.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-c9-check && lake exe http-server-leanin-c9-check'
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

namespace C9RequestLimitsContract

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

/-- An upper bound on a parsed count: the outcome passes when the observed count is at most the
bound. -/
def checkAtMost (label : String) (bound actual : Nat) : IO Bool :=
  if actual <= bound then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected at most {bound}, got {actual}"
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

/-! ## Reading one response from an open connection

  The decoder stops at exactly the framed end of a response. An end-of-stream before a complete
  response is reported with the number of response octets that arrived, so "no response was
  written" can be told apart from a partial response. A transport failure is neither. -/

/-- What one read of a response from an open connection produced. -/
inductive ReadOutcome where
  /-- A complete response, parsed to its framed end. -/
  | complete (response : ParsedResponse)
  /-- A receive on this connection reported end-of-stream (`none`) before a complete response
  arrived, after `received` response octets. Only this observation makes a connection closed. -/
  | closed (received : Nat) (detail : String)
  /-- A transport error, or bytes that are not a response this framing accepts. -/
  | failed (detail : String)

partial def readResponseLoop (client : LeanIn.Net.Tcp.Client)
    (state : Http.Wire.DecoderState) (body : ByteArray) (received : Nat) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      let bytes? ← LeanIn.Net.Tcp.recv client 65536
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
    match Http.Wire.Decoder.step {} state bytes with
    | .error error =>
        pure (.failed s!"the served response does not parse: {repr error}")
    | .terminal _ =>
        pure (.failed "the decoder reached a terminal state before a response completed")
    | .needMore next =>
        readResponseLoop client next body (received + bytes.size)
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
            readResponseLoop client next body (received + bytes.size)

/-- Read one response from an already-connected client, stopping at its framed end. -/
def readOneResponse (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  readResponseLoop client (Http.Wire.DecoderState.initialFor .get) ByteArray.empty 0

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
  | .ok none => pure (.closed 0 s!"{detail}; the stream ended")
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
connection's carrier with its result. The pinned handler's invocation record and body observation
are ordinary `IO`, so they cross to the shared side and back through the public crossings. -/
def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

/-- Serve `handler` through the public group-carrier `serveH1CarrierGroupPinnedStreaming` route on a fresh executor with the
caller's `limits`, run the client program on a carrier loop and executor of its own against the
published address, and return the client's result once the route and the client have both
finished. `connections` bounds the route's accepts, so every check-owned connection counts once. -/
def withPinnedRoute {α : Type} (limits : HttpServerLeanin.RequestLimits) (connections : Nat)
    (handler : HttpServerLeanin.PinnedStreamingHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH1CarrierGroupPinnedStreaming executor () 1 (LeanIn.Runtime.loopback 0) handler limits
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
  let outcome ←
    withPinnedRoute ({} : HttpServerLeanin.RequestLimits) 2 sentinelHandler client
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

/-! ## Client exchanges -/

/-- Open one fresh loopback connection, run `k` against it, and close it before returning. -/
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

/-- One request and its response on a fresh connection. -/
def openAndRead (port : Nat) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ReadOutcome :=
  withClient port fun client => sendThenRead client request

/-- One request and its response, then a distinct request on the same socket, on a fresh
connection. -/
def openAndReadWithFollowUp (port : Nat) (request followUp : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ReadOutcome × ReadOutcome) :=
  withClient port fun client => do
    let response ← sendThenRead client request
    let follow ← sendThenRead client followUp
    pure (response, follow)

/-- One route run with a refused request that is followed on its socket. -/
structure RefusalRun where
  control : ReadOutcome
  response : ReadOutcome
  followUp : ReadOutcome

/-- One route run whose over-limit request is expected to produce no response. -/
structure NoResponseRun where
  control : ReadOutcome
  response : ReadOutcome

def refusalClient (port : Nat) (control over followUp : ByteArray) :
    LeanIn.Task.EAsync IO.Error RefusalRun := do
  let controlOutcome ← openAndRead port control
  let (response, follow) ← openAndReadWithFollowUp port over followUp
  pure { control := controlOutcome, response := response, followUp := follow }

def noResponseClient (port : Nat) (control over : ByteArray) :
    LeanIn.Task.EAsync IO.Error NoResponseRun := do
  let controlOutcome ← openAndRead port control
  let response ← openAndRead port over
  pure { control := controlOutcome, response := response }

/-! ## Request bytes -/

/-- A valid HTTP/1.1 origin-form request head with `Host` and the given extra field lines. -/
def h1Request (target fields : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n" ++ fields ++ "\r\n").toUTF8

/-- A POST with a declared `Content-Length` and the body appended. -/
def fixedRequest (target body : String) : ByteArray :=
  let bytes := body.toUTF8
  (("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
    ++ toString bytes.size ++ "\r\n\r\n").toUTF8 ++ bytes)

/-- A POST with a chunked body. The size line is the body's octet count in decimal, which is its
hexadecimal spelling for the single-digit bodies these requests use. -/
def chunkedRequest (target body : String) : ByteArray :=
  let bytes := body.toUTF8
  (("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n"
    ++ toString bytes.size ++ "\r\n").toUTF8 ++ bytes ++ "\r\n0\r\n\r\n".toUTF8)

/-- A chunked POST with exactly `Host` and `Transfer-Encoding` in the head and the given trailer
field lines, each without its terminating CRLF. -/
def trailerRequest (target : String) (trailers : List String) : ByteArray :=
  let head := "POST " ++ target
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n"
  let trailerBlock := String.intercalate "\r\n" trailers ++ "\r\n"
  (head ++ "3\r\nabc\r\n0\r\n" ++ trailerBlock ++ "\r\n").toUTF8

/-- A GET head whose total octet count through the terminating CRLFCRLF is `totalBytes`, padded with an
`X-Pad` field line so its terminator does not occur earlier. -/
def paddedRequest (target : String) (totalBytes : Nat) : ByteArray :=
  let paddedPrefix := "GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Pad: "
  let paddedSuffix := "\r\n\r\n"
  let fixed := (paddedPrefix ++ paddedSuffix).toUTF8.size
  let pad := totalBytes - fixed
  (paddedPrefix ++ String.ofList (List.replicate pad 'a') ++ paddedSuffix).toUTF8

/-! ## Handlers -/

/-- The response any target the handler does not know receives, distinct from every in-limit
control response. -/
def unexpectedResponse (target : String) : Http.Server.Response :=
  { status := { code := 404 }
    body := some (finiteSource (("C9-unexpected-target:" ++ target).toUTF8)) }

/-- What one handler's pull of a live request body observed. -/
structure BodyObservation where
  target : String
  pieces : Array ByteArray
  sawEnd : Bool
  errorDetail : Option String

def observedBytes (observation : BodyObservation) : ByteArray :=
  observation.pieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty

/-- The pinned handler: record the target it was invoked for; answer the control target with the
valid response; drain the body of the drain target and return the candidate response; answer
anything else as unexpected. -/
def serveHandler (record : IO.Ref (Array String))
    (observation : IO.Ref (Option BodyObservation)) (validTarget : String)
    (validResponse : Http.Server.Response) (drainTarget : Option String)
    (candidateResponse : Http.Server.Response) :
    HttpServerLeanin.PinnedStreamingHandler Unit :=
  fun _context request => do
    let _ ← pinnedIO do
      let seen ← record.get
      record.set (seen.push request.head.target)
    if request.head.target == validTarget then
      pure validResponse
    else
      match drainTarget with
      | some target =>
          if request.head.target == target then do
            let mut pieces : Array ByteArray := #[]
            let mut sawEnd := false
            let mut errorDetail : Option String := none
            let mut finished := false
            while !finished do
              match ← request.body.next with
              | .piece piece => pieces := pieces.push piece
              | .end =>
                  sawEnd := true
                  finished := true
              | .error detail =>
                  errorDetail := some detail
                  finished := true
            let _ ← pinnedIO (observation.set (some
              { target := request.head.target
                pieces := pieces
                sawEnd := sawEnd
                errorDetail := errorDetail }))
            pure candidateResponse
          else pure (unexpectedResponse request.head.target)
      | none => pure (unexpectedResponse request.head.target)

/-- The caller-owned handler's target record, lifted into the handler's task effect. -/
def recordTarget (record : IO.Ref (Array String)) (target : String) :
    LeanIn.Task.EAsync IO.Error Unit :=
  let action : IO Unit := do
    let seen ← record.get
    record.set (seen.push target)
  monadLift action

/-- The caller-owned handler: the same record and answers as the pinned one. -/
def sharedHandler (record : IO.Ref (Array String)) (validTarget : String)
    (validResponse : Http.Server.Response) :
    HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
  fun _context request => do
    recordTarget record request.head.target
    if request.head.target == validTarget then pure validResponse
    else pure (unexpectedResponse request.head.target)

/-! ## Assertions shared by the limit scenarios -/

/-- The in-limit control: its parsed status and body are the exact handler result built for the
control target, and the handler recorded an invocation for that target. -/
def checkValid (routeName label : String) (validTarget : String)
    (validResponse : Http.Server.Response) (seen : Array String)
    (outcome : ReadOutcome) : IO Bool := do
  let responseOk ←
    match outcome with
    | .complete parsed => do
        let expectedBody ←
          match validResponse.body with
          | none => pure ByteArray.empty
          | some source => drainSource source
        let statusOk ← checkEq
          s!"{routeName}: the {label} control status is its handler result's status"
          validResponse.status.code parsed.statusCode
        let bodyOk ← checkEqBytes
          s!"{routeName}: the {label} control body is the bytes its handler source yields"
          expectedBody parsed.body
        pure (statusOk && bodyOk)
    | .closed received detail => do
        reportFailure s!"{routeName}: the {label} control response parses"
          s!"no response arrived ({received} bytes): {detail}"
        pure false
    | .failed detail => do
        reportFailure s!"{routeName}: the {label} control response parses" detail
        pure false
  let dispatchOk ←
    if seen.contains validTarget then do
      IO.println s!"PASS {routeName}: the handler recorded the {label} control request"
      pure true
    else do
      reportFailure s!"{routeName}: the handler recorded the {label} control request"
        "the handler recorded no invocation for the control target"
      pure false
  pure (responseOk && dispatchOk)

/-- A promised refusal status, the route's single close field, the closed follow-up, and the
absence of any handler invocation for the refused target. -/
def checkRefused (routeName caseName : String) (expectedStatus : Nat) (target : String)
    (seen : Array String) (run : RefusalRun) : IO Bool := do
  let statusOk ←
    match run.response with
    | .complete parsed =>
        checkEq s!"{routeName}: the {caseName} request is refused with status {expectedStatus}"
          expectedStatus parsed.statusCode
    | .closed received detail => do
        reportFailure s!"{routeName}: the {caseName} request is refused with status {expectedStatus}"
          s!"no response arrived ({received} bytes): {detail}"
        pure false
    | .failed detail => do
        reportFailure s!"{routeName}: the {caseName} request is refused with status {expectedStatus}"
          detail
        pure false
  let closeOk ←
    match run.response with
    | .complete parsed =>
        checkOneCloseField
          s!"{routeName}: the {caseName} refusal carries exactly one Connection: close"
          parsed.headers
    | .closed received detail => do
        reportFailure s!"{routeName}: the {caseName} refusal carries exactly one Connection: close"
          s!"no response arrived ({received} bytes): {detail}"
        pure false
    | .failed detail => do
        reportFailure s!"{routeName}: the {caseName} refusal carries exactly one Connection: close"
          detail
        pure false
  let followOk ←
    match run.followUp with
    | .closed _ _ => do
        IO.println
          s!"PASS {routeName}: the {caseName} refusal ends instead of serving the follow-up"
        pure true
    | .failed detail => do
        reportFailure s!"{routeName}: the {caseName} refusal ends instead of serving the follow-up"
          s!"the follow-up did not observe end-of-stream: {detail}"
        pure false
    | .complete second => do
        reportFailure s!"{routeName}: the {caseName} refusal ends instead of serving the follow-up"
          s!"the follow-up was served a second response with status {second.statusCode}"
        pure false
  let dispatchOk ←
    if seen.contains target then do
      reportFailure s!"{routeName}: the {caseName} request never reaches the handler"
        "the handler recorded an invocation for the refused request"
      pure false
    else do
      IO.println s!"PASS {routeName}: the {caseName} request never reaches the handler"
      pure true
  pure (statusOk && closeOk && followOk && dispatchOk)

/-- The over-limit request produced no response at all: the peer ended the stream before any
response octet. -/
def checkNoResponseBytes (routeName caseName : String) (outcome : ReadOutcome) : IO Bool := do
  let label :=
    s!"{routeName}: the {caseName} response is suppressed and the socket closes without a status"
  match outcome with
  | .closed received _ =>
      if received == 0 then do
        IO.println s!"PASS {label}"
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

/-- One handler invocation marker for a target. -/
def checkDispatched (label target : String) (seen : Array String) : IO Bool := do
  if seen.contains target then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"the handler recorded no invocation for {reprStr target}"
    pure false

/-! ## Which public route a run exercises -/

inductive RouteKind where
  | serving
  | shared
deriving Repr, BEq

def routeName (kind : RouteKind) (scenario : String) : String :=
  match kind with
  | .serving => s!"{scenario} (serve)"
  | .shared => s!"{scenario} (serveShared)"

/-- Serve one scenario's route by kind: the pinned `serveH1CarrierGroupPinnedStreaming` route on its own carrier group, or the
caller-owned route on the caller's loop, which binds its own listener. Every scenario opens
exactly two connections: its in-limit control and its over-limit request. The returned pair is
the client's value and the per-connection body failures the caller-owned route contained (empty
for the pinned route, which has no such reporter). -/
def withRoute {α : Type} (kind : RouteKind) (limits : HttpServerLeanin.RequestLimits)
    (servingHandler : HttpServerLeanin.PinnedStreamingHandler Unit)
    (sharedHandler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256))
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error (α × Array IO.Error)) :=
  match kind with
  | .serving => do
      match ← withPinnedRoute limits 2 servingHandler client with
      | .ok value => pure (.ok (value, #[]))
      | .error error => pure (.error error)
  | .shared => withServedRoute 2 sharedHandler client limits

/-! ## C9a — the request-head byte cap -/

def c9aControlTarget (routePath : String) : String := routePath ++ "/control"

def c9aOverTarget (routePath : String) : String := routePath ++ "/over-cap"

def c9aControlRequest (routePath : String) : ByteArray :=
  h1Request (c9aControlTarget routePath) ""

/-- The configured head-byte cap: the control head's own octet count plus room for the over-limit
head's field line, so the control fits and the over-limit head can be exactly one octet over. -/
def c9aMaxHeadBytes (routePath : String) : Nat :=
  (c9aControlRequest routePath).size + 32

/-- A head one octet over the configured cap, whose terminator lies past the cap. -/
def c9aOverRequest (routePath : String) : ByteArray :=
  paddedRequest (c9aOverTarget routePath) (c9aMaxHeadBytes routePath + 1)

def runC9a (kind : RouteKind) : IO Bool := do
  let name := routeName kind "C9a"
  let routePath :=
    match kind with
    | .serving => "/c9a-serve"
    | .shared => "/c9a-shared"
  let controlTarget := c9aControlTarget routePath
  let overTarget := c9aOverTarget routePath
  let controlRequest := c9aControlRequest routePath
  let overRequest := c9aOverRequest routePath
  let followRequest := h1Request (routePath ++ "/follow-up") ""
  let limits : HttpServerLeanin.RequestLimits := { maxHeadBytes := c9aMaxHeadBytes routePath }
  let validResponse : Http.Server.Response :=
    { status := { code := 200 }
      body := some (finiteSource (("C9a-response:" ++ controlTarget).toUTF8)) }
  let record ← IO.mkRef (#[] : Array String)
  let observation ← IO.mkRef (none : Option BodyObservation)
  let servingHandler :=
    serveHandler record observation controlTarget validResponse none validResponse
  let sharedRouteHandler := sharedHandler record controlTarget validResponse
  match ← withRoute kind limits servingHandler sharedRouteHandler
      (fun port => refusalClient port controlRequest overRequest followRequest) with
  | .error error => do
      reportFailure s!"{name}: the route completes its limit exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok (run, failures) => do
      let failuresOk ← checkBodyFailures
        s!"{name}: no connection body failure is contained" 0 failures
      let seen ← record.get
      let validOk ← checkValid name "head-byte in-limit" controlTarget validResponse seen run.control
      let overOk ← checkRefused name "over-cap head" 431 overTarget seen run
      pure (failuresOk && validOk && overOk)

/-! ## C9b — the request-head field-count cap -/

def c9bControlTarget (routePath : String) : String := routePath ++ "/control"

def c9bOverTarget (routePath : String) : String := routePath ++ "/over-fields"

def c9bControlRequest (routePath : String) : ByteArray :=
  h1Request (c9bControlTarget routePath) ""

def c9bOverRequest (routePath : String) : ByteArray :=
  h1Request (c9bOverTarget routePath) "X-Extra: 1\r\n"

def runC9b (kind : RouteKind) : IO Bool := do
  let name := routeName kind "C9b"
  let routePath :=
    match kind with
    | .serving => "/c9b-serve"
    | .shared => "/c9b-shared"
  let controlTarget := c9bControlTarget routePath
  let overTarget := c9bOverTarget routePath
  let controlRequest := c9bControlRequest routePath
  let overRequest := c9bOverRequest routePath
  let followRequest := h1Request (routePath ++ "/follow-up") ""
  let limits : HttpServerLeanin.RequestLimits := { maxHeaderFields := 1 }
  let validResponse : Http.Server.Response :=
    { status := { code := 200 }
      body := some (finiteSource (("C9b-response:" ++ controlTarget).toUTF8)) }
  let record ← IO.mkRef (#[] : Array String)
  let observation ← IO.mkRef (none : Option BodyObservation)
  let servingHandler :=
    serveHandler record observation controlTarget validResponse none validResponse
  let sharedRouteHandler := sharedHandler record controlTarget validResponse
  match ← withRoute kind limits servingHandler sharedRouteHandler
      (fun port => refusalClient port controlRequest overRequest followRequest) with
  | .error error => do
      reportFailure s!"{name}: the route completes its limit exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok (run, failures) => do
      let failuresOk ← checkBodyFailures
        s!"{name}: no connection body failure is contained" 0 failures
      let seen ← record.get
      let validOk ←
        checkValid name "field-count in-limit" controlTarget validResponse seen run.control
      let overOk ← checkRefused name "over-field head" 431 overTarget seen run
      pure (failuresOk && validOk && overOk)

/-! ## C9c — the fixed-length request-body cap -/

def c9cControlTarget (routePath : String) : String := routePath ++ "/control"

def c9cOverTarget (routePath : String) : String := routePath ++ "/over-body"

/-- The configured decoded-body cap these requests are built against. -/
def c9cMaxBodyBytes : Nat := 3

def c9cControlRequest (routePath : String) : ByteArray :=
  fixedRequest (c9cControlTarget routePath)
    (String.ofList (List.replicate c9cMaxBodyBytes 'a'))

def c9cOverRequest (routePath : String) : ByteArray :=
  fixedRequest (c9cOverTarget routePath)
    (String.ofList (List.replicate (c9cMaxBodyBytes + 1) 'a'))

def runC9c (kind : RouteKind) : IO Bool := do
  let name := routeName kind "C9c"
  let routePath :=
    match kind with
    | .serving => "/c9c-serve"
    | .shared => "/c9c-shared"
  let controlTarget := c9cControlTarget routePath
  let overTarget := c9cOverTarget routePath
  let controlRequest := c9cControlRequest routePath
  let overRequest := c9cOverRequest routePath
  let followRequest := h1Request (routePath ++ "/follow-up") ""
  let limits : HttpServerLeanin.RequestLimits := { maxBodyBytes := some c9cMaxBodyBytes }
  let validResponse : Http.Server.Response :=
    { status := { code := 200 }
      body := some (finiteSource (("C9c-response:" ++ controlTarget).toUTF8)) }
  let record ← IO.mkRef (#[] : Array String)
  let observation ← IO.mkRef (none : Option BodyObservation)
  let servingHandler :=
    serveHandler record observation controlTarget validResponse none validResponse
  let sharedRouteHandler := sharedHandler record controlTarget validResponse
  match ← withRoute kind limits servingHandler sharedRouteHandler
      (fun port => refusalClient port controlRequest overRequest followRequest) with
  | .error error => do
      reportFailure s!"{name}: the route completes its limit exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok (run, failures) => do
      let failuresOk ← checkBodyFailures
        s!"{name}: no connection body failure is contained" 0 failures
      let seen ← record.get
      let validOk ←
        checkValid name "in-limit body" controlTarget validResponse seen run.control
      let overOk ← checkRefused name "over-cap declared body" 413 overTarget seen run
      pure (failuresOk && validOk && overOk)

/-! ## C9d — the chunked decoded-body cap -/

def c9dControlTarget (routePath : String) : String := routePath ++ "/control"

def c9dOverTarget (routePath : String) : String := routePath ++ "/over-chunked"

/-- The configured decoded-body cap these requests are built against. -/
def c9dMaxBodyBytes : Nat := 3

def c9dControlRequest (routePath : String) : ByteArray :=
  chunkedRequest (c9dControlTarget routePath)
    (String.ofList (List.replicate c9dMaxBodyBytes 'a'))

def c9dOverRequest (routePath : String) : ByteArray :=
  chunkedRequest (c9dOverTarget routePath)
    (String.ofList (List.replicate (c9dMaxBodyBytes + 1) 'a'))

def c9dCandidateResponse (overTarget : String) : Http.Server.Response :=
  { status := { code := 200 }
    body := some (finiteSource (("C9d-candidate-response:" ++ overTarget).toUTF8)) }

def runC9dServe : IO Bool := do
  let name := routeName .serving "C9d"
  let routePath := "/c9d-serve"
  let controlTarget := c9dControlTarget routePath
  let overTarget := c9dOverTarget routePath
  let controlRequest := c9dControlRequest routePath
  let overRequest := c9dOverRequest routePath
  let limits : HttpServerLeanin.RequestLimits := { maxBodyBytes := some c9dMaxBodyBytes }
  let validResponse : Http.Server.Response :=
    { status := { code := 200 }
      body := some (finiteSource (("C9d-response:" ++ controlTarget).toUTF8)) }
  let candidateResponse := c9dCandidateResponse overTarget
  let record ← IO.mkRef (#[] : Array String)
  let observation ← IO.mkRef (none : Option BodyObservation)
  let servingHandler :=
    serveHandler record observation controlTarget validResponse
      (some overTarget) candidateResponse
  match ← withPinnedRoute limits 2 servingHandler
      (fun port => noResponseClient port controlRequest overRequest) with
  | .error error => do
      reportFailure s!"{name}: the route completes its limit exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok run => do
      let seen ← record.get
      let observed ← observation.get
      let validOk ← checkValid name "chunked in-limit" controlTarget validResponse seen run.control
      let dispatchedOk ← checkDispatched
        s!"{name}: the over-limit request reaches the streaming handler" overTarget seen
      let errorOk ←
        match observed with
        | none => do
            reportFailure s!"{name}: the streaming reader reports the configured body-cap error"
              "the handler recorded no body observation"
            pure false
        | some observation => do
            let expectedDetail :=
              s!"the request body exceeds the configured limit of {c9dMaxBodyBytes} bytes"
            match observation.errorDetail with
            | some detail =>
                if detail == expectedDetail && !observation.sawEnd then do
                  IO.println
                    s!"PASS {name}: the streaming reader reports the configured body-cap error"
                  pure true
                else do
                  reportFailure
                    s!"{name}: the streaming reader reports the configured body-cap error"
                    s!"got error {reprStr detail} and end {observation.sawEnd}"
                  pure false
            | none => do
                reportFailure
                  s!"{name}: the streaming reader reports the configured body-cap error"
                  "the reader reported no error"
                pure false
      let bytesOk ←
        match observed with
        | none => do
            reportFailure s!"{name}: the streaming reader exposes at most the configured cap"
              "the handler recorded no body observation"
            pure false
        | some observation =>
            checkAtMost
              s!"{name}: the streaming reader exposes at most the configured {c9dMaxBodyBytes} octets"
              c9dMaxBodyBytes (observedBytes observation).size
      let suppressedOk ← checkNoResponseBytes name "over-limit chunked" run.response
      pure (validOk && dispatchedOk && errorOk && bytesOk && suppressedOk)

def runC9dShared : IO Bool := do
  let name := routeName .shared "C9d"
  let routePath := "/c9d-shared"
  let controlTarget := c9dControlTarget routePath
  let overTarget := c9dOverTarget routePath
  let controlRequest := c9dControlRequest routePath
  let overRequest := c9dOverRequest routePath
  let limits : HttpServerLeanin.RequestLimits := { maxBodyBytes := some c9dMaxBodyBytes }
  let validResponse : Http.Server.Response :=
    { status := { code := 200 }
      body := some (finiteSource (("C9d-response:" ++ controlTarget).toUTF8)) }
  let record ← IO.mkRef (#[] : Array String)
  let observation ← IO.mkRef (none : Option BodyObservation)
  let servingHandler :=
    serveHandler record observation controlTarget validResponse none validResponse
  let sharedRouteHandler := sharedHandler record controlTarget validResponse
  match ← withRoute .shared limits servingHandler sharedRouteHandler
      (fun port => noResponseClient port controlRequest overRequest) with
  | .error error => do
      reportFailure s!"{name}: the route completes its limit exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok (run, failures) => do
      let failuresOk ← checkBodyFailures
        s!"{name}: exactly the over-limit chunked body is contained" 1 failures
      let seen ← record.get
      let validOk ← checkValid name "chunked in-limit" controlTarget validResponse seen run.control
      let dispatchOk ←
        if seen.contains overTarget then do
          reportFailure s!"{name}: the over-limit request never reaches the buffered handler"
            "the handler recorded an invocation for the over-limit request"
          pure false
        else do
          IO.println s!"PASS {name}: the over-limit request never reaches the buffered handler"
          pure true
      let suppressedOk ← checkNoResponseBytes name "over-limit chunked" run.response
      pure (failuresOk && validOk && dispatchOk && suppressedOk)

/-! ## C9e — the chunked trailer field-count cap -/

def c9eControlTarget (routePath : String) : String := routePath ++ "/control"

def c9eOverTarget (routePath : String) : String := routePath ++ "/over-trailers"

/-- The configured field-count cap these requests are built against. -/
def c9eMaxHeaderFields : Nat := 2

def c9eControlRequest (routePath : String) : ByteArray :=
  trailerRequest (c9eControlTarget routePath)
    (List.range c9eMaxHeaderFields |>.map fun index =>
      s!"X-Trailer-{index}: {index}")

def c9eOverRequest (routePath : String) : ByteArray :=
  trailerRequest (c9eOverTarget routePath)
    (List.range (c9eMaxHeaderFields + 1) |>.map fun index =>
      s!"X-Trailer-{index}: {index}")

def c9eCandidateResponse (overTarget : String) : Http.Server.Response :=
  { status := { code := 200 }
    body := some (finiteSource (("C9e-candidate-response:" ++ overTarget).toUTF8)) }

def runC9eShared : IO Bool := do
  let name := routeName .shared "C9e"
  let routePath := "/c9e-shared"
  let controlTarget := c9eControlTarget routePath
  let overTarget := c9eOverTarget routePath
  let controlRequest := c9eControlRequest routePath
  let overRequest := c9eOverRequest routePath
  let followRequest := h1Request (routePath ++ "/follow-up") ""
  let limits : HttpServerLeanin.RequestLimits := { maxHeaderFields := c9eMaxHeaderFields }
  let validResponse : Http.Server.Response :=
    { status := { code := 200 }
      body := some (finiteSource (("C9e-response:" ++ controlTarget).toUTF8)) }
  let record ← IO.mkRef (#[] : Array String)
  let observation ← IO.mkRef (none : Option BodyObservation)
  let servingHandler :=
    serveHandler record observation controlTarget validResponse none validResponse
  let sharedRouteHandler := sharedHandler record controlTarget validResponse
  match ← withRoute .shared limits servingHandler sharedRouteHandler
      (fun port => refusalClient port controlRequest overRequest followRequest) with
  | .error error => do
      reportFailure s!"{name}: the route completes its limit exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok (run, failures) => do
      let failuresOk ← checkBodyFailures
        s!"{name}: no connection body failure is contained" 0 failures
      let seen ← record.get
      let validOk ← checkValid name "trailer in-limit" controlTarget validResponse seen run.control
      let overOk ← checkRefused name "over-limit trailer section" 431 overTarget seen run
      pure (failuresOk && validOk && overOk)

def runC9eServe : IO Bool := do
  let name := routeName .serving "C9e"
  let routePath := "/c9e-serve"
  let controlTarget := c9eControlTarget routePath
  let overTarget := c9eOverTarget routePath
  let controlRequest := c9eControlRequest routePath
  let overRequest := c9eOverRequest routePath
  let limits : HttpServerLeanin.RequestLimits := { maxHeaderFields := c9eMaxHeaderFields }
  let validResponse : Http.Server.Response :=
    { status := { code := 200 }
      body := some (finiteSource (("C9e-response:" ++ controlTarget).toUTF8)) }
  let candidateResponse := c9eCandidateResponse overTarget
  let record ← IO.mkRef (#[] : Array String)
  let observation ← IO.mkRef (none : Option BodyObservation)
  let servingHandler :=
    serveHandler record observation controlTarget validResponse
      (some overTarget) candidateResponse
  match ← withPinnedRoute limits 2 servingHandler
      (fun port => noResponseClient port controlRequest overRequest) with
  | .error error => do
      reportFailure s!"{name}: the route completes its limit exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok run => do
      let seen ← record.get
      let observed ← observation.get
      let validOk ← checkValid name "trailer in-limit" controlTarget validResponse seen run.control
      let dispatchedOk ← checkDispatched
        s!"{name}: the over-limit request reaches the streaming handler" overTarget seen
      let errorOk ←
        match observed with
        | none => do
            reportFailure s!"{name}: the streaming reader reports the trailer field-limit error"
              "the handler recorded no body observation"
            pure false
        | some observation =>
            match observation.errorDetail with
            | some detail =>
                if detail.contains "trailer" && detail.contains "field limit"
                    && !observation.sawEnd then do
                  IO.println
                    s!"PASS {name}: the streaming reader reports the trailer field-limit error"
                  pure true
                else do
                  reportFailure
                    s!"{name}: the streaming reader reports the trailer field-limit error"
                    s!"got error {reprStr detail} and end {observation.sawEnd}"
                  pure false
            | none => do
                reportFailure
                  s!"{name}: the streaming reader reports the trailer field-limit error"
                  "the reader reported no error"
                pure false
      let suppressedOk ← checkNoResponseBytes name "over-limit trailer section" run.response
      pure (validOk && dispatchedOk && errorOk && suppressedOk)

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

end C9RequestLimitsContract

open C9RequestLimitsContract

def main : IO UInt32 := do
  let a1 ← runC9a .serving
  let a2 ← runC9a .shared
  let b1 ← runC9b .serving
  let b2 ← runC9b .shared
  let c1 ← runC9c .serving
  let c2 ← runC9c .shared
  let d1 ← runC9dServe
  let d2 ← runC9dShared
  let e1 ← runC9eServe
  let e2 ← runC9eShared
  let handshake ← runStartupHandshake
  let cleanup ← runClientErrorCleanup
  if a1 && a2 && b1 && b2 && c1 && c2 && d1 && d2 && e1 && e2 && handshake && cleanup then do
    IO.println "C9 request-limits contract: all assertions passed"
    pure 0
  else do
    IO.println "C9 request-limits contract: at least one assertion failed"
    pure 1
