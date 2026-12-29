/-
  W2: the pinned `serveH1CarrierGroupPinnedStreamingUpgrade` route hands a connection over or refuses it with a typed value.

  Actor: a consumer of `http-server-leanin` that supplies its own handler context and a
  `PinnedStreamingUpgradeHandler`, and a repository-local loopback client with a carrier loop and executor
  of its own.

  Boundary: the public group-carrier `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade` route, bound on `127.0.0.1`
  and running its own carriers. Every exchange is a real loopback TCP exchange; the only doubles
  are the handlers' fixed in-process responses, their in-memory body sources, and the in-process
  refusal recorder. No internal adapter call is asserted and no external network, model, clock,
  or file is used.

  Given: every scenario builds its own executor, handler, and recorder; no scenario depends on
  another's side effects. The handler's responses are fixed values built where the scenario is
  built, and the expected refusal and body bytes are derived from those values rather than
  retyped.

  When: each scenario starts `serveH1CarrierGroupPinnedStreamingUpgrade` on the bound address and its check-owned loopback
  client submits its requests to that listener. C1 sends one request whose single write carries
  its head plus an HTTP-like tail; C2 sends a refused handover request and then an ordinary one
  on the same listener, and after its completion probes one final harness connection releases the
  count-bounded route; the entity scenario sends four handover requests on the same listener: one
  whose fixed framing announces four entity octets and supplies them, an unframed control, one
  whose fixed framing announces zero octets, and one whose chunked framing's raw post-head bytes
  are only the zero-length terminator; the response-framing scenario sends a bodyless 101 handover
  whose head carries no framing field, then the same handover with a lower-case
  `content-length: 0` field, then one with a mixed-case `tRaNsFeR-EnCoDiNg: chunked` field, and
  finally an ordinary request on the same listener.

  Then:
    C1 — `Http.Wire.parseResponseHead` parses the first response as a 101 head, and the bytes
         after that parsed head are exactly the tail the client sent after the request head: the
         already-read bytes reached the continuation and were not reparsed as HTTP.
    C2 — the required `onRefusal` callback received exactly `.statusNotSwitching` bound to the
         status the handler returned, the refused connection carries no response bytes, the
         ordinary follow-up on the same listener parses with the handler's status and its body
         source's exact bytes, and the public serve task is still unresolved after both.
    Entity — the four-octet fixed request commits no response bytes and adds exactly one refusal,
         `.requestCarriesEntity` bound to its `.fixed` framing; the unframed and zero-length fixed
         controls each carry response bytes under the same wire-presence detector, each commits a
         parsed 101, and each adds no refusal; and the chunked request commits no response bytes
         and adds exactly one further refusal, `.requestCarriesEntity .chunked`.
    C8 — the valid bodyless 101 handover commits bytes under the same wire-presence detector,
         parses as a 101, and its parsed response-head `headers` structurally equal the exact
         `c8ValidFields` the handler supplied — field spelling, value, and order — adding no
         refusal; each handover whose response head carries a
         `Content-Length` or `Transfer-Encoding` field, case-insensitively and whatever its value,
         commits no response bytes under that detector and adds exactly one
         `responseCarriesForbiddenFraming` to the recorder; and the final ordinary response parses
         with the status and body bytes the handler returned, so each refusal closed only its own
         connection and left the route serving.

  Why: a handover must leave HTTP dispatch with the exact bytes already read as protocol input,
  must never flatten its typed refusal to a transport error, and must never pass HTTP entity
  octets off as protocol bytes — a chunked request is refused even when its body is only the
  zero-length terminator, because the route forwards the raw post-head bytes without parsing or
  draining the HTTP body; a 101 that carries a response framing field is refused rather than
  rewritten, because RFC 9110 §8.6 forbids `Content-Length` in every 1xx response and RFC 9112
  §6.1 forbids `Transfer-Encoding` there, and the route writes the handler's fields as given; the
  route keeps serving other connections in every case.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-w2-upgrade-contract && lake exe http-server-leanin-w2-upgrade-contract'
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import Std.Sync.Mutex

open Http
open Http.Server

namespace W2UpgradeContract

/-! ## C6 — alternate route interface pins

  Only the pinned group-carrier route admits a handover. `serveH1SinglePinnedBuffered`, `serveH1CarrierGroupPinnedDispatch`,
  `StdHandler.serveH1SinglePinnedStreaming`, and `Compat.serveH1SinglePinnedBuffered` take handler forms that cannot construct a `Handover`, so
  the exclusion is a property of the public signatures rather than of a wire exchange: no request
  an alternate route serves can ask it to leave HTTP dispatch. Each ascription spells out the
  route's complete public telescope as that route declares it — the implicit `cap`, the executor
  or caller-owned loop the route takes, the caller's context, the carrier count or connection
  bound, the address, the handler form or dispatch selection, the startup options with their
  defaults, and the returned effect — and fails to elaborate if a parameter is widened to an
  upgrade-capable handler or the telescope is reordered. The anonymous handler forms are expanded
  in the ascription rather than named through an abbreviation — the request handler function types
  of `serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1CarrierGroupPinnedStreaming`, and `serveH1SinglePinnedBuffered`, and `Compat`'s state type with its
  `Std.Http.Server.Handler` instance — while `StdHandler.serveH1SinglePinnedStreaming`'s handler form is the public
  `HttpServerLeanin.StdHandler.Handler` name and `serveH1CarrierGroupPinnedDispatch`'s selection is the public
  `HttpServerLeanin.Dispatch.DispatchSelection` type whose `.inline` alternative takes
  `DispatchHandler` and `.mailbox` alternative takes a `RequestMailbox` carrying `MailboxHandler`.
  Naming that handler type does not put the no-`Handover` property on the pin: source inspection of
  `HttpServerLeanin.StdHandler.Handler` establishes it, because its `onRequest` returns an ordinary
  `Std.Http.Response` rather than the `Http.Server.HandlerResult` a handover requires, so a handler
  of that shape cannot construct one; source inspection of `DispatchSelection`'s two alternatives
  establishes the same for `serveH1CarrierGroupPinnedDispatch`, each carrying a handler that returns an ordinary
  `Http.Server.Response`; and source inspection of each other route's own definition and telescope
  establishes it for its expanded form. The `serveH1CarrierGroupPinnedDispatch` pin completes this route enumeration;
  the route's telescope is the public signature it already declares, and the pin adds only its
  compile-time ascription. This is a compile-time interface check; it asserts no served behavior and
  observes no wire exchange.

  Each pin names the route with `@` and spells every defaulted option binder as the definition
  elaborates it, `optParam … <default>`: a bare route ascription has its defaulted arguments filled
  in by the elaborator, which would silently leave those binders out of the pinned type, while `@`
  keeps the route's own telescope and every `optParam` binder carries the definition's default. -/

#check (@HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade :
  {cap : Nat} → {Context : Type} → LeanIn.Runtime.Executor cap → Context → Nat →
    Std.Net.SocketAddress →
    (Context → HttpServerLeanin.PinnedRequest →
      LeanIn.Runtime.Pinned
        (HttpServerLeanin.PinnedHandlerResult (HttpServerLeanin.UpgradeChannel cap))) →
    (HttpServerLeanin.HandoverRefusal → IO Unit) →
    optParam HttpServerLeanin.RequestLimits {} →
    optParam (Option Nat) none → optParam Bool false →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    optParam HttpServerLeanin.ReadControls {} →
    optParam (Option HttpServerLeanin.ServerTelemetry) none →
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit))

#check (@HttpServerLeanin.serveH1CarrierGroupPinnedStreaming :
  {cap : Nat} → {Context : Type} → LeanIn.Runtime.Executor cap → Context → Nat →
    Std.Net.SocketAddress →
    (Context → HttpServerLeanin.PinnedRequest →
      LeanIn.Runtime.Pinned Http.Server.Response) →
    optParam HttpServerLeanin.RequestLimits {} →
    optParam (Option Nat) none → optParam Bool false →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    optParam HttpServerLeanin.ReadControls {} →
    optParam (Option HttpServerLeanin.ServerTelemetry) none →
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit))

#check (@HttpServerLeanin.serveH1SinglePinnedBuffered :
  {cap : Nat} → HttpServerLeanin.ServerContext cap → Std.Net.SocketAddress →
    optParam (Option Nat) none →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    (HttpServerLeanin.ServerContext cap → Http.Server.Request →
      LeanIn.Task.EAsync IO.Error Http.Server.Response) →
    optParam HttpServerLeanin.RequestLimits {} →
    (IO.Error → IO Unit) →
    optParam (Option HttpServerLeanin.ServerTelemetry) none →
    IO (Except IO.Error Unit))

#check (@HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming :
  {cap : Nat} → HttpServerLeanin.ServerContext cap → LeanIn.Runtime.Listener →
    HttpServerLeanin.StdHandler.Handler →
    optParam HttpServerLeanin.StdHandler.Config {} → LeanIn.Task.EAsync IO.Error Unit)

#check (@HttpServerLeanin.Compat.serveH1SinglePinnedBuffered :
  {cap : Nat} → {σ : Type} → [Std.Http.Server.Handler σ] →
    HttpServerLeanin.ServerContext cap → LeanIn.Runtime.Listener → σ →
    optParam HttpServerLeanin.Compat.Config {} → LeanIn.Task.EAsync IO.Error Unit)

#check (@HttpServerLeanin.serveH1CarrierGroupPinnedDispatch :
  {cap : Nat} → {Context : Type} → LeanIn.Runtime.Executor cap → Context → Nat →
    Std.Net.SocketAddress →
    HttpServerLeanin.Dispatch.DispatchSelection Context →
    optParam HttpServerLeanin.Dispatch.DispatchOptions {} →
    optParam HttpServerLeanin.RequestLimits {} →
    optParam (Option Nat) none → optParam Bool false →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    optParam HttpServerLeanin.ReadControls {} →
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit))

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

/-- A readable rendering of the typed refusals a run recorded, for failure messages. -/
def describeRefusals (seen : Array HttpServerLeanin.HandoverRefusal) : String :=
  "[" ++ String.intercalate ", " (seen.toList.map reprStr) ++ "]"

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

/-! ## The wire response -/

/-- The response fields, status, and body bytes the wire carries, parsed by the shared response
decoder rather than by reading substrings of the raw bytes. -/
structure ParsedResponse where
  statusCode : Nat
  headers : Array Header
  body : ByteArray

/-- One pass of the public response decoder: the parsed head fields, the emitted body bytes, and
the decoder's successor state, so a caller can ask for completion separately. -/
structure DecodedResponse where
  statusCode : Nat
  headers : Array Header
  body : ByteArray
  next : Http.Wire.DecoderState

def decodeResponse (wire : ByteArray) : Except String DecodedResponse := do
  let start := Http.Wire.DecoderState.initialFor .get
  match Http.Wire.Decoder.step {} start wire with
  | .error error => throw s!"the served response does not parse: {repr error}"
  | .needMore _ =>
    throw s!"the served response did not deliver a complete response ({wire.size} bytes arrived)"
  | .terminal _ =>
    throw s!"the served response ended before a status line ({wire.size} bytes arrived)"
  | .data body next =>
    match next.head? with
    | none => throw "the served response did not deliver a parsed head"
    | some head =>
      pure { statusCode := head.status.code, headers := head.headers, body := body, next := next }

/-- The response parsed and completed: the wire body ended exactly where its framing says. -/
def parseWireResponse (wire : ByteArray) : Except String ParsedResponse := do
  let decoded ← decodeResponse wire
  match Http.Wire.Decoder.endOfInput decoded.next with
  | .terminal _ => pure { statusCode := decoded.statusCode, headers := decoded.headers, body := decoded.body }
  | .error error => throw s!"the served response body does not complete: {repr error}"
  | _ => throw "the served response body did not reach its terminal state"

/-- Whether a target exchange produced response bytes at all. One detector judges the
affirmative responses and the exchanges that must be refused before commitment. -/
def wirePresent (wire : ByteArray) : Bool :=
  wire.size > 0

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

/-- One connection and one request: connect, send the request, and read the response until the
connection ends. Each call is a fresh connection. -/
def exchange (port : Nat) (request : ByteArray) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send client request
  readToEnd client

/-! ## One served upgrade route on a caller-owned loop -/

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


/-- The serving task's public type: the completion probe reads this task's own state with
`IO.hasFinished`, so it observes the route rather than a side channel the wrapper writes. -/
abbrev RunProbe := _root_.Task (Except IO.Error Unit)

/-- Whether the serve task is still unresolved. -/
def checkServeStillRunning (label : String) (completed : Bool) : IO Bool :=
  if completed then do
    reportFailure label "the serve task had already completed"
    pure false
  else do
    IO.println s!"PASS {label}"
    pure true

/-- Whether the serve task has completed after the count-bounded route drained its accepts. -/
def checkServeCompleted (label : String) (completed : Bool) : IO Bool :=
  if completed then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "the serve task had not completed after the count-bounded drain"
    pure false

/-- Serve `handler` through the public group-carrier `serveH1CarrierGroupPinnedStreamingUpgrade` route on a fresh executor, run
the client program on a carrier loop and executor of its own against the published address, and
return the client's result once the route and the client have both finished. `connections` bounds
the route's accepts, so every check-owned connection counts once; the client receives the serving
task itself, which is what the completion probes read. -/
def withPinnedUpgradeRoute {α : Type} (connections : Nat)
    (handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256))
    (onRefusal : HttpServerLeanin.HandoverRefusal → IO Unit)
    (client : Nat → RunProbe → LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : RunProbe ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade executor () 1 (LeanIn.Runtime.loopback 0) handler
          onRefusal (count? := some connections)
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
          LeanIn.Runtime.runOn loop clientExecutor (client port server)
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

/-- The ordinary response the sentinel check's handler would serve if a request reached it. -/
def sentinelHandler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
    (HttpServerLeanin.UpgradeChannel 256) :=
  fun _ _ => pure (.response { status := { code := 200 } })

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
  let client : Nat → RunProbe → LeanIn.Task.EAsync IO.Error Unit := fun port _ => do
    monadLift (portRef.set (some port) : IO Unit)
    -- The announced route accepts this control connection before the client's error, so the
    -- refusal probe cannot pass merely because the route never became reachable.
    let control ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
    LeanIn.Net.Tcp.close control
    throw (.userError clientErrorSentinelMessage)
  let outcome ←
    withPinnedUpgradeRoute 2 sentinelHandler (fun _ => pure ()) client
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

/-! ## C1 — the continuation owns the exact bytes already read past the request head -/

/-- The first bytes the client sends past the request head. They are a syntactically valid
HTTP/1.1 request, so a route that reparsed them would dispatch the handler on that request
instead of handing the bytes to the continuation. -/
def c1Tail : ByteArray :=
  "GET /c1-reparsed HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n".toUTF8

/-- One write: the unframed request head and, immediately after it, the HTTP-like tail. -/
def c1Request : ByteArray :=
  "GET /c1 HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n".toUTF8 ++ c1Tail

/-- The handler's handover: a bodyless 101 whose continuation sends only the initials it is
given, so the bytes on the wire after the 101 head are exactly the bytes the route handed over. -/
def c1Handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
    (HttpServerLeanin.UpgradeChannel 256) :=
  fun _context _request =>
    pure (.handover
      { response := { status := { code := 101 } }
        continuation := fun initial channel => channel.send initial })

def c1Client (port : Nat) (_server : RunProbe) :
    LeanIn.Task.EAsync IO.Error ByteArray :=
  exchange port c1Request

def runC1 : IO Bool := do
  match ← withPinnedUpgradeRoute 1 c1Handler (fun _ => pure ()) c1Client with
  | .error error => do
    reportFailure "C1: the handover exchange completes on the served route"
      s!"the route failed: {error}"
    pure false
  | .ok wire => do
    match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) wire with
    | .error error => do
      reportFailure
        "C1: the first response head is a 101 whose suffix is the tail the client sent"
        s!"the response head does not parse: {reprStr error}"
      pure false
    | .ok (head, rest) => do
      let statusOk ← checkEq
        "C1: the handover commits a 101 Switching Protocols response head" 101 head.status.code
      let restOk ← checkEqBytes
        "C1: the bytes after the parsed head are exactly the post-head tail the client sent"
        c1Tail rest
      pure (statusOk && restOk)

/-! ## C2 — a non-101 handover is the typed refusal, and the route keeps serving -/

/-- The status the `/refuse` handler's handover declares. The expected refusal is built from this
same value, so the assertion binds the callback's value to the handler's own status. -/
def c2RefusalStatus : Http.Status := { code := 409 }

/-- The `/ordinary` handler's finite body bytes, which the parsed follow-up response must carry. -/
def c2OrdinaryBody : ByteArray := "C2-ordinary-body".toUTF8

def c2RefuseTarget : String := "/refuse"
def c2OrdinaryTarget : String := "/ordinary"

def c2Request (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

/-- `/refuse` asks to hand over under a non-101 status; `/ordinary` is the ordinary response on
the same listener that proves the route is still serving. -/
def c2Handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
    (HttpServerLeanin.UpgradeChannel 256) :=
  fun _context request =>
    if request.head.target == c2RefuseTarget then
      pure (.handover
        { response := { status := c2RefusalStatus }
          continuation := fun _ _ => pure () })
    else if request.head.target == c2OrdinaryTarget then
      pure (.response
        { status := { code := 200 }, body := some (finiteSource c2OrdinaryBody) })
    else
      pure (.response { status := { code := 404 } })

/-- A final harness connection that consumes the count-bounded route's last accept after the
completion probes. It is not one of the scenario's asserted exchanges; it exists so the bounded
route can return once the C2 assertions have been observed. -/
def c2DrainTarget : String := "/drain"

def c2DrainRequest : ByteArray :=
  ("GET " ++ c2DrainTarget
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

/-- The two asserted exchanges, the three route-completion probes, and the final harness
connection that releases the route once probing is done. -/
structure C2Run where
  refuseWire : ByteArray
  ordinaryWire : ByteArray
  completedAtEof : Bool
  completedAfterOrdinary : Bool
  /-- The direct probe's observation after the count-bounded drain: the same serve task has
  completed once the route's accepts are exhausted. -/
  completedAfterDrain : Bool
  followUpSent : Bool

def c2Client (port : Nat) (server : RunProbe) :
    LeanIn.Task.EAsync IO.Error C2Run := do
  let refuseWire ← exchange port (c2Request c2RefuseTarget)
  let completedAtEof ← monadLift (IO.hasFinished server : IO Bool)
  if completedAtEof then
    pure { refuseWire := refuseWire, ordinaryWire := ByteArray.empty
           completedAtEof := completedAtEof, completedAfterOrdinary := completedAtEof
           completedAfterDrain := false, followUpSent := false }
  else do
    let ordinaryWire ← exchange port (c2Request c2OrdinaryTarget)
    let completedAfterOrdinary ← monadLift (IO.hasFinished server : IO Bool)
    let _ ← exchange port c2DrainRequest
    let _ ← monadLift (IO.wait server : IO (Except IO.Error Unit))
    let completedAfterDrain ← monadLift (IO.hasFinished server : IO Bool)
    pure { refuseWire := refuseWire, ordinaryWire := ordinaryWire
           completedAtEof := completedAtEof, completedAfterOrdinary := completedAfterOrdinary
           completedAfterDrain := completedAfterDrain, followUpSent := true }

def runC2 : IO Bool := do
  let recorded ← IO.mkRef (#[] : Array HttpServerLeanin.HandoverRefusal)
  let onRefusal : HttpServerLeanin.HandoverRefusal → IO Unit :=
    fun refusal => recorded.modify fun seen => seen.push refusal
  match ← withPinnedUpgradeRoute 3 c2Handler onRefusal c2Client with
  | .error error => do
    reportFailure "C2: the refusal and the ordinary follow-up complete on the served route"
      s!"the route failed: {error}"
    pure false
  | .ok run => do
    let seen ← recorded.get
    let expectedRefusal : HttpServerLeanin.HandoverRefusal :=
      .statusNotSwitching c2RefusalStatus
    let callbackOk ←
      if seen == #[expectedRefusal] then do
        IO.println
          "PASS C2: the refusal callback receives exactly .statusNotSwitching for the handler's status"
        pure true
      else do
        reportFailure
          "C2: the refusal callback receives exactly .statusNotSwitching for the handler's status"
          s!"recorded {describeRefusals seen}"
        pure false
    if !run.followUpSent then do
      let atEofOk ← checkServeStillRunning
        "C2: the serving task is still running after the refusal closed its connection"
        run.completedAtEof
      reportFailure "C2: the ordinary follow-up runs on the still-serving listener"
        "the serve task had already completed after the refusal; the follow-up was not sent"
      -- No ordinary wire was sent, so the detector has nothing to affirm and the refused wire is
      -- not judged absent.
      pure (callbackOk && atEofOk)
    else do
      -- The same detector affirms the ordinary wire first; only then may it judge the refused
      -- wire absent.
      let presentOk ← checkWirePresent
        "C2: the ordinary follow-up carries response bytes on the same listener"
        run.ordinaryWire
      let absentOk ←
        if presentOk then
          checkWireAbsent
            "C2: the refused connection commits no response bytes" run.refuseWire
        else
          pure false
      match parseWireResponse run.ordinaryWire with
      | .error detail => do
        reportFailure
          "C2: the ordinary response carries the status and body the handler returned" detail
        pure false
      | .ok parsed => do
        let statusOk ← checkEq
          "C2: the ordinary response status is the status the handler returned" 200
          parsed.statusCode
        let bodyOk ← checkEqBytes
          "C2: the ordinary response body is exactly the bytes the handler's source yields"
          c2OrdinaryBody parsed.body
        let atEofOk ← checkServeStillRunning
          "C2: the serving task is still running after the refusal closed its connection"
          run.completedAtEof
        let afterOk ← checkServeStillRunning
          "C2: the serving task is still running after the parsed ordinary response"
          run.completedAfterOrdinary
        let drainOk ← checkServeCompleted
          "C2: the serving task completes after the count-bounded drain"
          run.completedAfterDrain
        pure (callbackOk && presentOk && absentOk && statusOk && bodyOk && atEofOk && afterOk
          && drainOk)

/-! ## Entity framing — no HTTP entity octets become protocol input -/

def entityTarget : String := "/entity"
def entityControlTarget : String := "/control"
def entityZeroTarget : String := "/zero"
def entityChunkedTarget : String := "/chunked"

/-- Exactly four entity octets, the count the request's `Content-Length` announces. -/
def entityBytes : ByteArray := "abcd".toUTF8

/-- A handover request whose head fixes its entity count; the fixed-count requests below append
the octets they announce. -/
def entityFixedHead (target : String) (length : Nat) : ByteArray :=
  ("POST " ++ target
      ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
      ++ toString length ++ "\r\n\r\n").toUTF8

/-- A handover request that announces an entity and supplies exactly its announced octets. -/
def entityRequest : ByteArray :=
  entityFixedHead entityTarget entityBytes.size ++ entityBytes

/-- A handover request whose fixed framing announces an entity of no octets. -/
def entityZeroRequest : ByteArray :=
  entityFixedHead entityZeroTarget 0

/-- The positive control: an unframed handover request, which announces no entity octets. -/
def entityControlRequest : ByteArray :=
  ("GET " ++ entityControlTarget ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

/-- A chunked handover request whose raw post-head bytes are only the zero-length terminator, so
it supplies no entity octet but still selects chunked framing. -/
def entityChunkedRequest : ByteArray :=
  ("POST " ++ entityChunkedTarget
      ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n").toUTF8
    ++ "0\r\n\r\n".toUTF8

/-- Every target asks to hand over under a bodyless 101; the request's framing alone must decide
whether the route admits the handover. -/
def entityHandler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
    (HttpServerLeanin.UpgradeChannel 256) :=
  fun _context request =>
    if request.head.target == entityTarget
        || request.head.target == entityControlTarget
        || request.head.target == entityZeroTarget
        || request.head.target == entityChunkedTarget then
      pure (.handover
        { response := { status := { code := 101 } }
          continuation := fun _ _ => pure () })
    else
      pure (.response { status := { code := 404 } })

/-- The four exchanges and the refusal recorder's contents after each one. Each snapshot is taken
after its connection ended, so it holds every refusal the route delivered for that request and for
the requests before it. -/
structure EntityRun where
  fixedWire : ByteArray
  fixedRefusals : Array HttpServerLeanin.HandoverRefusal
  controlWire : ByteArray
  controlRefusals : Array HttpServerLeanin.HandoverRefusal
  zeroWire : ByteArray
  zeroRefusals : Array HttpServerLeanin.HandoverRefusal
  chunkedWire : ByteArray
  chunkedRefusals : Array HttpServerLeanin.HandoverRefusal

def entityClient (recorded : IO.Ref (Array HttpServerLeanin.HandoverRefusal))
    (port : Nat) (_server : RunProbe) :
    LeanIn.Task.EAsync IO.Error EntityRun := do
  let fixedWire ← exchange port entityRequest
  let fixedRefusals ← monadLift (recorded.get : IO (Array HttpServerLeanin.HandoverRefusal))
  let controlWire ← exchange port entityControlRequest
  let controlRefusals ← monadLift (recorded.get : IO (Array HttpServerLeanin.HandoverRefusal))
  let zeroWire ← exchange port entityZeroRequest
  let zeroRefusals ← monadLift (recorded.get : IO (Array HttpServerLeanin.HandoverRefusal))
  let chunkedWire ← exchange port entityChunkedRequest
  let chunkedRefusals ← monadLift (recorded.get : IO (Array HttpServerLeanin.HandoverRefusal))
  pure
    { fixedWire := fixedWire, fixedRefusals := fixedRefusals
      controlWire := controlWire, controlRefusals := controlRefusals
      zeroWire := zeroWire, zeroRefusals := zeroRefusals
      chunkedWire := chunkedWire, chunkedRefusals := chunkedRefusals }

/-- Whether `wire` parses as a 101 response head, reporting the parse error otherwise. -/
def checkHeadIs101 (label : String) (wire : ByteArray) : IO Bool :=
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) wire with
  | .error error => do
    reportFailure label s!"the response head does not parse: {reprStr error}"
    pure false
  | .ok (head, _rest) =>
    checkEq label 101 head.status.code

/-- Whether this snapshot records exactly the expected typed refusal for the request just sent:
the previous snapshot with that one value appended, so no other refusal was added and the value
appears once. -/
def checkRefusalAdded (label : String) (expected : HttpServerLeanin.HandoverRefusal)
    (before after : Array HttpServerLeanin.HandoverRefusal) : IO Bool :=
  if after == before.push expected then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"recorded {describeRefusals after}"
    pure false

/-- Whether this snapshot records no refusal for the request just sent. -/
def checkRefusalUnchanged (label : String)
    (before after : Array HttpServerLeanin.HandoverRefusal) : IO Bool :=
  if after == before then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"recorded {describeRefusals after}"
    pure false

def runEntity : IO Bool := do
  let recorded ← IO.mkRef (#[] : Array HttpServerLeanin.HandoverRefusal)
  let onRefusal : HttpServerLeanin.HandoverRefusal → IO Unit :=
    fun refusal => recorded.modify fun seen => seen.push refusal
  match ← withPinnedUpgradeRoute 4 entityHandler onRefusal (entityClient recorded) with
  | .error error => do
    reportFailure "entity: the four handover exchanges complete on the served route"
      s!"the route failed: {error}"
    pure false
  | .ok run => do
    let fixedRefusal : HttpServerLeanin.HandoverRefusal :=
      .requestCarriesEntity (.fixed entityBytes.size)
    let chunkedRefusal : HttpServerLeanin.HandoverRefusal :=
      .requestCarriesEntity .chunked
    let controlPresentOk ← checkWirePresent
      "entity: the unframed control handover carries response bytes under the same detector"
      run.controlWire
    let controlHeadOk ← checkHeadIs101
      "entity: the unframed control handover commits a parsed 101 head" run.controlWire
    let controlRefusalOk ← checkRefusalUnchanged
      "entity: the unframed control handover records no refusal"
      run.fixedRefusals run.controlRefusals
    let zeroPresentOk ← checkWirePresent
      "entity: the Content-Length-0 control handover carries response bytes under the same detector"
      run.zeroWire
    let zeroHeadOk ← checkHeadIs101
      "entity: the Content-Length-0 control handover commits a parsed 101 head" run.zeroWire
    let zeroRefusalOk ← checkRefusalUnchanged
      "entity: the Content-Length-0 control handover records no refusal"
      run.controlRefusals run.zeroRefusals
    let fixedAbsentOk ← checkWireAbsent
      "entity: the Content-Length-4 handover request commits no response bytes" run.fixedWire
    let fixedRefusalOk ← checkRefusalAdded
      "entity: the Content-Length-4 refusal is exactly .requestCarriesEntity for its fixed framing"
      fixedRefusal #[] run.fixedRefusals
    let chunkedAbsentOk ← checkWireAbsent
      "entity: the chunked handover request commits no response bytes" run.chunkedWire
    let chunkedRefusalOk ← checkRefusalAdded
      "entity: the chunked refusal is exactly .requestCarriesEntity for chunked framing"
      chunkedRefusal run.zeroRefusals run.chunkedRefusals
    pure
      (fixedAbsentOk && fixedRefusalOk
        && controlPresentOk && controlHeadOk && controlRefusalOk
        && zeroPresentOk && zeroHeadOk && zeroRefusalOk
        && chunkedAbsentOk && chunkedRefusalOk)

/-! ## C8 — a 101 whose response fields carry forbidden framing is refused -/

def c8ValidTarget : String := "/c8-valid"
def c8LowerContentLengthTarget : String := "/c8-lower-content-length"
def c8MixedTransferEncodingTarget : String := "/c8-mixed-transfer-encoding"
def c8OrdinaryTarget : String := "/c8-ordinary"

/-- The ordinary follow-up's body bytes, which the parsed final response must carry. -/
def c8OrdinaryBody : ByteArray := "C8-ordinary-body".toUTF8

/-- The response fields every 101 in this scenario carries: a valid upgrade handshake, which the
route writes exactly as the handler supplied it. -/
def c8UpgradeFields : Array Header :=
  #[Header.ofValid "Connection" "Upgrade" (by decide),
    Header.ofValid "Upgrade" "c8-test" (by decide)]

/-- The control's head: the upgrade fields and no response framing field. -/
def c8ValidFields : Array Header := c8UpgradeFields

/-- The same head with a lower-case `Content-Length` field of zero: a bodyless 101 still may not
carry one, and the field's own spelling must not decide the refusal. -/
def c8LowerContentLengthFields : Array Header :=
  c8UpgradeFields.push (Header.ofValid "content-length" "0" (by decide))

/-- The same head with a mixed-case `Transfer-Encoding` field. -/
def c8MixedTransferEncodingFields : Array Header :=
  c8UpgradeFields.push (Header.ofValid "tRaNsFeR-EnCoDiNg" "chunked" (by decide))

/-- An upgrade request: no `Content-Length` or `Transfer-Encoding` of its own, and the upgrade
handshake fields a client sends. The framing under test is the response's, never this request's
head. -/
def c8UpgradeRequest (target : String) : ByteArray :=
  ("GET " ++ target
      ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: Upgrade\r\nUpgrade: c8-test\r\n\r\n").toUTF8

/-- The final follow-up asks for an ordinary response and asks this route to close, so its
exchange ends at that connection's end rather than waiting for a further request. -/
def c8OrdinaryRequest : ByteArray :=
  ("GET " ++ c8OrdinaryTarget
      ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

/-- Every handover target asks for a bodyless 101 whose fields are that target's own; the ordinary
target answers with the finite body the final exchange parses. -/
def c8Handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
    (HttpServerLeanin.UpgradeChannel 256) :=
  fun _context request =>
    let target := request.head.target
    if target == c8ValidTarget then
      pure (.handover
        { response := { status := { code := 101 }, headers := c8ValidFields }
          continuation := fun _ _ => pure () })
    else if target == c8LowerContentLengthTarget then
      pure (.handover
        { response := { status := { code := 101 }, headers := c8LowerContentLengthFields }
          continuation := fun _ _ => pure () })
    else if target == c8MixedTransferEncodingTarget then
      pure (.handover
        { response := { status := { code := 101 }, headers := c8MixedTransferEncodingFields }
          continuation := fun _ _ => pure () })
    else if target == c8OrdinaryTarget then
      pure (.response
        { status := { code := 200 }, body := some (finiteSource c8OrdinaryBody) })
    else
      pure (.response { status := { code := 404 } })

/-- The rendering the derived `Repr` gives the route's refusal for a 101 that carries a response
framing field. Every `HandoverRefusal` constructor renders with its own fully qualified name and
any payload, so matching a recorded value against this name identifies the value rather than a
substring of text. The scenario names it this way because the constructor is the route's to add:
a direct reference would not elaborate before the guard exists. -/
def forbiddenFramingRefusalRendering : String :=
  "HttpServerLeanin.HandoverRefusal.responseCarriesForbiddenFraming"

/-- A readable rendering of parsed response fields, so a mismatch names the field that differs. -/
def describeFields (fields : Array Header) : String :=
  "[" ++ String.intercalate ", "
    (fields.toList.map fun field => s!"{reprStr field.name}: {reprStr field.value}") ++ "]"

/-- Whether the exchange's parsed response head carries exactly the fields the handler supplied,
compared as parsed `Header` values: name and spelling, value, and order all agree. The head comes
from the shared response decoder, so the assertion is about the fields themselves rather than
about any text the wire happens to contain. -/
def checkParsedHeadFields (label : String) (expected : Array Header)
    (wire : ByteArray) : IO Bool :=
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) wire with
  | .error error => do
    reportFailure label s!"the response head does not parse: {reprStr error}"
    pure false
  | .ok (head, _rest) =>
    if head.headers == expected then do
      IO.println s!"PASS {label}"
      pure true
    else do
      reportFailure label s!"expected {describeFields expected}, got {describeFields head.headers}"
      pure false

/-- Whether the snapshot for the request just sent added exactly one further refusal, and that
refusal is the forbidden-framing one: the previous snapshot unchanged, then that one value. -/
def checkForbiddenFramingRefusal (label : String)
    (before after : Array HttpServerLeanin.HandoverRefusal) : IO Bool :=
  let added := after.toList.drop before.size
  if after.toList.take before.size == before.toList
      && added.map reprStr == [forbiddenFramingRefusalRendering] then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      (s!"recorded {describeRefusals after}; expected exactly one further "
        ++ forbiddenFramingRefusalRendering)
    pure false

/-- The four exchanges and the recorder's contents after each one, so every refusal is attributed
to the request that added it. -/
structure C8Run where
  validWire : ByteArray
  validRefusals : Array HttpServerLeanin.HandoverRefusal
  lowerContentLengthWire : ByteArray
  lowerContentLengthRefusals : Array HttpServerLeanin.HandoverRefusal
  mixedTransferEncodingWire : ByteArray
  mixedTransferEncodingRefusals : Array HttpServerLeanin.HandoverRefusal
  ordinaryWire : ByteArray
  ordinaryRefusals : Array HttpServerLeanin.HandoverRefusal

def c8Client (recorded : IO.Ref (Array HttpServerLeanin.HandoverRefusal))
    (port : Nat) (_server : RunProbe) :
    LeanIn.Task.EAsync IO.Error C8Run := do
  let validWire ← exchange port (c8UpgradeRequest c8ValidTarget)
  let validRefusals ← monadLift (recorded.get : IO (Array HttpServerLeanin.HandoverRefusal))
  let lowerContentLengthWire ← exchange port (c8UpgradeRequest c8LowerContentLengthTarget)
  let lowerContentLengthRefusals ←
    monadLift (recorded.get : IO (Array HttpServerLeanin.HandoverRefusal))
  let mixedTransferEncodingWire ← exchange port (c8UpgradeRequest c8MixedTransferEncodingTarget)
  let mixedTransferEncodingRefusals ←
    monadLift (recorded.get : IO (Array HttpServerLeanin.HandoverRefusal))
  let ordinaryWire ← exchange port c8OrdinaryRequest
  let ordinaryRefusals ← monadLift (recorded.get : IO (Array HttpServerLeanin.HandoverRefusal))
  pure
    { validWire := validWire, validRefusals := validRefusals
      lowerContentLengthWire := lowerContentLengthWire
      lowerContentLengthRefusals := lowerContentLengthRefusals
      mixedTransferEncodingWire := mixedTransferEncodingWire
      mixedTransferEncodingRefusals := mixedTransferEncodingRefusals
      ordinaryWire := ordinaryWire, ordinaryRefusals := ordinaryRefusals }

def runC8 : IO Bool := do
  let recorded ← IO.mkRef (#[] : Array HttpServerLeanin.HandoverRefusal)
  let onRefusal : HttpServerLeanin.HandoverRefusal → IO Unit :=
    fun refusal => recorded.modify fun seen => seen.push refusal
  match ← withPinnedUpgradeRoute 4 c8Handler onRefusal (c8Client recorded) with
  | .error error => do
    reportFailure "C8: the four exchanges complete on the served route"
      s!"the route failed: {error}"
    pure false
  | .ok run => do
    let validPresentOk ← checkWirePresent
      "C8: the valid bodyless 101 control carries response bytes under the same detector"
      run.validWire
    let validHeadOk ← checkHeadIs101
      "C8: the valid bodyless 101 control commits a parsed 101 head" run.validWire
    let validFieldsOk ← checkParsedHeadFields
      "C8: the valid bodyless 101 control commits exactly the response fields the handler supplied"
      c8ValidFields run.validWire
    let validRefusalOk ← checkRefusalUnchanged
      "C8: the valid bodyless 101 control records no refusal" #[] run.validRefusals
    let lowerAbsentOk ← checkWireAbsent
      "C8: the lower-case Content-Length 101 commits no response bytes"
      run.lowerContentLengthWire
    let lowerRefusalOk ← checkForbiddenFramingRefusal
      "C8: the lower-case Content-Length refusal is exactly .responseCarriesForbiddenFraming"
      run.validRefusals run.lowerContentLengthRefusals
    let mixedAbsentOk ← checkWireAbsent
      "C8: the mixed-case Transfer-Encoding 101 commits no response bytes"
      run.mixedTransferEncodingWire
    let mixedRefusalOk ← checkForbiddenFramingRefusal
      "C8: the mixed-case Transfer-Encoding refusal is exactly .responseCarriesForbiddenFraming"
      run.lowerContentLengthRefusals run.mixedTransferEncodingRefusals
    let ordinaryPresentOk ← checkWirePresent
      "C8: the ordinary follow-up carries response bytes on the same listener" run.ordinaryWire
    let ordinaryOk ← match parseWireResponse run.ordinaryWire with
      | .error detail => do
        reportFailure
          "C8: the ordinary follow-up carries the status and body the handler returned" detail
        pure false
      | .ok parsed => do
        let statusOk ← checkEq
          "C8: the ordinary follow-up status is the status the handler returned" 200
          parsed.statusCode
        let bodyOk ← checkEqBytes
          "C8: the ordinary follow-up body is exactly the bytes the handler's source yields"
          c8OrdinaryBody parsed.body
        pure (statusOk && bodyOk)
    let ordinaryRefusalOk ← checkRefusalUnchanged
      "C8: the ordinary follow-up records no refusal"
      run.mixedTransferEncodingRefusals run.ordinaryRefusals
    pure
      (validPresentOk && validHeadOk && validFieldsOk && validRefusalOk
        && lowerAbsentOk && lowerRefusalOk
        && mixedAbsentOk && mixedRefusalOk
        && ordinaryPresentOk && ordinaryOk && ordinaryRefusalOk)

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

end W2UpgradeContract

open W2UpgradeContract

def main : IO UInt32 := do
  let c1 ← runC1
  let c2 ← runC2
  let entity ← runEntity
  let c8 ← runC8
  let handshake ← runStartupHandshake
  let cleanup ← runClientErrorCleanup
  if c1 && c2 && entity && c8 && handshake && cleanup then do
    IO.println "W2 upgrade contract: all assertions passed"
    pure 0
  else do
    IO.println "W2 upgrade contract: at least one assertion failed"
    pure 1
