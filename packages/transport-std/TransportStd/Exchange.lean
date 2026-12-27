/-
  One-shot HTTP exchanges over a `Std.Async` TCP client, plain or verified TLS. Within this module,
  `exchange` accepts `http/1.1` and, when `tlsAlpn` offers it, `h2`; its `h2` path drives one
  `Http.H2.exchange` stream, not a multiplexer. The `openExchange`, `connect`, and pooled HTTP/1.1
  routes accept only `http/1.1` or no ALPN selection.

  A `Connection` is one open carrier: the connected client socket and, for `https`, one verified
  TLS session. It carries one exchange at a time, and `Connection.start` writes another exchange's
  request over the same socket and TLS session while the carrier is reusable. The carrier records
  a reuse disposition, so the caller never reconstructs it from the response: a response whose
  `Connection` field lists `close`, an HTTP/1.0 response that does not list `keep-alive`, a
  close-delimited body, an input that ends, any failure, or an explicit close ends the carrier.
  `TransportStd.exchange` remains the one-shot route over the same implementation: it opens a
  carrier for the request, runs one closing exchange over it, and closes the carrier at
  completion.

  The pure `Http.Engine` owns the exchange state on every `http/1.1` carrier. This module owns the
  effects around it: resolve the URL's authority, connect a client socket, establish a TLS session
  for `https`, write the request actions `Engine.start` emits, then read bytes and feed them to
  `Engine.step` as `.received`, or feed `.endOfInput` when the peer's input ends. Every action the
  engine emits is exposed as an `Event`, in order. On the one-shot route's negotiated `h2` carrier
  the module instead supplies `Http.H2.exchange` with bounded writes and reads over the same
  verified session: the caller's first pull writes the connection preface and request, reads the
  completed response, and returns the head. Later pulls return the accumulated response body as one
  `Event.body` when that body is non-empty, then the trailers, then completion, one event per pull.

  ## TLS

  An `https` exchange keeps the socket and drives one `Tls.Session` over it. Every session call is
  non-blocking and reports what it needs next, so the pump drains `takeOutput` after every call
  (including a completing handshake), feeds received ciphertext, accepts a partial plaintext write
  and resumes at the accepted offset, and reports a transport end once with `inputEof` so a clean
  `close_notify` (`eof`) and a truncation (`Error.tls .truncated`) stay distinguishable. When the
  exchange ends, the session's `shutdown` queues this side's `close_notify`, the adapter sends it,
  and the session is freed. A failure in that close does not change the already-decided response;
  `Exchange.closeError?` reports it. The session is released only when the exchange reaches a
  terminal event, so a caller that abandons an exchange without pulling until completion leaves the
  native session and socket unreleased: Lean has no destructor, and `Std.Async` offers no close to
  call from elsewhere. Such a carrier also keeps the exchange reservation that was taken before its
  request was written, so a later `Connection.start` or `Connection.close` is refused as `.busy`
  until that exchange is driven to a terminal event.

  ## Deadlines and cancellation

  A parked read races `TCP.Socket.Client.recvSelector` against a deadline timer and the caller's
  `Cancel.selector`. A signal that wins is fed to the engine as `.deadline` or `.cancel`, so the
  engine stops the exchange and the terminal failure is the engine's `deadlineExpired` or
  `cancelled`. At a phase boundary where no read is parked — before and after each resolve attempt,
  after each connect attempt, before a write, and between parked reads — the same signals are
  observed directly and fed the same way.

  `Std.Async` offers no selector for name resolution, for a connect, or for a write, and no close
  for a client socket. Carrier setup therefore bounds the caller's wait instead of interrupting the
  native call: `exchange` and `connect` run name resolution and every resolved-address connect
  attempt as a task, and select that task's completion against a timer for the setup bound — the
  earlier of `Config.connectTimeout` and the exchange deadline — reporting the typed
  `Error.deadlineExpired` when the timer wins. A completing operation cancels that timer through
  the selection's cleanup instead of leaving it to fire, while the operation itself is never
  cancelled: a lookup or connect already in flight continues after the failure and keeps its own
  resources until it completes. A completion observed at or after the bound is not adopted, so a
  late connect refusal cannot be reported as a connect failure. `Config.connectTimeout` ends at
  the TCP connection: the TLS handshake, request writes, and response reads are governed by
  `Config.deadline` alone. A write already in flight cannot be preempted and can outlast a deadline
  or cancellation signal; the signal is observed at the next phase boundary. A taken-over carrier's
  bounded write bounds only the caller's wait: a native write that outlasts the bound is left
  running and keeps the carrier's socket and TLS session, so its typed `deadlineExpired` does not
  mean the write was cancelled. Every write on a taken-over carrier takes one reservation under the
  carrier's mutex, so a second concurrent write is refused with the typed `sendFailed` before any
  native I/O rather than interleaving. A `Takeover.close` while a write is still running is
  refused with a close note instead of freeing that session, and a later close after the write
  returns performs the teardown. Closing is the write-half `close_notify` of a TLS session; the
  socket handle is finalized rather than eagerly closed.

  A response is never assembled into one whole body here: body actions are delivered exactly as
  the engine emits them.
-/
import Std.Async
import Std.Sync.Mutex
import Http.Client.Config
import Http.Engine
import Http.H2
import Http.H2Driver
import Http.Policy.Reuse
import Tls
import TransportStd.Cancel
import TransportStd.Config
import TransportStd.Error
import TransportStd.Event

namespace TransportStd

open Http
open Std
open Std.Async
open Std.Net

namespace Internal

/-- Where a carrier setup failed: before the TLS session starts, or while establishing that TLS
session over the connected socket. This is internal to the packages: the public routes still
report the unchanged `Error` to their callers. -/
inductive ConnectPhase where
  /-- Carrier setup before the TLS session starts: a scheme or port refusal, name resolution,
  every connect attempt, and a signal observed at the boundary a connect leaves. -/
  | setup
  /-- The TLS session creation and handshake over an already-connected socket. -/
  | tlsHandshake
deriving Repr, BEq

/-- A carrier-setup failure with the phase that produced it. `cause` is the unchanged public
`Error` the same setup failure reports through `connect`, `exchange` and `openExchange`. -/
structure ConnectFailure where
  /-- The phase the failure came from. -/
  phase : ConnectPhase
  /-- The unchanged public failure. -/
  cause : Error
deriving Repr, BEq

end Internal

/-! ## Test seam -/

namespace InternalTesting

/-- Deterministic substitutes for the operations, clock and wait that carrier setup uses.

  This is a test seam, not a supported API: its shape and meaning may change without notice, and
  no production route reads it. `exchangeWith` and `connectWith` run the same carrier-setup code as
  `exchange` and `connect`, including the same bound machinery, with these operations in place of
  the real name resolver, socket connect, monotonic clock and sleep selector. Call `exchange` or
  `connect` for the production behaviour.

  `now` must report monotonic milliseconds in the same domain as `Config.deadline`. A test that
  supplies a non-wall clock must leave the exchange deadline unset, because the response-path
  deadline checks continue to read the process clock. -/
structure SetupHooks where
  /-- The current monotonic millisecond reading. Production reads `IO.monoMsNow`. -/
  now : IO Nat
  /-- Resolve a host and service to socket addresses. Production calls
  `Std.Async.DNS.getAddrInfo` and installs the effective port on every result. -/
  resolve : String → String → UInt16 → IO (Except Error (Array SocketAddress))
  /-- One TCP connect attempt to a resolved address, with a fresh client socket. Production makes
  the socket and calls `Std.Async.TCP.Socket.Client.connect`. -/
  connect : SocketAddress → IO (Except Error TCP.Socket.Client)
  /-- A selector that resolves once the absolute monotonic instant, or later, has passed.
  Production creates a fresh sleep selector for the remaining time. Called only while a bounded
  carrier-setup operation is in flight. The selector's `unregisterFn` cancels the wait; the
  selection runs it whenever it ends with the wait still registered, including when the setup
  operation wins. -/
  waitUntil : Nat → IO (Selector Unit)

/-- A deterministic gate inside a taken-over write's carrier reservation.

  This is a test seam, not a supported API: its shape and meaning may change without notice, and
  no production route reads it. When attached with `takeoverWithWriteGate`, every write that
  reserves the carrier — `Takeover.write` and `Takeover.writeWith?` alike — runs `beforeWrite`
  after that reservation is decided and before the real native write starts. The gate only blocks
  or delays: when it returns, the same write resumes, so a test can hold a native write inside its
  reservation and later release it without replacing the write. -/
structure WriteGate where
  /-- Run once after the write reservation is taken and before the real native write. It may
  block or delay; it does not choose or alter the write outcome. -/
  beforeWrite : IO Unit

/-- Deterministic substitute for the native write that a bounded takeover write waits for.

  This is a test seam, not a supported API: its shape and meaning may change without notice, and
  no production route reads it. `Takeover.writeWith?` runs these hooks instead of the carrier's
  socket or TLS write when they are attached with `takeoverWithWriteHooks`. The replacement is
  still raced against the caller's bound and is never cancelled, so a write that blocks past the
  bound is left running exactly as a native write is. Admission is the carrier's one write
  reservation, taken before the hook runs, so a concurrent write is refused before this hook is
  invoked. `Takeover.write` never reads these hooks. -/
structure WriteHooks where
  /-- One native write. It receives the caller's bytes and reports what a carrier write reports;
  the caller's bound does not shorten it, because the native write itself is not cancellable. -/
  write : ByteArray → IO (Except Error Unit)

/-- Deterministic hook into the taken-over carrier's close, run at the one point where the close
has reserved the teardown but no carrier resource has been released yet.

  This is a test seam, not a supported API: its shape and meaning may change without notice, and
  no production route reads it. When attached with `takeoverWithCloseHooks`, `Takeover.close` runs
  `beforeRelease` only for the call that reserves the close, after that reservation is decided and
  immediately before the real teardown. A close already reserved or refused runs no hook. The hook
  only blocks or delays; when it returns, the same close runs the real teardown and reports the
  carrier's own close note. -/
structure CloseHooks where
  /-- Run once before the reserved close tears the carrier down. It may block or delay; it does
  not choose or alter the close outcome. -/
  beforeRelease : IO Unit

/-- Deterministic hooks into a carrier's public close, at the two points such a close reaches: the
reservation that starts the teardown, and the wait for a teardown another caller reserved.

  This is a test seam, not a supported API: its shape and meaning may change without notice, and
  no production route reads it. When attached with `connectionWithCloseHooks`, the
  `Connection.close` call that reserves the close runs `beforeRelease` after that reservation is
  decided and immediately before the real teardown. A close that finds the carrier already closing
  runs `onWait` immediately before it waits for that teardown's terminal result; a close after the
  teardown finished reports the stored note and runs no hook. A close refused because an exchange
  or a write still holds the carrier runs no hook. Each hook only blocks or delays; when it
  returns, that same close proceeds with the same outcome, and the reserved close reports the
  carrier's own close note. -/
structure ConnectionCloseHooks where
  /-- Run once before the reserved close tears the carrier down. It may block or delay; it does
  not choose or alter the close outcome. -/
  beforeRelease : IO Unit
  /-- Run once by a non-owning close that finds the carrier closing, immediately before it waits
  for the reserved teardown's terminal result. It may block or delay; it does not choose or alter
  the close outcome. -/
  onWait : IO Unit := pure ()

end InternalTesting

/-- The connection mode a request head is rendered with. A request carrying an `Upgrade` field is
rendered in the upgrade mode so the generated `Connection: Upgrade` field is written; every other
request keeps the caller's lifecycle mode. The carrier's own connection mode stays the caller's:
rendering an upgrade does not make the carrier close or stay open after a non-switching response. -/
private def requestHeadMode (request : Request) (connectionMode : Http.Wire.ConnectionMode) :
    Http.Wire.ConnectionMode :=
  if request.headers.any (fun header => header.nameEq "upgrade") then
    .upgrade
  else
    connectionMode

/-! ## Signals -/

/-- A deadline or cancellation signal the adapter observed. The engine calls these inputs: a signal
seen at a phase boundary is fed to the engine, and the failure the engine emits is the error the
exchange reports. -/
private inductive StopSignal where
  | deadline
  | cancel

namespace StopSignal

/-- The engine input this signal carries. -/
private def input : StopSignal → Http.Engine.Input
  | .deadline => .deadline
  | .cancel => .cancel

/-- The typed error a signal names when the engine emits no failure for it, which happens only for
an engine that has already stopped. -/
private def error : StopSignal → Error
  | .deadline => .deadlineExpired
  | .cancel => .cancelled

end StopSignal

/-- The typed error an engine failure produces. The two signal failures keep their own classes;
a wire failure keeps the engine's typed failure. -/
private def errorOfFailure : Http.Engine.Failure → Error
  | .deadlineExpired => .deadlineExpired
  | .cancelled => .cancelled
  | failure => .protocolFailed failure

/-- Apply one stop signal to an engine state: the transition the engine makes and the typed failure
it emits. The failure is read from the transition's own `fail` action, so a signal at a phase
boundary is mapped by the same engine input a parked read uses. -/
private def stopTransition (state : Http.Engine.State) (signal : StopSignal) :
    Http.Engine.Transition × Error :=
  let transition := Http.Engine.step state signal.input
  match transition.actions.findSome? (fun action =>
      match action with
      | .fail failure => some failure
      | _ => none) with
  | some failure => (transition, errorOfFailure failure)
  | none => (transition, signal.error)

/-- Record a stop signal in an engine state and report the failure the engine emits for it. Every
deadline or cancellation observed after `Engine.start` goes through here, so the state a caller
holds is the engine's own successor state rather than a second reading of the signal. -/
private def stopState (state : IO.Ref Http.Engine.State) (signal : StopSignal) : IO Error := do
  let (transition, error) := stopTransition (← state.get) signal
  state.set transition.state
  pure error

/-- Has the exchange deadline passed? The deadline is an absolute monotonic instant, so a read
that starts later gets the remaining time rather than a fresh one. -/
private def deadlineReached (deadlineAt : Option Nat) : IO Bool := do
  match deadlineAt with
  | none => pure false
  | some instant => pure (instant ≤ (← IO.monoMsNow))

/-- The signal that has fired at a phase boundary, cancellation first. `none` means neither. -/
private def firedSignal (deadlineAt : Option Nat) (cancel : Option Cancel) :
    IO (Option StopSignal) := do
  match cancel with
  | some token =>
      if ← token.signalled? then return some .cancel
  | none => pure ()
  if ← deadlineReached deadlineAt then
    return some .deadline
  pure none

/-- The engine's failure when a signal has fired at a phase boundary, `none` when neither has. -/
private def boundaryStop (state : IO.Ref Http.Engine.State) (deadlineAt : Option Nat)
    (cancel : Option Cancel) : IO (Option Error) := do
  match ← firedSignal deadlineAt cancel with
  | some signal => do
      let error ← stopState state signal
      pure (some error)
  | none => pure none

/-- The signal that has fired at a carrier-setup phase boundary, judged against the clock the
setup bound uses. Cancellation is checked first, as it is for a parked read. -/
private def setupFiredSignal (hooks : InternalTesting.SetupHooks) (deadlineAt : Option Nat)
    (cancel : Option Cancel) : IO (Option StopSignal) := do
  match cancel with
  | some token =>
      if ← token.signalled? then return some .cancel
  | none => pure ()
  match deadlineAt with
  | none => pure ()
  | some instant =>
      if instant ≤ (← hooks.now) then return some .deadline
  pure none

/-- The engine's failure when a signal has fired at a carrier-setup phase boundary. During setup
the deadline is judged against the setup clock, which is the process clock on the production
route, and a fired signal is recorded in the engine state the same way a parked read records it. -/
private def setupBoundaryStop (hooks : InternalTesting.SetupHooks)
    (state : IO.Ref Http.Engine.State) (deadlineAt : Option Nat) (cancel : Option Cancel) :
    IO (Option Error) := do
  match ← setupFiredSignal hooks deadlineAt cancel with
  | some signal => do
      let error ← stopState state signal
      pure (some error)
  | none => pure none

/-! ## Reading -/

/-- What one read produced: bytes, the peer's end of input, or a signal that won the race. -/
private inductive ReadResult where
  | data (bytes : ByteArray)
  | endOfInput
  | signal (signal : StopSignal)

/-- Park one socket read and report what it produced. This is the one operation the deadline and
cancellation selectors can win. The deadline is computed as the remaining time before the absolute
instant and a fresh timer is made per read, so a read cannot extend the deadline. -/
private def receiveRaw (socket : TCP.Socket.Client) (config : Config)
    (deadlineAt : Option Nat) : IO (Except Error ReadResult) := do
  match ← firedSignal deadlineAt config.cancel with
  | some signal => pure (.ok (.signal signal))
  | none =>
      try
        let recv : Selectable ReadResult :=
          { selector := TCP.Socket.Client.recvSelector socket config.recvChunkSize
            cont := fun received => pure <| match received with
              | some bytes => .data bytes
              | none => .endOfInput }
        let mut selectables : Array (Selectable ReadResult) := #[recv]
        if let some deadlineInstant := deadlineAt then
          let remaining := deadlineInstant - (← IO.monoMsNow)
          let sleeper ← Async.block (Selector.sleep (Std.Time.Millisecond.Offset.ofNat remaining))
          selectables := selectables.push
            { selector := sleeper, cont := fun () => pure (.signal .deadline) }
        if let some token := config.cancel then do
          let cancelSelector ← token.selector
          selectables := selectables.push
            { selector := cancelSelector, cont := fun () => pure (.signal .cancel) }
        let result ← Async.block (Selectable.one selectables)
        pure (.ok result)
      catch e =>
        pure (.error (.receiveFailed s!"reading the response: {e}"))

/-! ## TLS transport -/

/-- Write one ciphertext array to the socket. -/
private def sendCiphertext (socket : TCP.Socket.Client) (bytes : ByteArray) :
    IO (Except Error Unit) := do
  if bytes.isEmpty then
    pure (.ok ())
  else
    try
      Async.block (TCP.Socket.Client.sendAll socket #[bytes])
      pure (.ok ())
    catch e =>
      pure (.error (.sendFailed s!"writing TLS ciphertext: {e}"))

/-- Send every ciphertext array the session has queued, until it reports none. Called after every
session operation, including a completing handshake, because any of them can queue output the
session waits to see sent. -/
private partial def drainOutput (socket : TCP.Socket.Client) (session : Tls.Session)
    (fuel : Nat) : IO (Except Error Unit) := do
  if fuel = 0 then
    pure (.error (.sendFailed "the TLS session kept queuing ciphertext without draining"))
  else
    let bytes ← Tls.Session.takeOutput session
    if bytes.isEmpty then
      pure (.ok ())
    else
      match ← sendCiphertext socket bytes with
      | .error error => pure (.error error)
      | .ok () => drainOutput socket session (fuel - 1)

/-- Drive the handshake to completion. Every call's queued ciphertext is drained and sent; a want
for input parks one socket read and feeds it. A transport end is reported once with `inputEof`,
after which the session classifies the stream rather than waiting for bytes that cannot arrive. -/
private partial def pumpHandshake (socket : TCP.Socket.Client) (session : Tls.Session)
    (config : Config) (deadlineAt : Option Nat) (state : IO.Ref Http.Engine.State)
    (inputEnded : IO.Ref Bool) (fuel : Nat) : IO (Except Error Unit) := do
  if fuel = 0 then
    return .error (.tls .handshake)
  match ← boundaryStop state deadlineAt config.cancel with
  | some error => return .error error
  | none =>
      match ← Tls.Session.handshake session with
      | .error error => return .error (.tls error)
      | .ok step => do
          match ← drainOutput socket session 65536 with
          | .error error => return .error error
          | .ok () =>
              match step with
              | .complete => pure (.ok ())
              | .wantOutput => pumpHandshake socket session config deadlineAt state inputEnded (fuel - 1)
              | .wantInput =>
                  match ← receiveRaw socket config deadlineAt with
                  | .error error => pure (.error error)
                  | .ok (.signal signal) => do
                      let error ← stopState state signal
                      pure (.error error)
                  | .ok (.data bytes) => do
                      match ← Tls.Session.feed session bytes with
                      | .error error => pure (.error (.tls error))
                      | .ok () => do
                          match ← drainOutput socket session 65536 with
                          | .error error => pure (.error error)
                          | .ok () =>
                              pumpHandshake socket session config deadlineAt state inputEnded (fuel - 1)
                  | .ok .endOfInput =>
                      if ← inputEnded.get then
                        pure (.error (.tls .truncated))
                      else do
                        inputEnded.set true
                        Tls.Session.inputEof session
                        pumpHandshake socket session config deadlineAt state inputEnded (fuel - 1)

/-- Once the transport ends while a TLS write waits for input, report that EOF to the session and
read until it distinguishes a peer `close_notify` from TLS truncation. Plaintext already pending
cannot be delivered because `exchange` has not returned with a complete request write. -/
private partial def finishWriteAtEof (socket : TCP.Socket.Client) (session : Tls.Session)
    (config : Config) : IO (Except Error Unit) := do
  match ← Tls.Session.read session (max 1 config.recvChunkSize.toNat) with
  | .error error => do
      let _ ← drainOutput socket session 65536
      pure (.error (.tls error))
  | .ok outcome => do
      match ← drainOutput socket session 65536 with
      | .error error => pure (.error error)
      | .ok () =>
          match outcome with
          | .data _ => finishWriteAtEof socket session config
          | .eof =>
              pure (.error (.sendFailed
                "the TLS peer sent close_notify before the request write completed"))
          | .wantRead => pure (.error (.tls .truncated))
          | .wantWrite => finishWriteAtEof socket session config

/-- Write one plaintext buffer into the session, resuming at the accepted offset on a short write.
A want for input parks one socket read and feeds it; a want for output drains the session. -/
private partial def writeTls (socket : TCP.Socket.Client) (session : Tls.Session)
    (config : Config) (deadlineAt : Option Nat) (state : IO.Ref Http.Engine.State)
    (inputEnded : IO.Ref Bool) (bytes : ByteArray) (offset : USize) (stalls : Nat) :
    IO (Except Error Unit) := do
  if offset.toNat ≥ bytes.size then
    pure (.ok ())
  else if stalls = 0 then
    pure (.error (.sendFailed "the TLS session accepted no plaintext"))
  else
    match ← boundaryStop state deadlineAt config.cancel with
    | some error => pure (.error error)
    | none =>
        match ← Tls.Session.write session bytes offset with
        | .error error => pure (.error (.tls error))
        | .ok outcome => do
            match ← drainOutput socket session 65536 with
            | .error error => pure (.error error)
            | .ok () =>
                match outcome with
                | .written count =>
                    if count == 0 then
                      writeTls socket session config deadlineAt state inputEnded bytes offset (stalls - 1)
                    else
                      writeTls socket session config deadlineAt state inputEnded bytes (offset + count) stalls
                | .wantWrite =>
                    writeTls socket session config deadlineAt state inputEnded bytes offset (stalls - 1)
                | .wantRead =>
                    match ← receiveRaw socket config deadlineAt with
                    | .error error => pure (.error error)
                    | .ok (.signal signal) => do
                        let error ← stopState state signal
                        pure (.error error)
                    | .ok (.data ciphertext) => do
                        match ← Tls.Session.feed session ciphertext with
                        | .error error => pure (.error (.tls error))
                        | .ok () => do
                            match ← drainOutput socket session 65536 with
                            | .error error => pure (.error error)
                            | .ok () =>
                                writeTls socket session config deadlineAt state inputEnded bytes offset (stalls - 1)
                    | .ok .endOfInput => do
                        if ← inputEnded.get then
                          finishWriteAtEof socket session config
                        else do
                          inputEnded.set true
                          Tls.Session.inputEof session
                          finishWriteAtEof socket session config


/-- Read one plaintext increment from the session. `.endOfInput` is the peer's `close_notify` and
nothing else: a stream that ended without one is `Error.tls .truncated`, so the two stay
distinguishable. -/
private partial def readTlsPlaintext (socket : TCP.Socket.Client) (session : Tls.Session)
    (config : Config) (deadlineAt : Option Nat) (inputEnded : IO.Ref Bool)
    (fuel : Nat) : IO (Except Error ReadResult) := do
  if fuel = 0 then
    pure (.error (.receiveFailed "the TLS session made no read progress"))
  else
    match ← firedSignal deadlineAt config.cancel with
    | some signal => pure (.ok (.signal signal))
    | none =>
        match ← Tls.Session.read session config.recvChunkSize.toNat with
        | .error error => pure (.error (.tls error))
        | .ok outcome => do
            match ← drainOutput socket session 65536 with
            | .error error => pure (.error error)
            | .ok () =>
                match outcome with
                | .data bytes =>
                    if bytes.isEmpty then
                      readTlsPlaintext socket session config deadlineAt inputEnded (fuel - 1)
                    else
                      pure (.ok (.data bytes))
                | .eof => pure (.ok .endOfInput)
                | .wantWrite =>
                    readTlsPlaintext socket session config deadlineAt inputEnded (fuel - 1)
                | .wantRead =>
                    match ← receiveRaw socket config deadlineAt with
                    | .error error => pure (.error error)
                    | .ok (.signal signal) => pure (.ok (.signal signal))
                    | .ok (.data ciphertext) => do
                        match ← Tls.Session.feed session ciphertext with
                        | .error error => pure (.error (.tls error))
                        | .ok () => do
                            match ← drainOutput socket session 65536 with
                            | .error error => pure (.error error)
                            | .ok () =>
                                readTlsPlaintext socket session config deadlineAt inputEnded
                                  (fuel - 1)
                    | .ok .endOfInput =>
                        if ← inputEnded.get then
                          pure (.error (.tls .truncated))
                        else do
                          inputEnded.set true
                          Tls.Session.inputEof session
                          readTlsPlaintext socket session config deadlineAt inputEnded (fuel - 1)

/-! ## Carriers and exchanges -/

/-- The origin a carrier is bound to: the lowercased scheme, the lowercased host, and the
effective port. The carrier's connection and, for `https`, its certificate verification are for
this origin alone, so a further exchange must name the same origin. -/
private structure Origin where
  scheme : String
  host : String
  port : UInt16

namespace Origin

private def ofRequest (scheme : String) (request : Request) (port : UInt16) : Origin :=
  { scheme, host := request.url.host.toLower, port }

private def describe (origin : Origin) : String :=
  s!"{origin.scheme}://{origin.host}:{origin.port.toNat}"

/-- Whether a request, with its scheme already lowercased and its effective port resolved, names
the same origin. -/
private def isSameOrigin (origin : Origin) (scheme : String) (request : Request) (port : UInt16) :
    Bool :=
  origin.scheme == scheme && origin.host == request.url.host.toLower && origin.port == port

end Origin

/-- What holds one carrier's native transport: one write, a reserved close, or neither. -/
private inductive CarrierActivity where
  /-- No write and no close holds the carrier. -/
  | idle
  /-- One native write holds the carrier until it actually completes, even after the caller's
  bounded wait has already returned its deadline failure. -/
  | writing
  /-- A close has reserved the carrier; its teardown may still be running. -/
  | closing
  /-- The reserved close's teardown finished. -/
  | closed

/-- The mutable disposition of one carrier, guarded by its connection's mutex. Start, write, and
close decide from this one value, so a second start cannot pass the eligibility check while the
first is still writing, a second write cannot start beside the first, and a close cannot mark a
carrier a write or start has already reserved. -/
private structure CarrierState where
  /-- Whether the carrier is idle, carrying one write, or closed (reserved or finished). -/
  activity : CarrierActivity := .idle
  /-- Whether the last completed exchange left the carrier eligible for another exchange. -/
  reusable : Bool := true
  /-- Whether an exchange holds the carrier; the carrier carries at most one at a time. -/
  inFlight : Bool := false

namespace Connection

/-- The native resources and mutable disposition one open carrier owns: the connected socket, the
verified TLS session when the scheme is `https`, and the close and exchange state. This is
private carrier state: no public operation returns it, and the capability handle's dispatcher
closure captures it. -/
private structure Raw where
  /-- The connected client socket. -/
  socket : TCP.Socket.Client
  /-- The TLS session of an `https` carrier, `none` for `http`. -/
  tls : Option Tls.Session
  config : Config
  /-- The origin the carrier was opened for. -/
  origin : Origin
  /-- Whether the transport's end was reported to the session with `inputEof`. -/
  inputEnded : IO.Ref Bool
  /-- Why the carrier's close could not finish, when it could not. -/
  closeNote : IO.Ref (Option Error)
  /-- Whether the reserved close has published its terminal result. A close that another caller
  owns awaits this before reporting the carrier's close note, so it never reads the note of a
  teardown still running. -/
  closeDone : IO.Promise Unit
  /-- The carrier's write activity, reuse, and in-flight disposition, guarded by this mutex. Every
  start, write, close, and exchange transition decides from this one value rather than reading
  separate fields across an asynchronous carrier step. -/
  state : Std.Mutex CarrierState

/-- The private implementation a `Connection` capability dispatches over. -/
private structure Impl where
  raw : Raw

/-- The controls a caller has attached to a connection handle. `closeHooks` is `none` in
production and is set only by the documented test seam. -/
private structure Hooks where
  /-- Deterministic close hooks a test attaches to this carrier, `none` in production. Only
  `Connection.close` reads them: the reserving call immediately before the real release, and a
  non-owning call immediately before it waits for that release. -/
  closeHooks : Option InternalTesting.ConnectionCloseHooks := none

end Connection

namespace Takeover

/-- The controls one taken-over read is bounded by.

`deadline` is a relative bound on this read, measured from the moment it starts; `deadlineAt` is an
absolute monotonic instant in the same domain as `IO.monoMsNow`, so several reads can share one
budget measured once by the caller. When both are supplied the earlier is enforced, and an expired
bound is refused before the read starts rather than after a timer is armed. `cancel` is the
one-shot handle the read parks against. The controls replace the carrier's configured cancellation
for the read: `cancel := none` makes the read un-cancellable, so a caller that wants the carrier's
own handle passed at construction must pass it here explicitly. -/
structure ReadControls where
  /-- The relative bound on this read. `none` waits with no bound. -/
  deadline : Option Std.Time.Millisecond.Offset := none
  /-- The absolute monotonic instant this read must finish by, `none` for no absolute bound. -/
  deadlineAt : Option Nat := none
  /-- The cancellation handle this read parks against, `none` for no cancellation. -/
  cancel : Option Cancel := none

/-- The controls one taken-over write is bounded by.

`deadline` is a relative bound on the caller's wait for the write, measured from the moment the call
starts; `deadlineAt` is an absolute monotonic instant in the same domain as `IO.monoMsNow`, so
several writes can share one budget measured once by the caller. When both are supplied the earlier
is enforced, and the bound is checked inside the write task immediately before the native write
starts, so a task scheduled after the bound has passed starts no write. The native write itself
cannot be interrupted: when the bound passes first, `Error.deadlineExpired` is reported while the
write continues in the background and retains the carrier's socket and TLS session until it
finishes, so a caller must not treat the carrier as released or free it; `Takeover.close` refuses
while that write is still running. A TLS write also observes the bound at each phase boundary and
stops queuing new plaintext once it has passed. Every write takes the carrier's one write
reservation before any native I/O: a write while another write or a close reservation holds the
carrier is refused with `Error.sendFailed` rather than interleaving. -/
structure WriteControls where
  /-- The relative bound on this write's wait. `none` waits with no bound. -/
  deadline : Option Std.Time.Millisecond.Offset := none
  /-- The absolute monotonic instant this write's wait must end by, `none` for no absolute
  bound. -/
  deadlineAt : Option Nat := none

/-- The private implementation a `Takeover` capability dispatches over. -/
private structure Impl where
  connection : Connection.Impl
  /-- The engine state the exchange ended in; a switched state makes a stop signal emit nothing
  while still yielding the adapter's cancellation or deadline error. -/
  state : IO.Ref Http.Engine.State
  /-- The exact bytes read after the response head, the caller's first payload input. -/
  prefetched : ByteArray

/-- The controls a caller has attached to a takeover handle. All fields are `none` in production
and are set only by the documented test seams. -/
private structure Hooks where
  /-- A deterministic native write a test attaches to this takeover, `none` in production. Only
  `writeWith?` reads it; `write` always uses the carrier's own socket or TLS session. -/
  writeHooks : Option InternalTesting.WriteHooks := none
  /-- A deterministic pre-release hook a test attaches to this takeover, `none` in production.
  Only the `close` call that reserves the teardown reads it, immediately before the real
  release. -/
  closeHooks : Option InternalTesting.CloseHooks := none
  /-- A deterministic gate a test attaches to this takeover, `none` in production. Every write
  that reserves the carrier runs it after the reservation and before the real native write. -/
  writeGate : Option InternalTesting.WriteGate := none

private inductive Slot where
  | prefetched
  | hooks
  | read
  | readWith
  | write
  | writeWith
  | close

private inductive Command : Slot → Type where
  | prefetched : Command .prefetched
  | hooks : Command .hooks
  | read : Command .read
  | readWith : ReadControls → Command .readWith
  | write : Hooks → ByteArray → Command .write
  | writeWith : Hooks → ByteArray → WriteControls → Command .writeWith
  | close : Hooks → Command .close

/-- What each taken-over operation delivers: the pure prefetched observation, the attached
controls, and the effectful read, write and close results. No branch carries the implementation,
the raw carrier state, the backing connection capability, or its socket. -/
private def Result : Slot → Type
  | .prefetched => ByteArray
  | .hooks => Hooks
  | .read => IO (Except Error (Option ByteArray))
  | .readWith => IO (Except Error (Option ByteArray))
  | .write => IO (Except Error Unit)
  | .writeWith => IO (Except Error Unit)
  | .close => IO (Option Error)

end Takeover

/-- A carrier taken over after a switching response. The carrier is still open, and `prefetched` is
every byte already read after the response head terminator, so it is the caller's first payload
input. The carrier is transferred once: no further HTTP exchange may start on it, and the caller
drives it with `read?`, `readWith?`, `write`, `writeWith?`, and `close`.

The value is a capability over the private carrier implementation: this library issues it from
`Exchange.takeover?`, and its operations are admitted by the one private dispatcher closure that is
its only private state. The constructor and that dispatcher field are private, so an ordinary
consumer cannot extract the connection or socket the takeover drives; every read, write, and close
that reaches the carrier goes through the dispatcher, which keeps the write reservation and the
close admission. -/
structure Takeover where
  private mk ::
  /-- The exact bytes read after the response head terminator, the caller's first payload input. -/
  prefetched : ByteArray
  /-- The takeover's one private dispatcher. Every operation, and the carrier behind it, is
  reached through this closure. -/
  private run : ∀ {s : Takeover.Slot}, Takeover.Command s → Takeover.Result s

/-- Why a carrier could not start an exchange. -/
inductive ConnectionError where
  /-- The carrier is already carrying an exchange; that exchange must be drained first. -/
  | busy
  /-- The carrier is closed, or its last response ended or refused the connection. -/
  | notReusable (detail : String)
  /-- The exchange's own transport failure, before its response began. -/
  | exchange (error : Error)
deriving Repr, BEq

/-- The refusal as one line, naming its class and detail. -/
def ConnectionError.toString : ConnectionError → String
  | .busy => "the connection is already carrying an exchange"
  | .notReusable detail => s!"the connection cannot carry another exchange: {detail}"
  | .exchange error => error.toString

instance : ToString ConnectionError := ⟨ConnectionError.toString⟩

/-- One native socket write a deferred request body has started. The promise resolves only when
the native write has actually returned, so the carrier is not freed or handed over while the write
can still use its socket or TLS session. -/
private structure WireJob where
  promise : IO.Promise (Except Error Unit)

/-- The deferred request body's send in progress: the adopted reader or the source opener still
running, the framing state, the plaintext framing not yet handed to the transport, TLS ciphertext
waiting for the socket, the one native socket write that may still be running, and the one body
pull in flight. A response head delivered while this progress still has source left marks the
source abandoned: no further pull or request write is started, a late opener result is discarded,
the queued remainder is discarded, and only an already-issued native write is left to settle. -/
private structure SendProgress where
  /-- The reader, once the source has opened. -/
  reader : Option Http.BodyReader := none
  declared : Option Nat
  written : Nat := 0
  /-- Whether the reader has reported its end. -/
  sourceEnded : Bool := false
  /-- Request plaintext framing waiting to be handed to the transport. -/
  segments : Array ByteArray := #[]
  /-- The prefix of `segments[0]` a TLS session has already accepted. -/
  segmentOffset : USize := 0
  /-- TLS ciphertext the session queued and the socket has not been offered yet. -/
  ciphertext : Array ByteArray := #[]
  /-- The one native socket write in flight. -/
  wire : Option WireJob := none
  /-- The one body pull in flight. -/
  pull : Option (IO.Promise (Except Error Http.BodyRead)) := none
  /-- The one source open in flight, or its resolved result until the pump adopts it. -/
  opening : Option (IO.Promise (Except Error Http.BodyReader)) := none
  /-- Whether a final response won before the source was exhausted. -/
  abandoned : Bool := false

/-- What one transport-pump step produced. -/
private inductive PumpOutcome where
  /-- An engine input the caller must feed before it reads the next increment. -/
  | input (input : Http.Engine.Input)
  /-- The pump has no work left: the source is written and every write settled, or an abandoned
  source has no write still running. -/
  | done

/-- The per-exchange bookkeeping one started exchange takes from the carrier dispatcher; the
public route pairs it with the safe, library-issued `Connection` capability and the request's
connection mode to build the `Exchange` value the caller drives. It holds the measured exchange
deadline and the references the exchange owns: the engine state, the queued engine actions, the
bytes prefetched after a switching response head, the terminal flag, the request body source not
yet pulled, and whether the final response head has been delivered. It holds no carrier
implementation and no raw socket: those stay inside the connection's private dispatcher, and every
carrier read, write, or claim the exchange performs goes back through that capability. -/
private structure ExchangeSeed where
  deadlineAt : Option Nat
  state : IO.Ref Http.Engine.State
  pending : IO.Ref (Array Http.Engine.Action)
  upgraded : IO.Ref (Option ByteArray)
  finished : IO.Ref Bool
  deferredBody : IO.Ref (Option Http.BodySource)
  headSeen : IO.Ref Bool
  sending : IO.Ref (Option SendProgress)
  sourceAbandoned : IO.Ref Bool
  refusalPending : IO.Ref Bool

namespace Connection

private inductive Slot where
  | hooks
  | reusable
  | close
  | start
  | closeNote
  | takeover
  | readExchange
  | readExchangeCount
  | writeExchange
  | writeDeferred
  | refuseReuse
  | finishExchange
  | terminateExchange
  | releaseClaim
  | pumpSend
  | settleSend

private inductive Command : Slot → Type where
  | hooks : Command .hooks
  | reusable : Command .reusable
  | close : Hooks → Command .close
  | start : Request → Http.Wire.ConnectionMode → Command .start
  | closeNote : Command .closeNote
  | takeover : IO.Ref Http.Engine.State → ByteArray → Command .takeover
  | readExchange : Option Nat → Command .readExchange
  | readExchangeCount : Option Nat → Nat → Command .readExchangeCount
  | writeExchange : IO.Ref Http.Engine.State → Option Nat → ByteArray → Command .writeExchange
  | writeDeferred : IO.Ref Http.Engine.State → Option Nat → Http.BodySource →
      Command .writeDeferred
  | refuseReuse : Command .refuseReuse
  | finishExchange : Http.Wire.ConnectionMode → Command .finishExchange
  | terminateExchange : Command .terminateExchange
  | releaseClaim : Command .releaseClaim
  | pumpSend : Option Nat → IO.Ref (Option SendProgress) → Bool → Command .pumpSend
  | settleSend : IO.Ref (Option SendProgress) → Command .settleSend

/-- What each carrier operation delivers: the attached controls, the public query and close
results, the exchange or takeover this library issues, and the internal carrier steps the
`Exchange` operations dispatch. No branch carries the implementation, the raw carrier state, the
backing takeover capability, or the socket. -/
private def Result : Slot → Type
  | .hooks => Hooks
  | .reusable => IO Bool
  | .close => IO (Except ConnectionError (Option Error))
  | .start => IO (Except ConnectionError ExchangeSeed)
  | .closeNote => IO (Option Error)
  | .takeover => IO (Option Takeover)
  | .readExchange => IO (Except Error ReadResult)
  | .readExchangeCount => IO (Except Error (Option ByteArray))
  | .writeExchange => IO (Except Error Unit)
  | .writeDeferred => IO (Except Error Unit)
  | .refuseReuse => IO Unit
  | .finishExchange => IO Unit
  | .terminateExchange => IO Unit
  | .releaseClaim => IO Unit
  | .pumpSend => IO (Except Error PumpOutcome)
  | .settleSend => IO Bool

end Connection

/-- One open carrier: a connected client socket and, for `https`, one verified TLS session. It
carries one exchange at a time, and only while the previous response leaves it reusable. The
reuse disposition is recorded here as the response is read, so a caller never reconstructs it
from framing the engine has already cleared.

The value is a capability over the private carrier implementation: this library issues it from
`TransportStd.connect`, and its operations are admitted by the one private dispatcher closure that
is its only state. The constructor and that field are private, so an ordinary consumer cannot
extract the socket or TLS session the connection owns; every exchange and close that reaches the
carrier goes through the dispatcher, which keeps the carrier's reservation and close accounting. -/
structure Connection where
  private mk ::
  /-- The connection's one private dispatcher. Every operation, and the socket and TLS session
  behind it, is reached through this closure. -/
  private run : ∀ {s : Connection.Slot}, Connection.Command s → Connection.Result s

/-- One live exchange. The carrier, the engine state and the unconsumed actions are private: a
caller advances the exchange through `nextEvent`, ends it early with `close`, and inspects the
close through `closeError?`. -/
structure Exchange where
  private mk ::
  /-- The carrier this exchange reads from and writes to. -/
  private connection : Connection
  /-- The connection mode the request head was rendered with. -/
  private connectionMode : Http.Wire.ConnectionMode
  /-- The absolute monotonic instant the exchange deadline names, `none` without a deadline. -/
  private deadlineAt : Option Nat
  private state : IO.Ref Http.Engine.State
  private pending : IO.Ref (Array Http.Engine.Action)
  /-- The exact bytes read after a switching response head, when the exchange ended at one. -/
  private upgraded : IO.Ref (Option ByteArray)
  private finished : IO.Ref Bool
  /-- The request body source this exchange still has to write, `none` once the whole request has
  been written. `openExchange` leaves an unpulled source here so the response head can be
  delivered before the source is first pulled; the caller's next ordinary pull writes it, while
  `nextEventWhileSending` opens and pulls it beside the response read. -/
  private deferredBody : IO.Ref (Option Http.BodySource)
  /-- Whether the final response head has been delivered to the caller. The ordinary deferred
  write starts only after this, so the head precedes the first source pull there; the sending
  route opens and pulls the source beside the response read instead. -/
  private headSeen : IO.Ref Bool
  /-- The deferred request body's send in progress, `none` until a step starts writing it or once
  it is finished. -/
  private sending : IO.Ref (Option SendProgress)
  /-- Whether a final response arrived while the deferred source still had bytes to write. -/
  private sourceAbandoned : IO.Ref Bool
  /-- Whether the one typed send refusal for an abandoned source is still to be reported, after
  the response stream has ended. -/
  private refusalPending : IO.Ref Bool
  /-- The request the one-stream HTTP/2 exchange still has to drive, `none` for an HTTP/1.1
  exchange or once the HTTP/2 exchange has run. A negotiated `h2` selection on the one-shot route
  is performed on the caller's first pull, so the handle is issued before any h2 frame is
  written. -/
  private h2 : Option (IO.Ref (Option Request))

/-- Why the adapter could not finish closing the carrier. This is not a response failure: a
response that completed is complete, and the close runs after its outcome is decided. -/
def Exchange.closeError? (exchange : Exchange) : IO (Option Error) :=
  exchange.connection.run .closeNote

/-- What a close reservation attempt decided. -/
private inductive CloseReservation where
  /-- This caller reserved the close and owns the teardown. -/
  | owned
  /-- The close was already reserved or has run; this caller must not free anything. A carrier
  still closing waits for that close's terminal result and only then reports the stored note; a
  carrier whose teardown has finished reports the stored note at once. -/
  | already
  /-- A write still holds the carrier; nothing was closed or released. -/
  | refused (error : Error)

/-- Reserve the carrier's close under its mutex. A write that still holds the carrier refuses the
reservation with the typed deferred note and is left untouched, so a later close after that write
completes can reserve the close. The reservation is sticky: the owner marks the carrier closing
before teardown, so no later close runs the teardown again. A later close that finds the carrier
still closing is a non-owner waiter: it awaits that teardown's terminal result and only then
reports the stored close note. A later close that finds the carrier closed reports the stored note
immediately. -/
private def claimClose (impl : Connection.Impl) : IO CloseReservation :=
  impl.raw.state.atomically do
    let state ← get
    match state.activity with
    | .writing =>
        return .refused (.sendFailed
          "a carrier write is still running, so the carrier was not closed")
    | .closing | .closed => return .already
    | .idle =>
        set { state with activity := .closing, reusable := false }
        return .owned

/-- The Linux `ENOTCONN` errno: the socket is not connected, which is what a write-side shutdown
reports when the peer's abortive close has already ended the connection. -/
private def linuxENOTCONN : UInt32 := 107

/-- Classify one exception from a carrier's socket write-side shutdown. Linux reports
`ENOTCONN` (107) as `invalidArgument` when the peer has already disconnected; the shutdown then
has nothing left to do, so it is a completed shutdown rather than a close failure. Only the exact
`invalidArgument none linuxENOTCONN _` shape is benign; `invalidArgument` carrying any other errno,
and every other exception, is the typed `sendFailed` note. The exception's message is rendered
into that note and is never inspected. -/
private def socketShutdownResult (error : IO.Error) : Except Error Unit :=
  match error with
  | .invalidArgument none errno _ =>
      if errno == linuxENOTCONN then
        .ok ()
      else
        .error (.sendFailed s!"shutting down the socket write side: {error}")
  | _ => .error (.sendFailed s!"shutting down the socket write side: {error}")

/-- Tear down a carrier whose close this caller reserved: queue this side's `close_notify`, send
what the close queued, and free the session, then shut down the socket's write side. Closing is
best effort because the exchange outcome is already decided when it runs; a failure is preserved
in the carrier's close note rather than replacing that outcome. A write-side shutdown that reports
Linux `ENOTCONN` because the peer already closed is not a failure: it recorded no close note, so a
caller that observed the reset first still sees the clean `.ok none` result. `Std.Async` has no full
client-socket close, so its remaining resources may be finalized later. -/
private def releaseCarrierResources (impl : Connection.Impl) : IO Unit := do
  match impl.raw.tls with
  | none => pure ()
  | some session => do
      let note ← IO.mkRef (none : Option Error)
      let started : Option Tls.ShutdownOutcome ←
        try
          pure (some (← Tls.Session.shutdown session))
        catch e => do
          note.set (some (.sendFailed s!"starting the TLS close: {e}"))
          pure none
      match started with
      | some .refused =>
          -- The session produced no close_notify; the record layer refused the alert.
          if (← note.get).isNone then note.set (some (.tls .record))
      | _ => pure ()
      let rec drain (fuel : Nat) : IO Unit := do
        if fuel = 0 then
          pure ()
        else do
          let bytes ← Tls.Session.takeOutput session
          if bytes.isEmpty then
            pure ()
          else do
            let sent : Except Error Unit ←
              try
                Async.block (TCP.Socket.Client.sendAll impl.raw.socket #[bytes])
                pure (.ok ())
              catch e =>
                pure (.error (.sendFailed s!"sending the TLS close_notify: {e}"))
            match sent with
            | .error error => do
                if (← note.get).isNone then
                  note.set (some error)
            | .ok () => pure ()
            drain (fuel - 1)
      drain 64
      Tls.Session.free session
      impl.raw.closeNote.set (← note.get)
  let socketShutdown : Except Error Unit ←
    try
      Async.block (TCP.Socket.Client.shutdown impl.raw.socket)
      pure (.ok ())
    catch e =>
      pure (socketShutdownResult e)
  match socketShutdown with
  | .error error => do
      if (← impl.raw.closeNote.get).isNone then
        impl.raw.closeNote.set (some error)
  | .ok () => pure ()

/-- Tear down a carrier whose close this caller reserved and publish the terminal result. The
close note and the closed activity are final before that result is published, so a close another
caller owns reports the same stored note rather than reading the note of a teardown still
running. A teardown failure that escapes the resource release is preserved in the close note
before the result is published and is still raised to this caller. -/
private def releaseCarrier (impl : Connection.Impl) : IO Unit := do
  try
    releaseCarrierResources impl
  catch error => do
    if (← impl.raw.closeNote.get).isNone then
      impl.raw.closeNote.set (some (.sendFailed s!"releasing the carrier: {error}"))
    throw error
  finally
    impl.raw.state.atomically do
      let state ← get
      match state.activity with
      | .closing => set { state with activity := .closed }
      | _ => pure ()
    impl.raw.closeDone.resolve ()

/-- Wait until the reserved close has published its terminal result. A close that another caller
owns uses this before reading the carrier's close note, so it reports that note only once the
teardown is over and the carrier's activity and note are final. A close that already completed
resolves the wait at once. -/
private def awaitClose (impl : Connection.Impl) : IO Unit := do
  let _ ← IO.wait impl.raw.closeDone.result?
  pure ()

/-- Close the carrier once: the caller that reserves the close tears it down, every later call
leaves it alone, and a close refused because a write still holds the carrier releases nothing. -/
private def closeConnection (impl : Connection.Impl) : IO Unit := do
  match ← claimClose impl with
  | .owned => releaseCarrier impl
  | .already => pure ()
  | .refused _ => pure ()

/-- Reserve the carrier for one exchange, atomically and before the request's first write. The
refusals are the eligibility checks this one decision replaces, so a second start cannot pass them
while the first still writes. -/
private def claimExchange (impl : Connection.Impl) :
    IO (Except ConnectionError Unit) :=
  impl.raw.state.atomically do
    let state ← get
    match state.activity with
    | .closing | .closed =>
        return .error (.notReusable "the connection is closed")
    | .writing =>
        return .error .busy
    | .idle =>
        if state.inFlight then
          return .error .busy
        else if !state.reusable then
          return .error (.notReusable "the previous response ended the connection")
        else do
          set { state with inFlight := true }
          return .ok ()

/-- Record the exchange reservation on a carrier that has not been returned to a caller yet, so
nothing can compete for it. The same mutex and the same reservation are used as for a reused
carrier, which keeps the one-shot route on one release path. -/
private def reserveFresh (impl : Connection.Impl) : IO Unit :=
  impl.raw.state.atomically do
    let state ← get
    set { state with inFlight := true }

/-- Release the exchange's reservation, on every terminal path: a start whose request write failed,
a completed response, and a terminal exchange failure. -/
private def releaseClaim (impl : Connection.Impl) : IO Unit :=
  impl.raw.state.atomically do
    let state ← get
    set { state with inFlight := false }

/-- Whether the carrier can start an exchange now: it is open, no exchange holds it, and the last
completed response left it reusable. A fresh carrier is eligible. -/
private def reusableImpl (impl : Connection.Impl) : IO Bool :=
  impl.raw.state.atomically do
    let state ← get
    match state.activity with
    | .idle => return !state.inFlight && state.reusable
    | _ => return false

/-- Whether the carrier can start an exchange now: it is open, no exchange holds it, and the last
completed response left it reusable. A fresh carrier is eligible. -/
def Connection.reusable? (connection : Connection) : IO Bool :=
  connection.run .reusable

/-- What one `Connection.close` reservation decision produced. -/
private inductive CloseClaim where
  /-- This caller reserved the close and owns the teardown. -/
  | owned
  /-- Another caller has reserved the close; its teardown may still be running. -/
  | closing
  /-- The reserved close has already published its terminal result. -/
  | closed

/-- Close the carrier: queue this side's TLS `close_notify` when a session exists, then shut down
the socket's write side. This lets the peer observe EOF after queued writes without promising that
the full client socket's resources have been reclaimed. A carrier an exchange holds is refused as
`.error .busy` without touching it, because that exchange's next read would use a freed session and
because the caller driving the exchange may be the one calling here. A carrier a taken-over write
holds is likewise refused as `.busy`: nothing is closed or released, and a later close after the
write completes is admitted. Once the close is reserved it is sticky: no later call runs the
teardown again. A call that finds the carrier still closing waits for the reserved teardown's
terminal result and only then reports the stored close note; a call that finds the carrier closed
reports the stored note immediately. -/
private def closeImpl (impl : Connection.Impl) (hooks : Connection.Hooks) :
    IO (Except ConnectionError (Option Error)) := do
  let claimed : Except ConnectionError CloseClaim ← impl.raw.state.atomically do
    let state ← get
    if state.inFlight then
      return .error .busy
    else
      match state.activity with
      | .writing => return .error .busy
      | .closing => return .ok .closing
      | .closed => return .ok .closed
      | .idle => do
          set { state with activity := .closing, reusable := false }
          return .ok .owned
  match claimed with
  | .error error => pure (.error error)
  | .ok .owned => do
      if let some hooks := hooks.closeHooks then
        hooks.beforeRelease
      releaseCarrier impl
      pure (.ok (← impl.raw.closeNote.get))
  | .ok .closing => do
      if let some hooks := hooks.closeHooks then
        hooks.onWait
      awaitClose impl
      pure (.ok (← impl.raw.closeNote.get))
  | .ok .closed => do
      awaitClose impl
      pure (.ok (← impl.raw.closeNote.get))

/-- Close the carrier once with the controls attached to this handle. The public operation
dispatches through the library's private handler, so the caller cannot bypass the close
admission. -/
def Connection.close (connection : Connection) :
    IO (Except ConnectionError (Option Error)) :=
  connection.run (.close (connection.run .hooks))

namespace Connection

/-- Re-issue a connection handle with modified attached controls. The returned handle delegates
every command to the given handle's private dispatcher, so it still dispatches through the
library's private handler; only the controls it reports are changed. -/
private def withHooks (connection : Connection) (modify : Hooks → Hooks) : Connection :=
  Connection.mk fun {_s} cmd =>
    match cmd with
    | .hooks => modify (connection.run .hooks)
    | .reusable => connection.run .reusable
    | .close hooks => connection.run (.close hooks)
    | .start request connectionMode => connection.run (.start request connectionMode)
    | .closeNote => connection.run .closeNote
    | .takeover state prefetched => connection.run (.takeover state prefetched)
    | .readExchange deadlineAt => connection.run (.readExchange deadlineAt)
    | .readExchangeCount deadlineAt count => connection.run (.readExchangeCount deadlineAt count)
    | .writeExchange state deadlineAt bytes =>
        connection.run (.writeExchange state deadlineAt bytes)
    | .writeDeferred state deadlineAt source => connection.run (.writeDeferred state deadlineAt source)
    | .refuseReuse => connection.run .refuseReuse
    | .finishExchange connectionMode => connection.run (.finishExchange connectionMode)
    | .terminateExchange => connection.run .terminateExchange
    | .releaseClaim => connection.run .releaseClaim
    | .pumpSend deadlineAt sending allowSend => connection.run (.pumpSend deadlineAt sending allowSend)
    | .settleSend sending => connection.run (.settleSend sending)

end Connection

namespace InternalTesting

/-- Attach deterministic close hooks to a connection. `beforeRelease` runs when a public close
reserves the carrier's teardown, immediately before the real release; `onWait` runs when a public
close finds the teardown already reserved, immediately before it awaits that teardown. The
connection's other operations, including `Connection.start` and every exchange read, still act on
its real carrier, so this is a seam for observing or holding a close already in progress rather
than a substitute for a carrier. -/
def connectionWithCloseHooks (connection : Connection)
    (hooks : ConnectionCloseHooks) : Connection :=
  Connection.withHooks connection fun attached => { attached with closeHooks := some hooks }

end InternalTesting

/-- The port the URL names, defaulting to 80 for `http` and 443 for `https`, or why it cannot be
used. -/
private def portFor (scheme : String) (url : Url) : Except Error UInt16 :=
  if url.host.isEmpty then
    .error (.invalidUrl "the URL has no host")
  else
    let port := url.port.getD (if scheme == "https" then 443 else 80)
    if port == 0 || port > 65535 then
      .error (.invalidUrl s!"port {port} is outside 1..65535")
    else
      .ok (UInt16.ofNat port)

/-- Resolve the host and service to socket addresses. Every resolved address is offered to the
connect loop, so a host with several addresses is not given up on after the first refusal. The
caller bounds its wait with `awaitSetup`; the lookup itself runs to completion even when the bound
wins. -/
private def resolve (host service : String) (port : UInt16) :
    IO (Except Error (Array SocketAddress)) := do
  try
    let addresses ← Async.block (DNS.getAddrInfo host service)
    if addresses.isEmpty then
      pure (.error (.resolveFailed s!"{host}:{service} resolved to no address"))
    else
      pure (.ok (addresses.map fun address =>
        match address with
        | .v4 addr => .v4 { addr, port }
        | .v6 addr => .v6 { addr, port }))
  catch e =>
    pure (.error (.resolveFailed s!"{host}:{service}: {e}"))

/-- Connect one resolved address with a fresh client socket. A refusal or transport error is the
typed connect failure; the caller bounds its wait, so a connect that outlasts the bound is reported
as the deadline failure instead and this call keeps running to completion. -/
private def connectAddress (address : SocketAddress) : IO (Except Error TCP.Socket.Client) := do
  try
    let socket ← TCP.Socket.Client.mk
    Async.block (TCP.Socket.Client.connect socket address)
    pure (.ok socket)
  catch e =>
    pure (.error (.connectFailed s!"{address}: {e}"))

/-- The production body of the carrier-setup wait bound: a fresh sleep selector that resolves at
the absolute monotonic instant, or a little later. A zero or elapsed remaining time yields a
selector that is already resolved. -/
private def setupTimeoutSelector (instant : Nat) : IO (Selector Unit) := do
  let remaining := instant - (← IO.monoMsNow)
  Async.block (Selector.sleep (Std.Time.Millisecond.Offset.ofNat remaining))

/-- The absolute monotonic instant a duration starting at `now` names, `none` without a duration. -/
private def instantFromNow (now : Nat) (duration : Option Std.Time.Millisecond.Offset) :
    Option Nat :=
  match duration with
  | none => none
  | some duration => some (now + duration.toInt.toNat)

/-- The earlier of two optional absolute instants, where `none` means that control is unbounded.
A caller that supplies both a relative and an absolute bound is held to the earlier of the two. -/
private def earliestDeadline (left right : Option Nat) : Option Nat :=
  match left, right with
  | none, other => other
  | other, none => other
  | some left, some right => some (min left right)

/-- The absolute instant carrier setup must finish by: the earlier of the connect timeout's budget
and the exchange deadline. With neither, `none`. -/
private def setupBound (now : Nat) (connectTimeout : Option Std.Time.Millisecond.Offset)
    (deadlineAt : Option Nat) : Option Nat :=
  match connectTimeout with
  | none => deadlineAt
  | some timeout =>
      let budget := now + timeout.toInt.toNat
      match deadlineAt with
      | none => some budget
      | some deadline => some (min budget deadline)

/-- The operations and clock the production route uses to establish a carrier. -/
private def productionSetupHooks : InternalTesting.SetupHooks where
  now := IO.monoMsNow
  resolve := resolve
  connect := connectAddress
  waitUntil := setupTimeoutSelector

/-- Whether the caller's carrier-setup bound has passed. -/
private def setupExpired (hooks : InternalTesting.SetupHooks) (setupAt : Option Nat) :
    IO Bool := do
  match setupAt with
  | none => pure false
  | some instant => pure (instant ≤ (← hooks.now))

/-- A selector that resolves with `task`'s result once it finishes. Its `unregisterFn` does
nothing: this selector owns only the observation, so a selection that ends some other way leaves
the task running. -/
private def taskSelector {α : Type} (task : Task α) : Selector α where
  tryFn := do
    if ← IO.hasFinished task then
      return some task.get
    else
      return none
  registerFn waiter := do
    discard <| BaseIO.mapTask (fun result =>
      let lose := pure ()
      let win promise := promise.resolve (.ok result)
      waiter.race lose win) task
  unregisterFn := pure ()

/-- Run one carrier-setup operation under the caller's wait bound, if there is one. The bound is an
absolute monotonic instant: when it passes before the operation finishes, the caller gets the typed
deadline failure. The operation runs in its own task and is not cancelled when the wait wins, so a
native lookup or connect continues and keeps its resources. Selecting that task's completion
against the bound's selector cancels the bound's timer when the operation wins, so a completing
operation does not leave it running. A result observed at or after the bound is not adopted either,
so a late refusal cannot be reported as a connect failure. -/
private def awaitSetup {α : Type} (hooks : InternalTesting.SetupHooks) (setupAt : Option Nat)
    (operation : IO (Except Error α)) : IO (Except Error α) := do
  match setupAt with
  | none => operation
  | some instant => do
      if ← setupExpired hooks setupAt then
        return .error .deadlineExpired
      let task ← IO.asTask operation
      let attempt : Selectable (Except IO.Error (Except Error α)) :=
        { selector := taskSelector task, cont := fun result => pure result }
      let timeoutSelector ← hooks.waitUntil instant
      let timeout : Selectable (Except IO.Error (Except Error α)) :=
        { selector := timeoutSelector
          cont := fun () => pure (.ok (.error .deadlineExpired)) }
      match ← Async.block (Selectable.one #[attempt, timeout]) with
      | .error error => throw error
      | .ok result =>
          if ← setupExpired hooks setupAt then
            pure (.error .deadlineExpired)
          else
            pure result

/-- Connect the first address that accepts. A fresh client socket is made per attempt, so a
refused address does not leave the next attempt with the previous one's state. Every attempt is
raced against the one shared setup bound, so an attempt that does not finish by the bound reports
the typed deadline failure instead of a connect failure, and a refusal observed before the bound
keeps its own typed connect failure. That bound limits only the caller's wait: an attempt still in
flight when it passes is left to complete in the background and keeps its socket until its callback
runs, after which the handle is only eligible for finalization; the caller receives the deadline
failure at once. Cancellation is not a wait bound and cannot preempt a connect: it is observed at
the boundary each attempt leaves — before another attempt is started and once more after the last
attempt fails — so a cancellation that arrives while a connect is in flight is reported only after
that connect finishes. When the bound wins and cancellation has also been signalled, the
cancellation is reported instead. -/
private def connectAddresses (hooks : InternalTesting.SetupHooks) (config : Config)
    (deadlineAt setupAt : Option Nat) (state : IO.Ref Http.Engine.State)
    (addresses : Array SocketAddress) : IO (Except Error TCP.Socket.Client) := do
  let mut connected : Option TCP.Socket.Client := none
  let mut lastFailure : Option Error := none
  let mut attempted := false
  for address in addresses do
    match connected with
    | some _ => pure ()
    | none => do
        if attempted then
          match ← setupBoundaryStop hooks state deadlineAt config.cancel with
          | some error => return .error error
          | none => pure ()
        attempted := true
        match ← awaitSetup hooks setupAt (hooks.connect address) with
        | .error Error.deadlineExpired => do
            -- The wait bound fired at a phase boundary; a cancellation signalled while the
            -- connect was in flight keeps its boundary priority.
            match ← setupBoundaryStop hooks state deadlineAt config.cancel with
            | some error => return .error error
            | none => return .error .deadlineExpired
        | .error error => lastFailure := some error
        | .ok socket => connected := some socket
  match connected with
  | some socket => pure (.ok socket)
  | none => do
      -- The last connect cannot be preempted; observe a signal it may have outlasted before
      -- reporting the transport failure.
      match ← setupBoundaryStop hooks state deadlineAt config.cancel with
      | some error => pure (.error error)
      | none => do
          if ← setupExpired hooks setupAt then
            pure (.error .deadlineExpired)
          else
            pure (.error (lastFailure.getD
              (.connectFailed "no resolved address could be connected to")))

/-- Write plaintext request bytes over the socket directly. An empty write set performs no socket
call. -/
private def sendBytes (socket : TCP.Socket.Client) (bytes : Array ByteArray) :
    IO (Except Error Unit) := do
  if bytes.isEmpty then
    pure (.ok ())
  else
    try
      Async.block (TCP.Socket.Client.sendAll socket bytes)
      pure (.ok ())
    catch e =>
      pure (.error (.sendFailed s!"writing request bytes: {e}"))

/-- Write request bytes through the exchange's transport: the socket for `http`, the TLS session
for `https`. The signals are observed before the write starts; a write already in flight cannot be
preempted. -/
private def writeTransport (config : Config) (deadlineAt : Option Nat)
    (socket : TCP.Socket.Client) (tls : Option Tls.Session)
    (state : IO.Ref Http.Engine.State) (inputEnded : IO.Ref Bool)
    (bytes : Array ByteArray) : IO (Except Error Unit) := do
  match ← boundaryStop state deadlineAt config.cancel with
  | some error => pure (.error error)
  | none =>
      match tls with
      | none => sendBytes socket bytes
      | some session => do
          for chunk in bytes do
            if !chunk.isEmpty then
              match ← writeTls socket session config deadlineAt state inputEnded chunk 0 4096 with
              | .error error => return .error error
              | .ok () => pure ()
          pure (.ok ())

/-- One CRLF, written after a chunk's data. -/
private def crlf : ByteArray := String.toUTF8 "\r\n"

/-- Open a request body source, keeping an IO failure as the typed write failure it is. -/
private def openBodySource (source : Http.BodySource) : IO (Except Error Http.BodyReader) := do
  try
    pure (.ok (← source.openReader))
  catch e =>
    pure (.error (.sendFailed s!"opening the request body source: {e}"))

/-- Pull one observation from a request body cursor, keeping an IO failure typed. -/
private def nextBodyRead (reader : Http.BodyReader) : IO (Except Error Http.BodyRead) := do
  try
    pure (.ok (← reader.next))
  catch e =>
    pure (.error (.sendFailed s!"reading the request body source: {e}"))

/-- Write a known-length source raw, one pulled piece at a time. The running total is checked
before each piece, so the peer never sees more bytes than `Content-Length` promised, and the
source's end is checked against the declared count, so a short source fails instead of leaving the
peer waiting for bytes that will not arrive. -/
private partial def writeFixedBodySource (config : Config) (deadlineAt : Option Nat)
    (socket : TCP.Socket.Client) (tls : Option Tls.Session)
    (state : IO.Ref Http.Engine.State) (inputEnded : IO.Ref Bool)
    (reader : Http.BodyReader) (declared written : Nat) : IO (Except Error Unit) := do
  match ← nextBodyRead reader with
  | .error error => pure (.error error)
  | .ok .end =>
      if written == declared then
        pure (.ok ())
      else
        pure (.error (.sendFailed
          s!"the request body source ended after {written} of {declared} declared bytes"))
  | .ok (.error detail) =>
      pure (.error (.sendFailed s!"the request body source failed: {detail}"))
  | .ok (.piece bytes) =>
      if bytes.isEmpty then
        writeFixedBodySource config deadlineAt socket tls state inputEnded reader declared written
      else if written + bytes.size > declared then
        pure (.error (.sendFailed
          s!"the request body source supplied more than its declared {declared} bytes"))
      else
        match ← writeTransport config deadlineAt socket tls state inputEnded #[bytes] with
        | .error error => pure (.error error)
        | .ok () =>
            writeFixedBodySource config deadlineAt socket tls state inputEnded reader declared
              (written + bytes.size)

/-- Write an unknown-length source with chunked transfer coding. Every nonempty pulled piece is
its own wire chunk, and the empty final chunk follows the source's end. -/
private partial def writeChunkedBodySource (config : Config) (deadlineAt : Option Nat)
    (socket : TCP.Socket.Client) (tls : Option Tls.Session)
    (state : IO.Ref Http.Engine.State) (inputEnded : IO.Ref Bool)
    (reader : Http.BodyReader) : IO (Except Error Unit) := do
  match ← nextBodyRead reader with
  | .error error => pure (.error error)
  | .ok .end =>
      writeTransport config deadlineAt socket tls state inputEnded #[Http.Engine.chunkTerminator]
  | .ok (.error detail) =>
      pure (.error (.sendFailed s!"the request body source failed: {detail}"))
  | .ok (.piece bytes) =>
      if bytes.isEmpty then
        writeChunkedBodySource config deadlineAt socket tls state inputEnded reader
      else
        match ← writeTransport config deadlineAt socket tls state inputEnded
            #[Http.Engine.chunkSizeLine bytes.size, bytes, crlf] with
        | .error error => pure (.error error)
        | .ok () => writeChunkedBodySource config deadlineAt socket tls state inputEnded reader

/-- Open the source and write it under the framing its declared length selects. -/
private def writeBodySource (config : Config) (deadlineAt : Option Nat)
    (socket : TCP.Socket.Client) (tls : Option Tls.Session)
    (state : IO.Ref Http.Engine.State) (inputEnded : IO.Ref Bool)
    (source : Http.BodySource) : IO (Except Error Unit) := do
  match ← openBodySource source with
  | .error error => pure (.error error)
  | .ok reader =>
      match source.length with
      | some declared =>
          writeFixedBodySource config deadlineAt socket tls state inputEnded reader declared 0
      | none =>
          writeChunkedBodySource config deadlineAt socket tls state inputEnded reader

/-! ## Sending a deferred request body beside the response

The transport pump drives one deferred source alongside the response. Its source open, its source
pull, its plain request bytes, its TLS ciphertext and its response read each become at most one
outstanding operation, so an opener, a pull or a native write that blocks never stops the response
from being read. It is the only caller of the carrier's TLS session while it runs: the source open
and the source pull run in their own tasks and never touch the session or the socket, and a native
socket write runs in its own task and never touches the session either.
-/

/-- Start one native request write on its own task. The promise resolves when the native write has
actually returned, whether it succeeded or failed, so the carrier is never torn down under it. -/
private def startRequestWrite (socket : TCP.Socket.Client) (segments : Array ByteArray) :
    IO (Except Error WireJob) := do
  try
    let promise ← IO.Promise.new
    let _ ← IO.asTask do
      try
        Async.block (TCP.Socket.Client.sendAll socket segments)
        promise.resolve (.ok ())
      catch e =>
        promise.resolve (.error (.sendFailed s!"writing request bytes: {e}"))
    pure (.ok { promise })
  catch e =>
    pure (.error (.sendFailed s!"starting a request write: {e}"))

/-- Start one native ciphertext write on its own task. -/
private def startCiphertextWrite (socket : TCP.Socket.Client) (bytes : Array ByteArray) :
    IO (Except Error WireJob) := do
  try
    let promise ← IO.Promise.new
    let _ ← IO.asTask do
      try
        Async.block (TCP.Socket.Client.sendAll socket bytes)
        promise.resolve (.ok ())
      catch e =>
        promise.resolve (.error (.sendFailed s!"writing TLS ciphertext: {e}"))
    pure (.ok { promise })
  catch e =>
    pure (.error (.sendFailed s!"starting a TLS ciphertext write: {e}"))

/-- The pull promise's element type needs an inhabitant for `IO.Promise.new`; a body observation
is one, so the promise can be created before the pull's task resolves it. -/
private instance : Nonempty (Except Error Http.BodyRead) :=
  ⟨.ok .end⟩

/-- The opener promise's element type needs an inhabitant for `IO.Promise.new`; a reader over an
empty source is one, so the promise can be created before the open task resolves it. -/
private instance : Nonempty (Except Error Http.BodyReader) :=
  ⟨.ok { next := pure .end }⟩

/-- Start one request body pull on its own task. The task only advances the reader; it carries no
socket and never calls the TLS session. -/
private def startSourcePull (reader : Http.BodyReader) :
    IO (Except Error (IO.Promise (Except Error Http.BodyRead))) := do
  try
    let promise ← (IO.Promise.new : IO (IO.Promise (Except Error Http.BodyRead)))
    let _ ← IO.asTask do
      promise.resolve (← nextBodyRead reader)
    pure (.ok promise)
  catch e =>
    pure (.error (.sendFailed s!"starting a request body pull: {e}"))

/-- Start one request body source open on its own task. The task only calls the source's opener; it
carries no socket and never calls the TLS session. Only a failure to start the task is reported
here: the opener's own result resolves the promise, so a blocked opener never stops the response
from being read. -/
private def startSourceOpen (source : Http.BodySource) :
    IO (Except Error (IO.Promise (Except Error Http.BodyReader))) := do
  try
    let promise ← (IO.Promise.new : IO (IO.Promise (Except Error Http.BodyReader)))
    let _ ← IO.asTask do
      promise.resolve (← openBodySource source)
    pure (.ok promise)
  catch e =>
    pure (.error (.sendFailed s!"starting the request body source: {e}"))

/-- Take every ciphertext array the TLS session has queued. An empty result means the session has
nothing waiting to be sent. -/
private partial def takeSessionOutput (session : Tls.Session) (fuel : Nat)
    (acc : Array ByteArray) : IO (Except Error (Array ByteArray)) := do
  if fuel = 0 then
    pure (.error (.sendFailed "the TLS session kept queuing ciphertext without draining"))
  else
    let bytes ← Tls.Session.takeOutput session
    if bytes.isEmpty then
      pure (.ok acc)
    else
      takeSessionOutput session (fuel - 1) (acc.push bytes)

/-- A selector over a promise, for racing one outstanding operation against the socket and the
stop signals. The promise is always resolved by the task that owns it. -/
private def promiseSelector {α : Type} (promise : IO.Promise α) : Selector α where
  tryFn := do
    if ← promise.isResolved then
      match promise.result?.get with
      | some value => return some value
      | none => throw (.userError "an operation's promise was dropped")
    else
      return none
  registerFn := fun waiter => do
    IO.chainTask promise.result? fun result =>
      match result with
      | none => pure ()
      | some value =>
          waiter.race (lose := pure ()) (win := fun target => target.resolve (.ok value))
  unregisterFn := pure ()

/-- What one wait on the transport woke for. -/
private inductive PumpWake where
  | received (bytes : Option ByteArray)
  | wire (result : Except Error Unit)
  | source (result : Except Error Http.BodyRead)
  | opening (result : Except Error Http.BodyReader)
  | deadline
  | cancel

/-- Wait for whichever of the socket read, the one outstanding native write, the one outstanding
source pull, the one outstanding source open, the deadline or the cancellation handle moves first.
The socket read is always registered, so a response that arrives while the body is still being
written or the source is still being opened is observed; a selector that loses is unregistered, so
no parked native read is left behind. -/
private def awaitPumpWake (impl : Connection.Impl) (deadlineAt : Option Nat)
    (wire : Option WireJob) (pull : Option (IO.Promise (Except Error Http.BodyRead)))
    (opening : Option (IO.Promise (Except Error Http.BodyReader))) :
    IO (Except Error PumpWake) := do
  try
    let mut selectables : Array (Selectable PumpWake) := #[]
    let received : Selectable PumpWake :=
      { selector := TCP.Socket.Client.recvSelector impl.raw.socket impl.raw.config.recvChunkSize
        cont := fun bytes => pure (.received bytes) }
    selectables := selectables.push received
    if let some job := wire then
      selectables := selectables.push
        { selector := promiseSelector job.promise, cont := fun result => pure (.wire result) }
    if let some promise := pull then
      selectables := selectables.push
        { selector := promiseSelector promise, cont := fun result => pure (.source result) }
    if let some promise := opening then
      selectables := selectables.push
        { selector := promiseSelector promise, cont := fun result => pure (.opening result) }
    if let some instant := deadlineAt then
      let remaining := instant - (← IO.monoMsNow)
      let sleeper ← Async.block (Selector.sleep (Std.Time.Millisecond.Offset.ofNat remaining))
      selectables := selectables.push
        { selector := sleeper, cont := fun () => pure .deadline }
    if let some token := impl.raw.config.cancel then
      let cancelSelector ← token.selector
      selectables := selectables.push
        { selector := cancelSelector, cont := fun () => pure .cancel }
    pure (.ok (← Async.block (Selectable.one selectables)))
  catch e =>
    pure (.error (.receiveFailed s!"waiting on the exchange transport: {e}"))

/-- Read one body observation into the send progress, checking the framing the reader's declared
length selects. The next pull is started only after the previous piece is fully written, so the
adapter holds one piece at a time and never pulls ahead of the wire. -/
private def applySourceRead (progress : SendProgress)
    (result : Except Error Http.BodyRead) : Except Error SendProgress :=
  match result with
  | .error error => .error error
  | .ok (.error detail) => .error (.sendFailed s!"the request body source failed: {detail}")
  | .ok .end =>
      match progress.declared with
      | some declared =>
          if progress.written == declared then
            .ok { progress with sourceEnded := true }
          else
            .error (.sendFailed
              s!"the request body source ended after {progress.written} of {declared} declared bytes")
      | none =>
          .ok { progress with sourceEnded := true, segments := #[Http.Engine.chunkTerminator] }
  | .ok (.piece bytes) =>
      if bytes.isEmpty then
        .ok progress
      else
        match progress.declared with
        | some declared =>
            if progress.written + bytes.size > declared then
              .error (.sendFailed
                s!"the request body source supplied more than its declared {declared} bytes")
            else
              .ok { progress with written := progress.written + bytes.size, segments := #[bytes] }
        | none =>
            .ok { progress with
              segments := #[Http.Engine.chunkSizeLine bytes.size, bytes, crlf] }

/-- One non-blocking look at the socket: data available now, end of input, or nothing to read
yet. It consumes what it reports, so the pump never leaves a read behind, and it is the only
socket read the pump issues outside its wait. -/
private inductive PollReceive where
  | idle
  | data (bytes : ByteArray)
  | endOfInput

/-- Poll the socket once without blocking. The pump calls this between write steps, so a final
response that arrives while the body is still being written is observed promptly instead of after
the next write blocks. -/
private def pollReceived (impl : Connection.Impl) : IO (Except Error PollReceive) := do
  try
    let selector := TCP.Socket.Client.recvSelector impl.raw.socket impl.raw.config.recvChunkSize
    match ← Async.block selector.tryFn with
    | none => pure (.ok .idle)
    | some (some bytes) => pure (.ok (.data bytes))
    | some none => pure (.ok .endOfInput)
  catch e =>
    pure (.error (.receiveFailed s!"reading the response: {e}"))

/-- Take one non-blocking plaintext read from the TLS session together with the ciphertext the
session queued, for the check that lets an already-arriving response win before a source-opener
failure is reported. `none` means the session holds no complete plaintext record to deliver yet. -/
private def readSessionPolled (impl : Connection.Impl) (session : Tls.Session)
    (progress : SendProgress) :
    IO (Except Error (Option (Http.Engine.Input × SendProgress))) := do
  match ← Tls.Session.read session impl.raw.config.recvChunkSize.toNat with
  | .error error => pure (.error (.tls error))
  | .ok outcome => do
      match ← takeSessionOutput session 65536 #[] with
      | .error error => pure (.error error)
      | .ok output => do
          let progress := { progress with ciphertext := progress.ciphertext ++ output }
          match outcome with
          | .data bytes =>
              if bytes.isEmpty then pure (.ok none)
              else pure (.ok (some (.received bytes, progress)))
          | .eof => pure (.ok (some (.endOfInput, progress)))
          | .wantWrite | .wantRead => pure (.ok none)

/-- Deliver response input a non-blocking poll already observed, so a source-opener failure waits
behind a response that was already arriving. A plain socket hands its bytes straight to the engine;
TLS feeds the session and takes one non-blocking read for the plaintext it may now hold. `none`
means nothing complete is waiting and the opener failure is due. -/
private def deliverPolledResponse (impl : Connection.Impl) (progress : SendProgress)
    (polled : PollReceive) : IO (Except Error (Option (Http.Engine.Input × SendProgress))) := do
  match polled with
  | .idle =>
      match impl.raw.tls with
      | none => pure (.ok none)
      | some session => readSessionPolled impl session progress
  | .endOfInput =>
      match impl.raw.tls with
      | none => pure (.ok (some (.endOfInput, progress)))
      | some session => do
          if ← impl.raw.inputEnded.get then
            pure (.ok (some (.endOfInput, progress)))
          else do
            impl.raw.inputEnded.set true
            Tls.Session.inputEof session
            readSessionPolled impl session progress
  | .data bytes =>
      if bytes.isEmpty then
        match impl.raw.tls with
        | none => pure (.ok none)
        | some session => readSessionPolled impl session progress
      else
        match impl.raw.tls with
        | none => pure (.ok (some (.received bytes, progress)))
        | some session => do
            match ← Tls.Session.feed session bytes with
            | .error error => pure (.error (.tls error))
            | .ok () => do
                match ← takeSessionOutput session 65536 #[] with
                | .error error => pure (.error error)
                | .ok output =>
                    readSessionPolled impl session
                      { progress with ciphertext := progress.ciphertext ++ output }

/-- The consecutive no-progress attempts the pump tolerates before reporting a stalled transport.
Progress resets it, so a body of any length is written; only a session that keeps reporting a want
without moving the transport reaches it. -/
private def pumpFuel : Nat := 1024

/-- Drive the deferred send one step. A step either makes progress and recurses, or returns the
engine input the response path must feed, or reports that no send work remains. `writeWait` says
the TLS session reported a want for received bytes before it accepts more plaintext, and
`readWait` says its read reported the same want; each call is withheld until the socket is fed. -/
private partial def pumpStep (impl : Connection.Impl) (deadlineAt : Option Nat)
    (sendingRef : IO.Ref (Option SendProgress)) (allowSend writeWait readWait : Bool)
    (fuel : Nat) : IO (Except Error PumpOutcome) := do
  if fuel = 0 then
    return .error (.receiveFailed "the exchange transport made no progress")
  match ← sendingRef.get with
  | none => pure (.ok .done)
  | some progress => do
      -- One completed native write is adopted before any new one is started.
      let wireState : Bool × Option Error ← do
        match progress.wire with
        | none => pure (false, none)
        | some job =>
            if ← job.promise.isResolved then do
              let result := (← IO.wait job.promise.result?).getD (.ok ())
              match result with
              | .ok () => pure (true, none)
              | .error error => pure (true, if progress.abandoned then none else some error)
            else
              pure (false, none)
      let settled := wireState.1
      let failure := wireState.2
      let progress := if settled then { progress with wire := none } else progress
      sendingRef.set (some progress)
      match failure with
      | some error => return .error error
      | none => pure ()
      match ← firedSignal deadlineAt impl.raw.config.cancel with
      | some signal => return .ok (.input signal.input)
      | none => pure ()
      -- Adopt a resolved source opener before any source pull is started. A late result after the
      -- final response won is discarded; an opener failure is reported only once no response
      -- bytes are already waiting.
      let openingOutcome? : Option (Except Error PumpOutcome) ← do
        match progress.opening with
        | none => pure none
        | some promise =>
            if ← promise.isResolved then do
              let resolved := (← IO.wait promise.result?).getD
                (.error (.sendFailed "the request body source opener result was dropped"))
              match resolved with
              | .ok reader => do
                  sendingRef.set (some { progress with reader := some reader, opening := none })
                  let next ← pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
                  pure (some next)
              | .error error =>
                  if progress.abandoned then do
                    sendingRef.set (some { progress with opening := none })
                    let next ← pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
                    pure (some next)
                  else do
                    match ← pollReceived impl with
                    | .error pollError => pure (some (.error pollError))
                    | .ok polled =>
                        match ← deliverPolledResponse impl progress polled with
                        | .error deliveryError => pure (some (.error deliveryError))
                        | .ok none => do
                            sendingRef.set (some { progress with opening := none })
                            pure (some (.error error))
                        | .ok (some (input, next)) => do
                            -- End of input is terminal for the response, so no later response can
                            -- win and the opener result is dropped with it.
                            let next :=
                              match input with
                              | .endOfInput => { next with opening := none }
                              | _ => next
                            sendingRef.set (some next)
                            pure (some (.ok (.input input)))
            else
              pure none
      match openingOutcome? with
      | some outcome => return outcome
      | none => pure ()
      match ← pollReceived impl with
      | .error error => return .error error
      | .ok .idle => pure ()
      | .ok .endOfInput =>
          match impl.raw.tls with
          | none => return .ok (.input .endOfInput)
          | some session => do
              if ← impl.raw.inputEnded.get then
                pure ()
              else do
                impl.raw.inputEnded.set true
                Tls.Session.inputEof session
                match ← takeSessionOutput session 65536 #[] with
                | .error error => return .error error
                | .ok output => do
                    sendingRef.modify fun current =>
                      current.map fun current =>
                        { current with ciphertext := current.ciphertext ++ output }
                    return ← pumpStep impl deadlineAt sendingRef allowSend false false pumpFuel
      | .ok (.data bytes) =>
          if bytes.isEmpty then
            pure ()
          else
            match impl.raw.tls with
            | none => return .ok (.input (.received bytes))
            | some session => do
                match ← Tls.Session.feed session bytes with
                | .error error => return .error (.tls error)
                | .ok () => do
                    match ← takeSessionOutput session 65536 #[] with
                    | .error error => return .error error
                    | .ok output => do
                        sendingRef.modify fun current =>
                          current.map fun current =>
                            { current with ciphertext := current.ciphertext ++ output }
                        return ← pumpStep impl deadlineAt sendingRef allowSend false false pumpFuel
      let active := allowSend && !progress.abandoned
      match impl.raw.tls with
      | none => do
          let awaitWake : IO (Except Error PumpOutcome) := do
            match ← awaitPumpWake impl deadlineAt progress.wire
                (if active then progress.pull else none)
                (if progress.abandoned then none else progress.opening) with
            | .error error => pure (.error error)
            | .ok wake => do
                match wake with
                | .received bytes => do
                    match bytes with
                    | some data => pure (.ok (.input (.received data)))
                    | none => pure (.ok (.input .endOfInput))
                | .wire result => do
                    sendingRef.set (some { progress with wire := none })
                    match result with
                    | .error error =>
                        if progress.abandoned then
                          pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
                        else pure (.error error)
                    | .ok () =>
                        pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
                | .source result => do
                    match applySourceRead { progress with pull := none } result with
                    | .error error => pure (.error error)
                    | .ok next => do
                        sendingRef.set (some next)
                        pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
                | .opening _ =>
                    pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
                | .deadline => pure (.ok (.input .deadline))
                | .cancel => pure (.ok (.input .cancel))
          if active && progress.wire.isNone && !progress.segments.isEmpty then do
            match ← startRequestWrite impl.raw.socket progress.segments with
            | .error error => pure (.error error)
            | .ok job => do
                sendingRef.set (some { progress with
                  segments := #[], segmentOffset := 0, wire := some job })
                pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
          else if active && progress.wire.isNone && progress.segments.isEmpty &&
              !progress.sourceEnded && progress.pull.isNone then
            match progress.reader with
            | some reader => do
                match ← startSourcePull reader with
                | .error error => pure (.error error)
                | .ok promise => do
                    sendingRef.set (some { progress with pull := some promise })
                    pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
            | none => awaitWake
          else if progress.abandoned && progress.wire.isNone then
            pure (.ok .done)
          else if active && progress.sourceEnded && progress.wire.isNone &&
              progress.segments.isEmpty && progress.pull.isNone then
            pure (.ok .done)
          else
            awaitWake
      | some session => do
          let readOrWait : IO (Except Error PumpOutcome) := do
            if !readWait then
              match ← Tls.Session.read session impl.raw.config.recvChunkSize.toNat with
              | .error error => pure (.error (.tls error))
              | .ok outcome => do
                  match ← takeSessionOutput session 65536 #[] with
                  | .error error => pure (.error error)
                  | .ok ciphertext => do
                      sendingRef.set (some { progress with ciphertext })
                      match outcome with
                      | .data bytes =>
                          if bytes.isEmpty then
                            pumpStep impl deadlineAt sendingRef allowSend false false (fuel - 1)
                          else
                            pure (.ok (.input (.received bytes)))
                      | .eof => pure (.ok (.input .endOfInput))
                      | .wantWrite =>
                          if ciphertext.isEmpty then
                            pumpStep impl deadlineAt sendingRef allowSend false false (fuel - 1)
                          else
                            pumpStep impl deadlineAt sendingRef allowSend false false pumpFuel
                      | .wantRead =>
                          pumpStep impl deadlineAt sendingRef allowSend writeWait true pumpFuel
            else
              match ← awaitPumpWake impl deadlineAt progress.wire
                  (if active then progress.pull else none)
                  (if progress.abandoned then none else progress.opening) with
              | .error error => pure (.error error)
              | .ok wake => do
                  match wake with
                  | .received bytes => do
                      match bytes with
                      | some ciphertext => do
                          match ← Tls.Session.feed session ciphertext with
                          | .error error => pure (.error (.tls error))
                          | .ok () => do
                              match ← takeSessionOutput session 65536 #[] with
                              | .error error => pure (.error error)
                              | .ok output => do
                                  sendingRef.modify fun current =>
                                    current.map fun current =>
                                      { current with ciphertext := current.ciphertext ++ output }
                                  pumpStep impl deadlineAt sendingRef allowSend false false pumpFuel
                      | none =>
                          if ← impl.raw.inputEnded.get then
                            pure (.error (.tls .truncated))
                          else do
                            impl.raw.inputEnded.set true
                            Tls.Session.inputEof session
                            pumpStep impl deadlineAt sendingRef allowSend false false pumpFuel
                  | .wire result => do
                      sendingRef.set (some { progress with wire := none })
                      match result with
                      | .error error =>
                          if progress.abandoned then
                            pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
                          else pure (.error error)
                      | .ok () =>
                          pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
                  | .source result => do
                      match applySourceRead { progress with pull := none } result with
                      | .error error => pure (.error error)
                      | .ok next => do
                          sendingRef.set (some next)
                          pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
                  | .opening _ =>
                      pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
                  | .deadline => pure (.ok (.input .deadline))
                  | .cancel => pure (.ok (.input .cancel))
          if progress.wire.isNone && !progress.ciphertext.isEmpty then do
            match ← startCiphertextWrite impl.raw.socket progress.ciphertext with
            | .error error => pure (.error error)
            | .ok job => do
                sendingRef.set (some { progress with ciphertext := #[], wire := some job })
                pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
          else if active && progress.wire.isNone && progress.ciphertext.isEmpty &&
              !progress.segments.isEmpty && !writeWait then do
            match progress.segments[0]? with
            | none => pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
            | some segment => do
                match ← Tls.Session.write session segment progress.segmentOffset with
                | .error error => pure (.error (.tls error))
                | .ok outcome => do
                    match ← takeSessionOutput session 65536 #[] with
                    | .error error => pure (.error error)
                    | .ok ciphertext => do
                        match outcome with
                        | .written count =>
                            if count == 0 then do
                              sendingRef.set (some { progress with ciphertext })
                              pumpStep impl deadlineAt sendingRef allowSend false false (fuel - 1)
                            else do
                              let offset := progress.segmentOffset + count
                              let next :=
                                if offset.toNat ≥ segment.size then
                                  { progress with
                                    segments := progress.segments.extract 1 progress.segments.size,
                                    segmentOffset := 0, ciphertext }
                                else
                                  { progress with segmentOffset := offset, ciphertext }
                              sendingRef.set (some next)
                              pumpStep impl deadlineAt sendingRef allowSend false false pumpFuel
                        | .wantWrite => do
                            sendingRef.set (some { progress with ciphertext })
                            if ciphertext.isEmpty then
                              pumpStep impl deadlineAt sendingRef allowSend false false (fuel - 1)
                            else
                              pumpStep impl deadlineAt sendingRef allowSend false false pumpFuel
                        | .wantRead => do
                            sendingRef.set (some { progress with ciphertext })
                            pumpStep impl deadlineAt sendingRef allowSend true false pumpFuel
          else if active && progress.wire.isNone && progress.ciphertext.isEmpty &&
              progress.segments.isEmpty && !progress.sourceEnded && progress.pull.isNone then
            match progress.reader with
            | some reader => do
                match ← startSourcePull reader with
                | .error error => pure (.error error)
                | .ok promise => do
                    sendingRef.set (some { progress with pull := some promise })
                    pumpStep impl deadlineAt sendingRef allowSend writeWait readWait pumpFuel
            | none => readOrWait
          else if progress.abandoned && progress.wire.isNone then
            pure (.ok .done)
          else
            readOrWait

/-- Wait for one in-flight native write and flush TLS ciphertext the session already queued, so a
carrier is never closed or handed over while a write can still use it and no accepted request
bytes are silently dropped. It waits only for a native write already issued: a source opener or
pull still running is not awaited, because it never touches the socket or the session. Returns
whether a request write failed, which refuses reuse. -/
private def settleSendImpl (impl : Connection.Impl)
    (sending : IO.Ref (Option SendProgress)) : IO Bool := do
  match ← sending.get with
  | none => pure false
  | some progress => do
      let failure ← do
        match progress.wire with
        | some job =>
            let result := (← IO.wait job.promise.result?).getD (.ok ())
            match result with
            | .error _ => pure true
            | .ok () => pure false
        | none => pure false
      sending.modify fun current => current.map fun current => { current with wire := none }
      if !progress.abandoned then
        for bytes in progress.ciphertext do
          let _ ← sendCiphertext impl.raw.socket bytes
      sending.modify fun current => current.map fun current => { current with ciphertext := #[] }
      pure failure

/-! ## Taking over an upgraded carrier -/

/-- Read one raw increment from a taken-over carrier through the exchange's own carrier read.
`config` is the carrier configuration the read uses, with the caller's cancellation handle in
place of the configured one; `deadlineAt` is the absolute monotonic instant the read must finish
by, `none` without a bound. -/
private partial def readTakeover (impl : Takeover.Impl) (config : Config)
    (deadlineAt : Option Nat) (fuel : Nat) :
    IO (Except Error (Option ByteArray)) := do
  if fuel = 0 then
    pure (.error (.receiveFailed "the carrier made no read progress"))
  else
    let observed ←
      match impl.connection.raw.tls with
      | none =>
          receiveRaw impl.connection.raw.socket config deadlineAt
      | some session =>
          readTlsPlaintext impl.connection.raw.socket session config deadlineAt
            impl.connection.raw.inputEnded 4096
    match observed with
    | .error error => pure (.error error)
    | .ok (.data bytes) =>
        if bytes.isEmpty then
          readTakeover impl config deadlineAt (fuel - 1)
        else
          pure (.ok (some bytes))
    | .ok .endOfInput => pure (.ok none)
    | .ok (.signal .cancel) => pure (.error .cancelled)
    | .ok (.signal .deadline) => pure (.error .deadlineExpired)

/-- Read raw bytes from a taken-over carrier. `none` is the peer's clean end of input. The read
uses the carrier's configured cancellation handle and has no bound of its own. -/
private def readTakeoverUnbounded (impl : Takeover.Impl) :
    IO (Except Error (Option ByteArray)) :=
  readTakeover impl impl.connection.raw.config none 4096

/-- Read raw bytes from a taken-over carrier under the caller's controls. `none` is the peer's
clean end of input; an expired bound is `Error.deadlineExpired` and a signalled handle is
`Error.cancelled`, both observed at the parked socket read rather than folding into an end of
input. A relative `deadline` is measured once for this call, and an absolute `deadlineAt` names the
same kind of instant the exchange's own deadline uses; when both are supplied the earlier applies,
and an already-expired bound is refused before any read starts. Every internal retry uses the one
absolute instant, so a short or empty read does not restart the bound. -/
private def readTakeoverWith (impl : Takeover.Impl) (controls : Takeover.ReadControls) :
    IO (Except Error (Option ByteArray)) := do
  let deadlineAt := earliestDeadline
    (instantFromNow (← IO.monoMsNow) controls.deadline) controls.deadlineAt
  if ← deadlineReached deadlineAt then
    return .error .deadlineExpired
  readTakeover impl { impl.connection.raw.config with cancel := controls.cancel } deadlineAt 4096

/-- Write raw bytes over a taken-over carrier, through the same plain-socket or TLS write the
exchange used. `deadlineAt` is the absolute monotonic instant an in-flight TLS write observes at
its phase boundaries, so it stops queuing new plaintext once the bound has passed; a plain socket
write has no such boundary. -/
private def writeTakeover (impl : Takeover.Impl) (deadlineAt : Option Nat)
    (bytes : ByteArray) : IO (Except Error Unit) :=
  match impl.connection.raw.tls with
  | none => sendBytes impl.connection.raw.socket #[bytes]
  | some session =>
      writeTls impl.connection.raw.socket session impl.connection.raw.config deadlineAt
        impl.state impl.connection.raw.inputEnded bytes 0 4096

/-- Reserve the carrier for one native write under its mutex. A write is admitted only while no
other write holds the carrier and no close has reserved it; the refusal is typed `sendFailed` and
happens before any hook or native I/O. -/
private def claimWrite (impl : Connection.Impl) : IO (Except Error Unit) :=
  impl.raw.state.atomically do
    let state ← get
    match state.activity with
    | .idle =>
        set { state with activity := .writing }
        return .ok ()
    | .writing =>
        return .error (.sendFailed "another carrier write is still running")
    | .closing | .closed =>
        return .error (.sendFailed "the carrier is closing, so no write may start")

/-- Release one write reservation. Called only when the write that holds it has actually
completed, so a caller whose bounded wait expired earlier does not free the carrier under the
still-running native write. -/
private def releaseWrite (impl : Connection.Impl) : IO Unit :=
  impl.raw.state.atomically do
    let state ← get
    match state.activity with
    | .writing => set { state with activity := .idle }
    | _ => pure ()

/-- Run one admitted write, releasing its reservation when the operation itself exits, whether it
returns, fails, or throws. The reservation is not released by the caller's wait, so a bounded
write that outlives its deadline keeps the carrier to itself until it actually returns. -/
private def reservedWrite (impl : Connection.Impl) (operation : IO (Except Error Unit)) :
    IO (Except Error Unit) := do
  try
    let result ← operation
    releaseWrite impl
    pure result
  catch error => do
    releaseWrite impl
    throw error

/-- Admit and run one native carrier write under an optional absolute wait bound. Admission is one
decision under the carrier's mutex, so a concurrent write or a write after a close reservation is
refused with `Error.sendFailed` before any hook or native I/O. With a bound, the write runs in its
own task against the bound's selector; the task owns the reservation and releases it only when it
exits, so the typed deadline result leaves the carrier reserved until the native write finishes. A
task that cannot be started releases the reservation in the caller, because no write is running to
own it; an exception after the task started leaves the reservation to that task rather than
releasing it under a write that is still using the carrier. -/
private def writeReserved (impl : Connection.Impl)
    (gate : Option InternalTesting.WriteGate) (deadlineAt : Option Nat)
    (operation : IO (Except Error Unit)) : IO (Except Error Unit) := do
  -- The gate runs while the reservation is held and before the write begins, so a test can hold
  -- the native operation without replacing it.
  let gated : IO (Except Error Unit) := do
    match gate with
    | some gate => gate.beforeWrite
    | none => pure ()
    operation
  match ← claimWrite impl with
  | .error error => pure (.error error)
  | .ok () =>
      match deadlineAt with
      | none => reservedWrite impl gated
      | some instant => do
          let task? ←
            try
              if instant ≤ (← IO.monoMsNow) then do
                releaseWrite impl
                pure (none : Option (Task (Except IO.Error (Except Error Unit))))
              else
                pure (some (← IO.asTask (reservedWrite impl gated)))
            catch error => do
              -- No task was created, so this caller still owns the reservation.
              releaseWrite impl
              throw error
          match task? with
          | none => pure (.error .deadlineExpired)
          | some task => do
              let attempt : Selectable (Except IO.Error (Except Error Unit)) :=
                { selector := taskSelector task, cont := fun result => pure result }
              let timeoutSelector ← setupTimeoutSelector instant
              let timeout : Selectable (Except IO.Error (Except Error Unit)) :=
                { selector := timeoutSelector
                  cont := fun () => pure (.ok (.error .deadlineExpired)) }
              match ← Async.block (Selectable.one #[attempt, timeout]) with
              | .error error => throw error
              | .ok result =>
                  if instant ≤ (← IO.monoMsNow) then
                    pure (.error .deadlineExpired)
                  else
                    pure result

/-- Write raw bytes over a taken-over carrier, through the same plain-socket or TLS write the
exchange used. The write takes the carrier's one write reservation and waits with no bound, so a
write while another write or a close reservation holds the carrier is refused with
`Error.sendFailed` instead of interleaving. This legacy path reads no write hooks. -/
private def writeTakeoverUnbounded (impl : Takeover.Impl) (hooks : Takeover.Hooks)
    (bytes : ByteArray) : IO (Except Error Unit) :=
  writeReserved impl.connection hooks.writeGate none (writeTakeover impl none bytes)

/-- Write raw bytes over a taken-over carrier under the caller's controls, through the same
plain-socket or TLS write the exchange used. `deadline` is a relative bound measured once from the
moment this call starts; `deadlineAt` is an absolute monotonic instant, and when both are supplied
the earlier applies. When the bound passes first the typed `Error.deadlineExpired` is reported. The
check is repeated inside the write task immediately before the native write starts, so a task the
scheduler only runs after the bound has passed starts no write. The native write cannot be
interrupted: a write that outlasts the bound continues in the background and retains the carrier's
socket and TLS session until it finishes, exactly as a carrier-setup connect that outlasts its
bound does, so a deadline result does not mean the carrier is released or safe to close; the
write's reservation stays held until it actually returns, and `Takeover.close` reports a deferred
close rather than freeing the carrier under it. A write while another write or a close reservation
holds the carrier is refused with `Error.sendFailed` before any hook or native I/O. A TLS write
also stops queuing new plaintext once the bound has passed. -/
private def writeTakeoverWith (impl : Takeover.Impl) (hooks : Takeover.Hooks)
    (bytes : ByteArray) (controls : Takeover.WriteControls) : IO (Except Error Unit) := do
  let deadlineAt := earliestDeadline
    (instantFromNow (← IO.monoMsNow) controls.deadline) controls.deadlineAt
  let operation : IO (Except Error Unit) := do
    if ← deadlineReached deadlineAt then
      return .error .deadlineExpired
    match hooks.writeHooks with
    | some hooks => hooks.write bytes
    | none => writeTakeover impl deadlineAt bytes
  writeReserved impl.connection hooks.writeGate deadlineAt operation

/-- Close the taken-over carrier once, releasing the exchange's claim and returning the carrier's
close note. The close reserves the carrier in the same atomic decision as write admission: while a
write still holds it, nothing is freed, closed, or released, and the call reports that refusal as
a typed `.sendFailed` close note. That refusal is retryable, because nothing was reserved: once
the write returns, a later close is admitted and tears the carrier down. Once a close is reserved
it is sticky: a teardown failure is retained in the carrier's close note, and every later close
reports that stored note instead of running the teardown again. A later close that another caller's
reserved teardown is still running waits for that teardown's terminal result and then reports the
stored note, so it never reports a note that is not final; a caller that bounds this wait sees its
own bound expire rather than an early success. Repeated calls after a completed close return the
stored note at once. -/
private def closeTakeover (impl : Takeover.Impl) (hooks : Takeover.Hooks) :
    IO (Option Error) := do
  match ← claimClose impl.connection with
  | .refused error => pure (some error)
  | .owned => do
      if let some hooks := hooks.closeHooks then
        hooks.beforeRelease
      releaseCarrier impl.connection
      releaseClaim impl.connection
      impl.connection.raw.closeNote.get
  | .already => do
      releaseClaim impl.connection
      awaitClose impl.connection
      impl.connection.raw.closeNote.get

/-- The private dispatcher every library-issued takeover dispatches over. It is the only route by
which a takeover's reads, writes and close reach the carrier, so a write and the close handshake
keep their admission and every result stays a caller-visible value. -/
private def dispatchTakeover (impl : Takeover.Impl) : Takeover :=
  Takeover.mk impl.prefetched fun {_s} cmd =>
    match cmd with
    | .prefetched => impl.prefetched
    | .hooks => ({} : Takeover.Hooks)
    | .read => readTakeoverUnbounded impl
    | .readWith controls => readTakeoverWith impl controls
    | .write hooks bytes => writeTakeoverUnbounded impl hooks bytes
    | .writeWith hooks bytes controls => writeTakeoverWith impl hooks bytes controls
    | .close hooks => closeTakeover impl hooks

/-- Read raw bytes from a taken-over carrier. `none` is the peer's clean end of input. The read
uses the carrier's configured cancellation handle and has no bound of its own. -/
def Takeover.read? (takeover : Takeover) : IO (Except Error (Option ByteArray)) :=
  takeover.run .read

/-- Read raw bytes from a taken-over carrier under the caller's controls. `none` is the peer's
clean end of input; an expired bound is `Error.deadlineExpired` and a signalled handle is
`Error.cancelled`, both observed at the parked socket read rather than folding into an end of
input. A relative `deadline` is measured once for this call, and an absolute `deadlineAt` names the
same kind of instant the exchange's own deadline uses; when both are supplied the earlier applies,
and an already-expired bound is refused before any read starts. Every internal retry uses the one
absolute instant, so a short or empty read does not restart the bound. -/
def Takeover.readWith? (takeover : Takeover) (controls : Takeover.ReadControls := {}) :
    IO (Except Error (Option ByteArray)) :=
  takeover.run (.readWith controls)

/-- Write raw bytes over a taken-over carrier, through the same plain-socket or TLS write the
exchange used. The write takes the carrier's one write reservation and waits with no bound, so a
write while another write or a close reservation holds the carrier is refused with
`Error.sendFailed` instead of interleaving. This legacy path reads no write hooks. -/
def Takeover.write (takeover : Takeover) (bytes : ByteArray) : IO (Except Error Unit) :=
  takeover.run (.write (takeover.run .hooks) bytes)

/-- Write raw bytes over a taken-over carrier under the caller's controls, through the same
plain-socket or TLS write the exchange used. `deadline` is a relative bound measured once from the
moment this call starts; `deadlineAt` is an absolute monotonic instant, and when both are supplied
the earlier applies. When the bound passes first the typed `Error.deadlineExpired` is reported. The
check is repeated inside the write task immediately before the native write starts, so a task the
scheduler only runs after the bound has passed starts no write. The native write cannot be
interrupted: a write that outlasts the bound continues in the background and retains the carrier's
socket and TLS session until it finishes, exactly as a carrier-setup connect that outlasts its
bound does, so a deadline result does not mean the carrier is released or safe to close; the
write's reservation stays held until it actually returns, and `Takeover.close` reports a deferred
close rather than freeing the carrier under it. A write while another write or a close reservation
holds the carrier is refused with `Error.sendFailed` before any hook or native I/O. A TLS write
also stops queuing new plaintext once the bound has passed. -/
def Takeover.writeWith? (takeover : Takeover) (bytes : ByteArray)
    (controls : Takeover.WriteControls := {}) : IO (Except Error Unit) :=
  takeover.run (.writeWith (takeover.run .hooks) bytes controls)

/-- Close the taken-over carrier once, releasing the exchange's claim and returning the carrier's
close note. The close reserves the carrier in the same atomic decision as write admission: while a
write still holds it, nothing is freed, closed, or released, and the call reports that refusal as
a typed `.sendFailed` close note. That refusal is retryable, because nothing was reserved: once
the write returns, a later close is admitted and tears the carrier down. Once a close is reserved
it is sticky: a teardown failure is retained in the carrier's close note, and every later close
reports that stored note instead of running the teardown again. A later close that another caller's
reserved teardown is still running waits for that teardown's terminal result and then reports the
stored note, so it never reports a note that is not final; a caller that bounds this wait sees its
own bound expire rather than an early success. Repeated calls after a completed close return the
stored note at once. -/
def Takeover.close (takeover : Takeover) : IO (Option Error) :=
  takeover.run (.close (takeover.run .hooks))

namespace Takeover

/-- Re-issue a takeover handle with modified attached controls. The returned handle delegates
every command to the given handle's private dispatcher, so it still dispatches through the
library's private handler; only the controls it reports are changed. -/
private def withHooks (takeover : Takeover) (modify : Hooks → Hooks) : Takeover :=
  Takeover.mk takeover.prefetched fun {_s} cmd =>
    match cmd with
    | .hooks => modify (takeover.run .hooks)
    | .prefetched => takeover.run .prefetched
    | .read => takeover.run .read
    | .readWith controls => takeover.run (.readWith controls)
    | .write hooks bytes => takeover.run (.write hooks bytes)
    | .writeWith hooks bytes controls => takeover.run (.writeWith hooks bytes controls)
    | .close hooks => takeover.run (.close hooks)

end Takeover

namespace InternalTesting

/-- Attach deterministic write hooks to a takeover so `Takeover.writeWith?` races the supplied
write instead of touching the carrier. The takeover's other operations, including `Takeover.write`
and `Takeover.close`, still act on its real carrier, so this is a seam for a bounded-write check
rather than a substitute for a carrier. -/
def takeoverWithWriteHooks (takeover : Takeover) (hooks : WriteHooks) : Takeover :=
  Takeover.withHooks takeover fun attached => { attached with writeHooks := some hooks }

/-- Attach a deterministic write gate to a takeover. Every write that reserves the carrier runs
`beforeWrite` after the reservation and before the real native write, so a test can hold a write
inside its reservation and release it on its own signal; the write itself still reaches the real
carrier. The takeover's other operations, including the reads and `Takeover.close`, are
unchanged. -/
def takeoverWithWriteGate (takeover : Takeover) (gate : WriteGate) : Takeover :=
  Takeover.withHooks takeover fun attached => { attached with writeGate := some gate }

/-- Attach a deterministic pre-release hook to a takeover so its first reserving `Takeover.close`
runs the hook after the reservation and immediately before the real teardown. The takeover's other
operations, including `Takeover.write` and the reads, still act on its real carrier, so this is a
seam for observing a close already in progress rather than a substitute for a carrier. -/
def takeoverWithCloseHooks (takeover : Takeover) (hooks : CloseHooks) : Takeover :=
  Takeover.withHooks takeover fun attached => { attached with closeHooks := some hooks }

end InternalTesting

/-- Wait for an in-flight request write to settle and flush ciphertext the session already queued,
then drop the send state. A write that failed refuses carrier reuse, because the request may not
have reached the peer whole; a write that is still running keeps the carrier to itself until it
returns. -/
private def settleSend (exchange : Exchange) : IO Unit := do
  let failed ← exchange.connection.run (.settleSend exchange.sending)
  if failed then
    exchange.connection.run .refuseReuse
  exchange.sending.set none

/-- Take over the carrier of an exchange whose response switched protocols. Call it after the
`Event.head` for the `101` and before any other `nextEvent`: the pending
`Http.Engine.Action.switchProtocols` transfers the still-open carrier with the exact prefetched
suffix. After this call, `nextEvent` reports `none` and the carrier cannot carry another HTTP
exchange. Only the first call returns a handle; later calls return `none`. -/
def Exchange.takeover? (exchange : Exchange) : IO (Option Takeover) := do
  match ← exchange.upgraded.get with
  | some prefetched => do
      settleSend exchange
      exchange.upgraded.set none
      exchange.finished.set true
      exchange.connection.run (.takeover exchange.state prefetched)
  | none => do
      let pending ← exchange.pending.get
      match (pending[0]? : Option Http.Engine.Action) with
      | some (.switchProtocols prefetched) => do
          settleSend exchange
          exchange.pending.set #[]
          exchange.finished.set true
          exchange.connection.run (.takeover exchange.state prefetched)
      | _ => pure none

/-- Adopt one engine transition: remember its state and queue its actions in order. -/
private def adopt (exchange : Exchange) (transition : Http.Engine.Transition) : IO Unit := do
  exchange.state.set transition.state
  exchange.pending.set transition.actions

/-- Feed one input to the engine and queue the actions it emits. -/
private def adoptInput (exchange : Exchange) (input : Http.Engine.Input) : IO Unit := do
  let state ← exchange.state.get
  adopt exchange (Http.Engine.step state input)

/-- Record that the carrier must not carry another exchange. -/
private def refuseReuse (exchange : Exchange) : IO Unit :=
  exchange.connection.run .refuseReuse

/-- Mark the deferred source abandoned once a final response head wins the race: no further pull or
request write is started, an opener still running is left to resolve into a discarded result, the
queued remainder is discarded, and the carrier is refused for reuse because the peer did not
receive the whole request. An already-issued native write is left to settle, and the one typed
refusal is reported after the response stream ends. -/
private def abandonSource (exchange : Exchange) : IO Unit := do
  exchange.sending.modify fun current =>
    match current with
    | some progress => some { progress with
        abandoned := true, segments := #[], segmentOffset := 0, ciphertext := #[], pull := none,
        opening := none }
    | none => none
  exchange.sourceAbandoned.set true
  refuseReuse exchange

/-- Apply the pure reuse policy to the response head the engine just delivered. The header and
version reasons are final once the head is known; the body is judged from its framing instead,
because completion normalizes the decoder before the body's own state could be read. -/
private def noteResponseHead (exchange : Exchange) (head : Http.Wire.ResponseHead) : IO Unit := do
  match Http.Policy.Reuse.decide head.version head.headers .noBody with
  | .reusable => pure ()
  | .notReusable _ => refuseReuse exchange

/-- Mark the carrier non-reusable when the decoder selected close-delimited framing. Completion
normalizes the decoder to its terminal phase, so the framing is read while it is still carried. -/
private def noteFraming (exchange : Exchange) : IO Unit := do
  let state ← exchange.state.get
  if state.decoder.phase == .untilClose then
    refuseReuse exchange

/-- End an exchange's claim on its carrier. A completed keep-alive exchange whose response left
the carrier reusable stays open for the next exchange; every other outcome closes it. -/
private def finishCarrier (exchange : Exchange) : IO Unit :=
  exchange.connection.run (.finishExchange exchange.connectionMode)

/-- End the exchange after a typed transport failure: queued actions are dropped and every later
pull reports that no further increment will arrive, so the failure is reported exactly once. An
in-flight native write is waited for before the carrier is closed, freed, and released here. -/
private def terminate (exchange : Exchange) : IO Unit := do
  settleSend exchange
  exchange.connection.run .terminateExchange
  exchange.pending.set #[]
  exchange.finished.set true

/-- Read the next increment from the exchange's carrier. -/
private def readExchange (exchange : Exchange) : IO (Except Error ReadResult) :=
  exchange.connection.run (.readExchange exchange.deadlineAt)

/-- The absolute monotonic instant a deadline starting now names, `none` without a deadline. -/
private def deadlineFromNow (deadline : Option Std.Time.Millisecond.Offset) : IO (Option Nat) := do
  match deadline with
  | none => pure none
  | some duration => pure (instantFromNow (← IO.monoMsNow) (some duration))

/-- The engine failure a started exchange carries in its first actions, if any. -/
private def startFailure? (start : Http.Engine.Transition) : Option Http.Engine.Failure :=
  start.actions.findSome? fun action =>
    match action with
    | .fail failure => some failure
    | _ => none

/-- The ALPN selections a carrier setup admits. A carrier that is reused for further exchanges
admits only `http/1.1`, because every route over it carries the HTTP/1.1 engine; the one-shot
exchange additionally admits `h2`, which it hands to the one-stream HTTP/2 exchange. -/
private inductive AlpnAcceptance where
  /-- Admit `http/1.1` or no selection; refuse every other selection. -/
  | http11Only
  /-- Admit `http/1.1`, `h2`, or no selection; refuse every other selection. -/
  | http11OrH2

/-- Whether a negotiated ALPN selection is carried under the given acceptance. -/
private def alpnCarried (acceptance : AlpnAcceptance) (protocol : String) : Bool :=
  match acceptance with
  | .http11Only => protocol == "http/1.1"
  | .http11OrH2 => protocol == "http/1.1" || protocol == "h2"

/-- Open a carrier for the request's authority: resolve, connect, and, for `https`, perform the
verified TLS handshake. An `https` request's configured `tlsServerName` is validated before any
resolution or socket work, and is the session's verification identity while the URL authority
still names the connection address and `Host`. Name resolution and every connect attempt share the
one setup bound.
The engine state is the sink for a deadline or cancellation signal observed before or during
resolution, connection, or the handshake. Nothing of a request or a response is written or read
here. Every failure before the TLS session starts is `.setup`, and every TLS session or handshake
failure is `.tlsHandshake`. An ALPN selection the given acceptance refuses is `.alpnMismatch`
and the session is freed. -/
private def openCarrier (hooks : InternalTesting.SetupHooks) (config : Config)
    (request : Request) (deadlineAt setupAt : Option Nat)
    (state : IO.Ref Http.Engine.State) (acceptance : AlpnAcceptance) :
    IO (Except Internal.ConnectFailure Connection.Impl) := do
  let scheme := request.url.scheme.toLower
  if scheme != "http" && scheme != "https" then
    return .error ⟨.setup, .unsupportedScheme request.url.scheme⟩
  match portFor scheme request.url with
  | .error error => return .error ⟨.setup, error⟩
  | .ok port => do
      match config.tlsServerName with
      | some name =>
          if scheme == "https" && !Http.Client.TlsConfig.validServerName name then
            return .error ⟨.setup, .tls .setup⟩
      | none => pure ()
      match ← setupBoundaryStop hooks state deadlineAt config.cancel with
      | some error => return .error ⟨.setup, error⟩
      | none => pure ()
      match ← awaitSetup hooks setupAt
          (hooks.resolve request.url.host (toString port.toNat) port) with
      | .error error => do
          -- The lookup cannot be preempted; a signal or the setup bound it outlasted is the
          -- decision, and is observed before the transport error chosen after it.
          match ← setupBoundaryStop hooks state deadlineAt config.cancel with
          | some stop => return .error ⟨.setup, stop⟩
          | none => return .error ⟨.setup, error⟩
      | .ok addresses => do
          match ← setupBoundaryStop hooks state deadlineAt config.cancel with
          | some error => return .error ⟨.setup, error⟩
          | none => pure ()
          match ← connectAddresses hooks config deadlineAt setupAt state addresses with
          | .error error => return .error ⟨.setup, error⟩
          | .ok socket => do
              -- A connect cannot be preempted by a selector; observe the signal at the boundary
              -- the connect leaves.
              match ← setupBoundaryStop hooks state deadlineAt config.cancel with
              | some error => return .error ⟨.setup, error⟩
              | none => pure ()
              let inputEnded ← IO.mkRef false
              let tls? : Except Error (Option Tls.Session) ←
                if scheme == "http" then
                  pure (.ok (none : Option Tls.Session))
                else do
                  match ← Tls.Session.new {
                      host := config.tlsVerificationHost request.url.host
                      caFile := config.tlsCaFile
                      clientCertFile := config.tlsClientCertFile
                      clientKeyFile := config.tlsClientKeyFile
                      postHandshakeAuth := config.tlsPostHandshakeAuth
                      alpn := config.tlsAlpn } with
                  | .error error => pure (.error (.tls error))
                  | .ok session => do
                      match ← pumpHandshake socket session config deadlineAt
                          state inputEnded 65536 with
                      | .error error => do
                          Tls.Session.free session
                          pure (.error error)
                      | .ok () => do
                          match ← Tls.Session.negotiatedAlpn session with
                          | some protocol =>
                              if alpnCarried acceptance protocol then
                                pure (.ok (some session))
                              else do
                                Tls.Session.free session
                                pure (.error (.alpnMismatch protocol))
                          | none => pure (.ok (some session))
              match tls? with
              | .error error => return .error ⟨.tlsHandshake, error⟩
              | .ok tls => do
                  let closeNote ← IO.mkRef (none : Option Error)
                  let closeDone ← (IO.Promise.new : IO (IO.Promise Unit))
                  let state ← Std.Mutex.new ({} : CarrierState)
                  pure (.ok { raw := {
                    socket, tls, config
                    origin := Origin.ofRequest scheme request port
                    inputEnded, closeNote, closeDone, state } })

/-- Build the private seed of an exchange over a request whose actions have already been written.
`deferredBody` is the request body source the exchange still has to write, `none` when the whole
request is already on the wire. -/
private def assembleSeed (deadlineAt : Option Nat)
    (state : IO.Ref Http.Engine.State) (deferredBody : Option Http.BodySource) :
    IO ExchangeSeed := do
  let pending ← IO.mkRef (#[] : Array Http.Engine.Action)
  let upgraded ← IO.mkRef (none : Option ByteArray)
  let finished ← IO.mkRef false
  let deferredBody ← IO.mkRef deferredBody
  let headSeen ← IO.mkRef false
  let sending ← IO.mkRef (none : Option SendProgress)
  let sourceAbandoned ← IO.mkRef false
  let refusalPending ← IO.mkRef false
  pure { deadlineAt, state, pending, upgraded, finished, deferredBody, headSeen,
         sending, sourceAbandoned, refusalPending }

/-- Write an already-started exchange's request actions over the carrier and return its private
seed. The caller holds the carrier's exchange reservation and has heard no signal yet.

A whole-body request keeps its established single write set. A source-backed request writes the
rendered head first, then pulls the request's own source and writes each piece as it arrives; an
unknown-length source is framed as one wire chunk per nonempty piece, and a known-length source is
written raw under its declared count. -/
private def startFrom (impl : Connection.Impl) (request : Request)
    (deadlineAt : Option Nat)
    (start : Http.Engine.Transition) (state : IO.Ref Http.Engine.State) :
    IO (Except Error ExchangeSeed) := do
  match ← boundaryStop state deadlineAt impl.raw.config.cancel with
  | some error => do
      releaseClaim impl
      return .error error
  | none => pure ()
  let writeRequest : IO (Except Error Unit) := do
    match request.bodySource with
    | none =>
        let requestBytes := start.actions.filterMap fun action =>
          match action with
          | .writeRequestHead bytes => some bytes
          | .writeRequestBody bytes =>
              if bytes.isEmpty then none else some bytes
          | _ => none
        writeTransport impl.raw.config deadlineAt impl.raw.socket impl.raw.tls state
          impl.raw.inputEnded requestBytes
    | some source =>
        let headBytes := start.actions.filterMap fun action =>
          match action with
          | .writeRequestHead bytes => some bytes
          | _ => none
        match ← writeTransport impl.raw.config deadlineAt impl.raw.socket impl.raw.tls state
            impl.raw.inputEnded headBytes with
        | .error error => pure (.error error)
        | .ok () =>
            writeBodySource impl.raw.config deadlineAt impl.raw.socket impl.raw.tls state
              impl.raw.inputEnded source
  match ← writeRequest with
  | .error error => do
      closeConnection impl
      releaseClaim impl
      return .error error
  | .ok () =>
      pure (.ok (← assembleSeed deadlineAt state none))

/-- Start one exchange over an open carrier: reject a request that names another origin, claim the
carrier's exchange reservation, render the request, and write it. The public route wraps the
private seed this returns into the `Exchange` handle. -/
private def startExchange (impl : Connection.Impl) (request : Request)
    (connectionMode : Http.Wire.ConnectionMode) :
    IO (Except ConnectionError ExchangeSeed) := do
  let scheme := request.url.scheme.toLower
  if scheme != "http" && scheme != "https" then
    return .error (.exchange (.unsupportedScheme request.url.scheme))
  match portFor scheme request.url with
  | .error error => return .error (.exchange error)
  | .ok port => do
      if !impl.raw.origin.isSameOrigin scheme request port then
        let requested := Origin.describe (Origin.ofRequest scheme request port)
        let carried := Origin.describe impl.raw.origin
        return .error (.exchange (.invalidUrl
          s!"the request names {requested}, but the connection carries {carried}"))
      match ← claimExchange impl with
      | .error error => return .error error
      | .ok () => pure ()
      let deadlineAt ← deadlineFromNow impl.raw.config.deadline
      let start := Http.Engine.start impl.raw.config.limits request
        (requestHeadMode request connectionMode)
      match startFailure? start with
      | some failure => do
          releaseClaim impl
          return .error (.exchange (errorOfFailure failure))
      | none => do
          let state ← IO.mkRef start.state
          match ← startFrom impl request deadlineAt start state with
          | .error error => pure (.error (.exchange error))
          | .ok seed => pure (.ok seed)

/-- Read the next increment from the exchange's carrier. -/
private def readExchangeImpl (impl : Connection.Impl) (deadlineAt : Option Nat) :
    IO (Except Error ReadResult) :=
  match impl.raw.tls with
  | none => receiveRaw impl.raw.socket impl.raw.config deadlineAt
  | some session =>
      readTlsPlaintext impl.raw.socket session impl.raw.config deadlineAt impl.raw.inputEnded 4096

namespace InternalTesting

/-- Gate one counted carrier read by the requested count: a zero count reports an empty result
without running `read`, and a positive count runs it with that count. Production's counted read
runs through this seam so a check can observe the zero-count branch without a socket. This is a
test seam, not a supported API. -/
def readExchangeCount (count : Nat)
    (read : Nat → IO (Except Error (Option ByteArray))) :
    IO (Except Error (Option ByteArray)) :=
  if count == 0 then
    pure (.ok (some ByteArray.empty))
  else
    read count

end InternalTesting

/-- Read at most `count` plaintext octets from the exchange's transport. `none` is the carrier's
clean end of input, and a deadline or cancellation signal is the adapter's typed failure rather
than an engine input, because the HTTP/2 exchange does not read through the HTTP/1.1 engine. The
count bounds the session read, so a caller's `read n` never receives more than `n` octets; a zero
count reads nothing and reports an empty result that is not end of input. -/
private def readExchangeCountImpl (impl : Connection.Impl) (deadlineAt : Option Nat)
    (count : Nat) : IO (Except Error (Option ByteArray)) :=
  InternalTesting.readExchangeCount count fun requested => do
    let config := { impl.raw.config with recvChunkSize := UInt64.ofNat (max 1 requested) }
    match impl.raw.tls with
    | none =>
        match ← receiveRaw impl.raw.socket config deadlineAt with
        | .error error => pure (.error error)
        | .ok (.data bytes) => pure (.ok (some bytes))
        | .ok .endOfInput => pure (.ok none)
        | .ok (.signal .cancel) => pure (.error .cancelled)
        | .ok (.signal .deadline) => pure (.error .deadlineExpired)
    | some session =>
        match ← readTlsPlaintext impl.raw.socket session config deadlineAt impl.raw.inputEnded 4096 with
        | .error error => pure (.error error)
        | .ok (.data bytes) => pure (.ok (some bytes))
        | .ok .endOfInput => pure (.ok none)
        | .ok (.signal .cancel) => pure (.error .cancelled)
        | .ok (.signal .deadline) => pure (.error .deadlineExpired)

/-- Whether this carrier negotiated `h2`. The one-shot route reads it only to choose the HTTP/2
exchange over the HTTP/1.1 engine; every other route refuses `h2` during setup. -/
private def negotiatedH2 (impl : Connection.Impl) : IO Bool := do
  match impl.raw.tls with
  | some session =>
      match ← Tls.Session.negotiatedAlpn session with
      | some protocol => pure (protocol == "h2")
      | none => pure false
  | none => pure false

/-- Write an early exchange's deferred request body: refuse a signal already set at the boundary,
then write the source under the same carrier and deadline the exchange uses. -/
private def writeDeferredImpl (impl : Connection.Impl) (state : IO.Ref Http.Engine.State)
    (deadlineAt : Option Nat) (source : Http.BodySource) : IO (Except Error Unit) := do
  match ← boundaryStop state deadlineAt impl.raw.config.cancel with
  | some error => pure (.error error)
  | none =>
      writeBodySource impl.raw.config deadlineAt impl.raw.socket impl.raw.tls state
        impl.raw.inputEnded source

/-- Record that the carrier must not carry another exchange. -/
private def refuseReuseImpl (impl : Connection.Impl) : IO Unit :=
  impl.raw.state.atomically do
    let state ← get
    set { state with reusable := false }

/-- Release the carrier after a completed exchange and end its claim: a keep-alive exchange whose
response left the carrier reusable keeps it open, every other outcome closes it. -/
private def finishExchangeImpl (impl : Connection.Impl)
    (connectionMode : Http.Wire.ConnectionMode) : IO Unit := do
  let carrier ← impl.raw.state.atomically do
    let state ← get
    return state
  if connectionMode == .keepAlive && carrier.reusable then
    pure ()
  else
    closeConnection impl
  releaseClaim impl

/-- End the carrier after a typed exchange failure: close it and release the exchange's claim. -/
private def terminateExchangeImpl (impl : Connection.Impl) : IO Unit := do
  closeConnection impl
  releaseClaim impl

/-- Hand over a switched carrier as a takeover capability over the same private carrier state. -/
private def takeoverImpl (impl : Connection.Impl) (state : IO.Ref Http.Engine.State)
    (prefetched : ByteArray) : IO (Option Takeover) :=
  pure (some (dispatchTakeover { connection := impl, state, prefetched }))

/-- The private dispatcher every library-issued connection dispatches over. All carrier work a
caller can reach goes through it, so `Connection.start`, the carrier reads and writes an exchange
performs, and `Connection.close` keep their admission and no result carries the raw carrier. -/
private def dispatchConnection (impl : Connection.Impl) : Connection :=
  Connection.mk fun {_s} cmd =>
    match cmd with
    | .hooks => ({} : Connection.Hooks)
    | .reusable => reusableImpl impl
    | .close hooks => closeImpl impl hooks
    | .start request connectionMode => startExchange impl request connectionMode
    | .closeNote => (impl.raw.closeNote.get : IO (Option Error))
    | .takeover state prefetched => takeoverImpl impl state prefetched
    | .readExchange deadlineAt => readExchangeImpl impl deadlineAt
    | .readExchangeCount deadlineAt count => readExchangeCountImpl impl deadlineAt count
    | .writeExchange state deadlineAt bytes =>
        writeTransport impl.raw.config deadlineAt impl.raw.socket impl.raw.tls state
          impl.raw.inputEnded #[bytes]
    | .writeDeferred state deadlineAt source => writeDeferredImpl impl state deadlineAt source
    | .refuseReuse => refuseReuseImpl impl
    | .finishExchange connectionMode => finishExchangeImpl impl connectionMode
    | .terminateExchange => terminateExchangeImpl impl
    | .releaseClaim => releaseClaim impl
    | .pumpSend deadlineAt sending allowSend =>
        try
          pumpStep impl deadlineAt sending allowSend false false pumpFuel
        catch e =>
          pure (.error (.receiveFailed s!"driving the exchange transport: {e}"))
    | .settleSend sending => settleSendImpl impl sending

/-- The library's connection handle over one private carrier implementation. -/
private def Connection.ofImpl (impl : Connection.Impl) : Connection :=
  dispatchConnection impl

/-- Open a carrier over the given setup hooks, reporting the phase that failed. This is the shared
route behind `connect`, `Internal.connectWithPhase` and the test seam, so all of them run the same
bound machinery. -/
private def connectSetup (hooks : InternalTesting.SetupHooks) (config : Config)
    (request : Request) : IO (Except Internal.ConnectFailure Connection.Impl) := do
  let now ← hooks.now
  let deadlineAt := instantFromNow now config.deadline
  let setupAt := setupBound now config.connectTimeout deadlineAt
  let scheme := request.url.scheme.toLower
  if scheme != "http" && scheme != "https" then
    return .error ⟨.setup, .unsupportedScheme request.url.scheme⟩
  match portFor scheme request.url with
  | .error error => return .error ⟨.setup, error⟩
  | .ok _ => do
      let start := Http.Engine.start config.limits request (requestHeadMode request .keepAlive)
      match startFailure? start with
      | some failure => return .error ⟨.setup, errorOfFailure failure⟩
      | none => do
          let state ← IO.mkRef start.state
          openCarrier hooks config request deadlineAt setupAt state .http11Only

/-- Open a carrier for `request`'s origin without starting an exchange. The request is rendered
first, so an unrenderable request fails before a socket is made; the `https` handshake verifies
the peer before any request byte is sent. Name resolution and every connect attempt are bounded by
the earlier of `Config.connectTimeout` and the exchange deadline. The carrier then carries
exchanges through `Connection.start` until its reuse disposition ends it. -/
def connect (config : Config) (request : Request) : IO (Except Error Connection) := do
  match ← connectSetup productionSetupHooks config request with
  | .ok impl => pure (.ok (Connection.ofImpl impl))
  | .error failure => pure (.error failure.cause)

namespace Internal

/-- Open a carrier for `request`'s origin and report the phase a setup failure came from. This is
how the WebSocket client labels a connect failure; `connect` projects the same result back to its
unchanged `Error`, so this typed shape is not part of the public carrier API. -/
def connectWithPhase (config : Config) (request : Request) :
    IO (Except ConnectFailure Connection) := do
  match ← connectSetup productionSetupHooks config request with
  | .ok impl => pure (.ok (Connection.ofImpl impl))
  | .error failure => pure (.error failure)

end Internal

/-- Start one exchange over an open carrier. The request must name the carrier's origin, because
the socket and the verified TLS session are for that origin alone. Each exchange carries its own
deadline, measured from this call. A keep-alive exchange whose response leaves the carrier
reusable leaves it open for the next exchange; a closing exchange ends the carrier at completion.
`Connection.reusable?` reports the carrier's eligibility between exchanges. -/
def Connection.start (connection : Connection) (request : Request)
    (connectionMode : Http.Wire.ConnectionMode := .keepAlive) :
    IO (Except ConnectionError Exchange) := do
  match ← connection.run (.start request connectionMode) with
  | .error error => pure (.error error)
  | .ok seed =>
      pure (.ok {
        connection, connectionMode, deadlineAt := seed.deadlineAt, state := seed.state,
        pending := seed.pending, upgraded := seed.upgraded, finished := seed.finished,
        deferredBody := seed.deferredBody, headSeen := seed.headSeen,
        sending := seed.sending, sourceAbandoned := seed.sourceAbandoned,
        refusalPending := seed.refusalPending, h2 := none })

/-- Start one exchange over the given setup hooks. This is the shared route behind `exchange` and
the test seam, so both run the same bound machinery. -/
private def exchangeSetup (hooks : InternalTesting.SetupHooks) (config : Config)
    (request : Request) : IO (Except Error Exchange) := do
  let now ← hooks.now
  let deadlineAt := instantFromNow now config.deadline
  let setupAt := setupBound now config.connectTimeout deadlineAt
  let scheme := request.url.scheme.toLower
  if scheme != "http" && scheme != "https" then
    return .error (.unsupportedScheme request.url.scheme)
  match portFor scheme request.url with
  | .error error => return .error error
  | .ok _ => do
      let start := Http.Engine.start config.limits request (requestHeadMode request .closing)
      match startFailure? start with
      | some failure => return .error (errorOfFailure failure)
      | none => do
          let state ← IO.mkRef start.state
          match ← openCarrier hooks config request deadlineAt setupAt state .http11OrH2 with
          | .error failure => return .error failure.cause
          | .ok impl => do
              reserveFresh impl
              if ← negotiatedH2 impl then
                pure (.ok {
                  connection := Connection.ofImpl impl, connectionMode := .closing,
                  deadlineAt, state, pending := ← IO.mkRef #[], upgraded := ← IO.mkRef none,
                  finished := ← IO.mkRef false, deferredBody := ← IO.mkRef none,
                  headSeen := ← IO.mkRef false, sending := ← IO.mkRef none,
                  sourceAbandoned := ← IO.mkRef false, refusalPending := ← IO.mkRef false,
                  h2 := some (← IO.mkRef (some request)) })
              else
                match ← startFrom impl request deadlineAt start state with
                | .error error => pure (.error error)
                | .ok seed =>
                    pure (.ok {
                      connection := Connection.ofImpl impl, connectionMode := .closing,
                      deadlineAt := seed.deadlineAt, state := seed.state, pending := seed.pending,
                      upgraded := seed.upgraded, finished := seed.finished,
                      deferredBody := seed.deferredBody, headSeen := seed.headSeen,
                      sending := seed.sending, sourceAbandoned := seed.sourceAbandoned,
                      refusalPending := seed.refusalPending, h2 := none })

/-- Start one exchange and return it positioned to deliver the response. On an `http/1.1` carrier
(or one that negotiated no ALPN protocol) the request actions from `Engine.start` are written
before this returns and nothing of the response is read yet. On a carrier whose ALPN selection is
`h2`, the handle instead carries the one-stream HTTP/2 exchange, which writes the connection
preface and request and reads the completed response on the caller's first pull; a refusal by
the exchange is reported as `Error.h2`, while a carrier failure keeps its own `Error` class. This
is the one-shot route: it opens a carrier for the request and closes the carrier when the exchange
ends.

Name resolution and every connect attempt are bounded by the earlier of `Config.connectTimeout`
and the exchange deadline; the exchange deadline continues to bound the handshake, writes, and
response reads. A request the renderer refuses fails before any socket is made. An `https`
exchange verifies the peer through the shared session before the request is written, so an
untrusted chain, a hostname mismatch or a protocol refusal is reported as `Error.tls` and no
request byte is sent. -/
def exchange (config : Config) (request : Request) : IO (Except Error Exchange) :=
  exchangeSetup productionSetupHooks config request

/-- Open an early exchange over the given setup hooks. This is the shared route behind
`openExchange` and the test seam, so both run the same bound machinery. -/
private def openExchangeSetup (hooks : InternalTesting.SetupHooks) (config : Config)
    (request : Request) : IO (Except Error Exchange) := do
  let now ← hooks.now
  let deadlineAt := instantFromNow now config.deadline
  let setupAt := setupBound now config.connectTimeout deadlineAt
  let scheme := request.url.scheme.toLower
  if scheme != "http" && scheme != "https" then
    return .error (.unsupportedScheme request.url.scheme)
  match portFor scheme request.url with
  | .error error => return .error error
  | .ok _ => do
      let start := Http.Engine.start config.limits request (requestHeadMode request .closing)
      match startFailure? start with
      | some failure => return .error (errorOfFailure failure)
      | none => do
          let state ← IO.mkRef start.state
          match ← openCarrier hooks config request deadlineAt setupAt state .http11Only with
          | .error failure => return .error failure.cause
          | .ok impl => do
              reserveFresh impl
              match ← boundaryStop state deadlineAt config.cancel with
              | some error => do
                  -- No other caller can hold this fresh carrier's claim, so close the socket
                  -- before releasing the reservation instead of leaking it.
                  closeConnection impl
                  releaseClaim impl
                  return .error error
              | none => pure ()
              -- Write the head and, for a request without a source, its whole body. A
              -- source-backed request leaves the source action unwritten.
              let requestBytes := start.actions.filterMap fun action =>
                match action with
                | .writeRequestHead bytes => some bytes
                | .writeRequestBody bytes => if bytes.isEmpty then none else some bytes
                | _ => none
              match ← writeTransport impl.raw.config deadlineAt impl.raw.socket
                  impl.raw.tls state impl.raw.inputEnded requestBytes with
              | .error error => do
                  closeConnection impl
                  releaseClaim impl
                  return .error error
              | .ok () => do
                  let seed ← assembleSeed deadlineAt state request.bodySource
                  pure (.ok {
                    connection := Connection.ofImpl impl, connectionMode := .closing,
                    deadlineAt := seed.deadlineAt, state := seed.state, pending := seed.pending,
                    upgraded := seed.upgraded, finished := seed.finished,
                    deferredBody := seed.deferredBody, headSeen := seed.headSeen,
                    sending := seed.sending, sourceAbandoned := seed.sourceAbandoned,
                    refusalPending := seed.refusalPending, h2 := none })

/-- Open one exchange and return its pull handle before the first request body source pull. The
rendered request head is written before this returns; a source-backed request leaves its body
unwritten. The caller's first `nextEvent` reads the response, so the final head is delivered while
the source is still unpulled, and the next pull writes the request body, reporting any write
failure as the typed error. This route is for a peer that can answer before the request body is
complete; a peer that waits for the whole body before responding blocks the head pull until the
exchange deadline or cancellation fires.

The request is rendered in the closing mode, so the carrier is closed when the exchange ends. A
caller can end the handle early with `Exchange.close`; that discards the unwritten source without
pulling it. This route accepts only `http/1.1` or no ALPN selection and refuses a negotiated `h2`;
on `http/1.1`, `exchange` still writes the whole request before it returns. -/
def openExchange (config : Config) (request : Request) :
    IO (Except Error Exchange) :=
  openExchangeSetup productionSetupHooks config request

private inductive ActionStep where
  /-- No queued action is pending. -/
  | none
  /-- One action was consumed without delivering an event. -/
  | consumed
  /-- One action was consumed and its event or failure is this pull's result. -/
  | emit (result : Except Error (Option Event))

/-- Consume one queued engine action. This is the one place an action becomes an `Event`; both
pull routes share it, so their response stream and its terminal handling cannot diverge. -/
private def takeAction (exchange : Exchange) : IO ActionStep := do
  let pending ← exchange.pending.get
  match pending[0]? with
  | none => pure .none
  | some action => do
      exchange.pending.set (pending.extract 1 pending.size)
      match action with
      | .responseHead head => do
          noteResponseHead exchange head
          exchange.headSeen.set true
          match ← exchange.sending.get with
          | some progress =>
              if !progress.abandoned && !progress.sourceEnded then
                abandonSource exchange
          | none => pure ()
          pure (.emit (.ok (some (.head head))))
      | .bodyChunk bytes =>
          if bytes.isEmpty then
            pure .consumed
          else
            pure (.emit (.ok (some (.body bytes))))
      | .trailers fields =>
          pure (.emit (.ok (some (.trailers fields))))
      | .complete => do
          if ← exchange.sourceAbandoned.get then
            exchange.refusalPending.set true
          settleSend exchange
          finishCarrier exchange
          exchange.finished.set true
          pure (.emit (.ok (some .complete)))
      | .switchProtocols prefetched => do
          settleSend exchange
          exchange.upgraded.set (some prefetched)
          exchange.finished.set true
          pure (.emit (.ok none))
      | .fail failure => do
          settleSend exchange
          exchange.connection.run .terminateExchange
          exchange.finished.set true
          pure (.emit (.error (errorOfFailure failure)))
      | .writeRequestHead _ | .writeRequestBody _ | .writeRequestBodySource _ =>
          throw (IO.userError "Http.Engine.step emitted a request-write action after start")

/-- The response events of a completed one-stream HTTP/2 exchange, in the order the adapter
delivers them. The head records the `HTTP/2` version token, and the body is one chunk because the
H2 exchange accumulates it to the stream's end. -/
private def h2ResponseActions (result : Http.H2.Result) : Array Http.Engine.Action :=
  let head : Http.Wire.ResponseHead :=
    { version := { major := 2 }, status := result.status, headers := result.headers }
  let body : Array Http.Engine.Action :=
    if result.body.isEmpty then #[] else #[.bodyChunk result.body]
  #[.responseHead head] ++ body ++ #[.trailers result.trailers, .complete]

/-- Drive the one-stream HTTP/2 exchange over the carrier the one-shot route opened. Carrier
writes and bounded reads go through the connection dispatcher, so the exchange keeps the
carrier's signal handling and close admission. A transport failure keeps the adapter's own typed
error; every other refusal keeps `Http.H2.ExchangeError` unchanged. -/
private def runH2Exchange (exchange : Exchange) (request : Request) :
    IO (Except Error (Array Http.Engine.Action)) := do
  let adapterError ← IO.mkRef (none : Option Error)
  let carrier : Http.H2.Carrier := {
    write := fun bytes => do
      match ← exchange.connection.run
          (.writeExchange exchange.state exchange.deadlineAt bytes) with
      | .ok () => pure (.ok ())
      | .error error => do
          adapterError.set (some error)
          pure (.error (.writeFailed error.toString))
    read := fun count => do
      match ← exchange.connection.run
          (.readExchangeCount exchange.deadlineAt count) with
      | .ok none => pure (.ok (.empty : ByteArray))
      | .ok (some bytes) => pure (.ok bytes)
      | .error error => do
          adapterError.set (some error)
          pure (.error (.readFailed error.toString)) }
  match ← Http.H2.exchange carrier request with
  | .ok result => pure (.ok (h2ResponseActions result))
  | .error error =>
      match error with
      | .transport _ =>
          match ← adapterError.get with
          | some adapter => pure (.error adapter)
          | none => pure (.error (.h2 error))
      | _ => pure (.error (.h2 error))

/-- One pull, shared by `nextEvent` and `nextEventWhileSending`. The two differ only in whether
this pull advances a deferred request body: the ordinary route writes it synchronously once the
head has been delivered, while the sending route starts a transport pump that opens the source,
pulls it, and moves the body and the response together. Once a pump exists, both routes drive the
response through it without further source effects, and both report the one typed refusal an
abandoned source is owed after the response stream ends. -/
private def pullEvent (exchange : Exchange) (sendStep : Bool) :
    IO (Except Error (Option Event)) := do
  if ← exchange.refusalPending.get then
    exchange.refusalPending.set false
    return .error (.sendFailed
      "the request body source was abandoned when the response arrived")
  if ← exchange.finished.get then
    return .ok none
  match exchange.h2 with
  | some h2 =>
      match ← h2.get with
      | some request => do
          h2.set none
          match ← runH2Exchange exchange request with
          | .error error => do
              terminate exchange
              return .error error
          | .ok actions => exchange.pending.set actions
      | none => pure ()
  | none => pure ()
  if sendStep then
    match ← exchange.deferredBody.get with
    | some source => do
        exchange.deferredBody.set none
        if ← exchange.headSeen.get then
          -- A final head delivered before this step already won the race, so the source is
          -- abandoned without ever being opened or pulled.
          abandonSource exchange
        else
          match ← startSourceOpen source with
          | .error error => do
              terminate exchange
              return .error error
          | .ok opening => do
              exchange.sending.set (some
                ({ declared := source.length, opening := some opening } : SendProgress))
    | none => pure ()
  else
    match ← exchange.deferredBody.get with
    | some source =>
        if ← exchange.headSeen.get then do
          exchange.deferredBody.set none
          match ← exchange.connection.run
              (.writeDeferred exchange.state exchange.deadlineAt source) with
          | .error error => do
              terminate exchange
              return .error error
          | .ok () => pure ()
    | none => pure ()
  let mut outcome : Except Error (Option Event) := .ok none
  let mut done := false
  while !done do
    match ← takeAction exchange with
    | .emit result => do
        outcome := result
        done := true
    | .consumed => pure ()
    | .none =>
        match ← exchange.sending.get with
        | some progress =>
            let allowSend := sendStep && !progress.abandoned
            match ← exchange.connection.run
                (.pumpSend exchange.deadlineAt exchange.sending allowSend) with
            | .error error => do
                terminate exchange
                outcome := .error error
                done := true
            | .ok .done =>
                exchange.sending.set none
            | .ok (.input input) => do
                adoptInput exchange input
                match input with
                | .received _ => noteFraming exchange
                | .endOfInput => refuseReuse exchange
                | _ => pure ()
        | none =>
            if ← exchange.finished.get then
              outcome := .ok none
              done := true
            else
              match ← readExchange exchange with
              | .error error => do
                  terminate exchange
                  outcome := .error error
                  done := true
              | .ok (.signal signal) =>
                  adoptInput exchange signal.input
              | .ok .endOfInput => do
                  adoptInput exchange .endOfInput
                  refuseReuse exchange
              | .ok (.data bytes) =>
                  if bytes.isEmpty then
                    pure ()
                  else do
                    adoptInput exchange (.received bytes)
                    noteFraming exchange
  return outcome

/-- Deliver the next response increment, or `none` once the exchange has completed, failed, or been
stopped by a deadline or cancellation signal.

A typed response-path transport failure is reported once as `.error` and ends the exchange: queued
actions are dropped, the carrier is closed, and every later call reports `.ok none`. A deadline
or cancellation signal is fed to the engine as `.deadline` or `.cancel`; the engine stops the
exchange and its failure is likewise terminal.

The response head and the body framing are judged against the pure reuse policy as they arrive,
so the carrier's reuse disposition is recorded before the engine's completion clears the framing.
A keep-alive exchange that leaves the carrier reusable keeps it open for `Connection.start`; every
other completion closes it.

A `101` response ends at its head. After that `Event.head`, `Exchange.takeover?` transfers the
still-open carrier with the bytes already read; a `nextEvent` that reaches the switch first ends
the exchange with `none` and keeps the carrier available to `takeover?` alone.

`exchange` writes the request actions emitted by `Http.Engine.start` before returning an exchange.
`Http.Engine.step` does not emit request-write actions.

An exchange returned by `openExchange` has not written a source-backed request body yet. Its first
pull reads the response, so the head arrives before the source is touched; the next pull writes
that source and reports a write failure once, as the terminal error. A request body written that
late is what the peer sees after the head, which is why the route is for a peer that answers before
the request body completes.

That deferred pull first refuses a deadline or cancellation signal that is already set, so a stop
signalled after the head and before the pull starts no source effect. The source callbacks take no
cancellation parameter, so a callback already running is not preempted.

`Exchange.close` ends the handle without another pull: it discards an unwritten deferred source and
closes the carrier through `Connection.close`. -/
def nextEvent (exchange : Exchange) : IO (Except Error (Option Event)) :=
  pullEvent exchange false

/-- Pull the next response event while advancing a deferred request-body source for an exchange
returned by `openExchange`.

The source is opened on its own task, so a blocked `openReader` never stops the response from being
read. If a final response arrives before the source is exhausted, the source is abandoned: no later
source open, pull or transport write is started, and the result of an already-running opener or
source callback is discarded. A source open or callback already running and a native write already
issued cannot be preempted. An opener failure is reported as a typed `Error.sendFailed` only when
no response bytes are already waiting; a response that has already begun to arrive takes
precedence, and an opener result that resolves after the response wins is discarded. The complete
response event stream is still delivered before the abandoned source's pending refusal is
returned.

After `.complete`, the next pull from either `nextEvent` or `nextEventWhileSending` reports one
typed `Error.sendFailed` for the abandoned source; every later pull returns `.ok none`. With no
deferred source, this pulls the response as usual. -/

def nextEventWhileSending (exchange : Exchange) : IO (Except Error (Option Event)) :=
  pullEvent exchange true

/-- Close the exchange without another pull. The handle becomes terminal, queued events and an
unwritten deferred request body are discarded — a deferred source whose opener has not started is
never opened or pulled, and an opener already running cannot be cancelled, so its result is
discarded — and the carrier's exchange claim is released before the carrier is closed through
`Connection.close`. Idempotent: the first call runs the teardown and every later call reports the
carrier's stored close note. A close failure is reported as the carrier's own `ConnectionError`;
the handle stays terminal either way. -/
def Exchange.close (exchange : Exchange) :
    IO (Except ConnectionError (Option Error)) := do
  exchange.deferredBody.set none
  exchange.pending.set #[]
  exchange.finished.set true
  exchange.refusalPending.set false
  match exchange.h2 with
  | some h2 => h2.set none
  | none => pure ()
  settleSend exchange
  exchange.connection.run .releaseClaim
  Connection.close exchange.connection

/-! ## Test-only entry points -/

namespace InternalTesting

/-- Run one `exchange` with the supplied carrier-setup hooks. This is a test seam, not a supported
API: it runs the same setup and bound code as `exchange` so a test can decide, without a real
network or real timing, when name resolution and connect complete and when the setup bound passes.
Call `exchange` for the production behaviour. -/
def exchangeWith (hooks : SetupHooks) (config : Config) (request : Request) :
    IO (Except Error Exchange) :=
  exchangeSetup hooks config request

/-- Run one `connect` with the supplied carrier-setup hooks. This is a test seam, not a supported
API, for the same reason as `exchangeWith`. Call `connect` for the production behaviour. -/
def connectWith (hooks : SetupHooks) (config : Config) (request : Request) :
    IO (Except Error Connection) := do
  match ← connectSetup hooks config request with
  | .ok impl => pure (.ok (Connection.ofImpl impl))
  | .error failure => pure (.error failure.cause)

/-- Classify one exception from a carrier's socket write-side shutdown exactly as
`Connection.close` does: `.ok ()` for the Linux `ENOTCONN` (107) disconnect race, and `.error note`
for every other exception. This is a test seam, not a supported API: a check can prove the exact
mapping and its errno control without a native socket whose peer has already disconnected. Call
`Connection.close` for the production behaviour. -/
def classifySocketShutdown (error : IO.Error) : Except Error Unit :=
  socketShutdownResult error

end InternalTesting

/-! ## The verified-TLS h2 carrier

This namespace reuses this file's setup, bound, and TLS helpers around one verified TLS session,
adding only the serialized session driver and the explicit close. -/

/-- The connection's shared state: whether the read side ended or the caller closed the carrier,
and whether a close has already reserved the teardown. -/
private structure H2CarrierState where
  /-- The connection can no longer carry frames: the peer's input ended, a transport failure was
  reported, or the caller closed the carrier. -/
  closed : Bool := false
  /-- A close reserved the teardown; later closes report that close's result. -/
  closeStarted : Bool := false

/-- What one serialized socket receive produced. `stopped` means the local close woke the
receive; it is not the transport's end. -/
private inductive InputEvent where
  | bytes (chunk : ByteArray)
  | endOfInput
  | stopped

/-- What one receive-and-feed attempt means for the operation that needed input. `fed` and
`endOfInput` mean the session now has that input and the operation may be retried; `progressed`
means another task fed the session while this one waited for the serialized receive, so the
operation is retried without a receive; `stopped` means the carrier closed. -/
private inductive RawInput where
  | fed
  | endOfInput
  | progressed
  | stopped

/-- The result of one session operation performed under the carrier's session lock. -/
private inductive ReadAttempt where
  | data (bytes : ByteArray)
  | closed
  | again
  | needInput
  | failure (error : Http.H2.TransportError)

/-- The result of one session write performed under the carrier's session lock. -/
private inductive WriteAttempt where
  | written (count : USize)
  | again
  | needInput
  | failure (error : Http.H2.TransportError)

/-- One verified-TLS carrier. The raw socket and TLS session are private: a caller drives the
connection only through `carrier` and `close`, so no other code can reach the session
unsynchronized. -/
structure H2Carrier where
  private mk ::
  /-- The connected client socket. -/
  private socket : TCP.Socket.Client
  /-- The verified TLS session over that socket. -/
  private session : Tls.Session
  /-- The configuration setup used; only `recvChunkSize` is read after setup. -/
  private config : Config
  /-- Serializes every session call and every send of the ciphertext it queued. -/
  private sessionLock : Std.Mutex Unit
  /-- Serializes socket receives, which `Std.Async` does not support in parallel. -/
  private inputLock : Std.Mutex Unit
  /-- Whether `inputEof` was already delivered to the session. -/
  private inputEnded : IO.Ref Bool
  /-- Bumped whenever received ciphertext or the transport's end reached the session, so a task
  waiting for the serialized receive can tell that another task already supplied what it needs. -/
  private inputGeneration : IO.Ref Nat
  /-- `closed` and `closeStarted`. -/
  private state : Std.Mutex H2CarrierState
  /-- Wakes a parked socket receive when the carrier closes. -/
  private stopInput : Cancel
  /-- The first reserved close's typed result. -/
  private closeNote : IO.Ref (Option Error)
  /-- Resolved when the reserved close has published that result. -/
  private closeDone : IO.Promise Unit

namespace H2Carrier

/-! ## Errors -/

/-- The carrier error for an adapter failure. A socket write failure stays a write failure; every
other adapter failure names the read. -/
private def transportErrorOfAdapter : Error → Http.H2.TransportError
  | .sendFailed detail => .writeFailed detail
  | .receiveFailed detail => .readFailed detail
  | error => .readFailed error.toString

/-- The carrier error for one TLS session refusal. `truncated` is the peer's end without
`close_notify`; every other refusal is reported with its `Tls.Error` name. -/
private def readErrorOfTls (error : Tls.Error) : Http.H2.TransportError :=
  match error with
  | .truncated =>
      .readFailed "the peer ended the connection without a TLS close_notify"
  | error => .readFailed s!"the TLS session refused a read: {reprStr error}"

/-- The carrier error for one TLS write refusal. -/
private def writeErrorOfTls (error : Tls.Error) : Http.H2.TransportError :=
  match error with
  | .truncated =>
      .writeFailed "the peer ended the connection before the write completed"
  | error => .writeFailed s!"the TLS session refused a write: {reprStr error}"

/-! ## Connection state -/

/-- Whether the connection is closed, under the state lock. -/
private def closedNow (carrier : H2Carrier) : IO Bool :=
  carrier.state.atomically do
    return (← get).closed

/-- Mark the connection closed; a later read reports an empty result and a later write fails
without reaching the session. -/
private def markClosed (carrier : H2Carrier) : IO Unit :=
  carrier.state.atomically do
    let state := ← get
    set { state with closed := true }

/-! ## Serialized transport operations -/

/-- Feed received ciphertext to the session and send whatever it queued. The caller holds the
session lock. -/
private def feedLocked (carrier : H2Carrier) (bytes : ByteArray) : IO (Except Error Unit) := do
  match ← Tls.Session.feed carrier.session bytes with
  | .error error => pure (.error (.tls error))
  | .ok () => do
      carrier.inputGeneration.modify (· + 1)
      drainOutput carrier.socket carrier.session 65536

/-- Report the transport's end to the session once. The caller holds the session lock. -/
private def endInputLocked (carrier : H2Carrier) : IO Unit := do
  if !(← carrier.inputEnded.get) then do
    carrier.inputEnded.set true
    Tls.Session.inputEof carrier.session
  carrier.inputGeneration.modify (· + 1)

/-- One serialized receive that also feeds the session before releasing the input lock. Keeping
the receive and the feed under that one lock is what lets a task waiting for input observe that
another task already supplied it, instead of parking on a socket that no longer carries what the
operation needs. The session lock is taken inside, never held while this waits for a socket. -/
private def receiveAndFeed (carrier : H2Carrier) (generation : Nat) :
    IO (Except Error RawInput) := do
  if ← carrier.closedNow then
    return .ok .stopped
  try
    carrier.inputLock.atomically do
      if ← carrier.closedNow then
        return .ok .stopped
      if (← carrier.inputGeneration.get) != generation then
        return .ok .progressed
      let recv : Selectable InputEvent :=
        { selector := TCP.Socket.Client.recvSelector carrier.socket carrier.config.recvChunkSize
          cont := fun received => pure (match received with
            | some bytes => .bytes bytes
            | none => .endOfInput) }
      let stopSelector ← Cancel.selector carrier.stopInput
      let stop : Selectable InputEvent :=
        { selector := stopSelector, cont := fun () => pure .stopped }
      match ← Async.block (Selectable.one #[recv, stop]) with
      | .stopped => pure (.ok .stopped)
      | .endOfInput => do
          let ended : Bool ← carrier.sessionLock.atomically do
            if ← carrier.closedNow then
              return false
            carrier.endInputLocked
            return true
          pure (.ok (if ended then .endOfInput else .stopped))
      | .bytes bytes => do
          let fed : Except Error Bool ← carrier.sessionLock.atomically do
            if ← carrier.closedNow then
              return (.ok false)
            match ← carrier.feedLocked bytes with
            | .error error => return .error error
            | .ok () => return .ok true
          match fed with
          | .error error => pure (.error error)
          | .ok true => pure (.ok .fed)
          | .ok false => pure (.ok .stopped)
  catch error =>
    pure (.error (.receiveFailed s!"reading the connection: {error}"))

/-- Read one plaintext increment, performing one session call per attempt. The session lock is
released before waiting for input; the serialized receive feeds the session before releasing, so a
retry either sees new input or reports that another task already supplied it. `fuel` bounds the
number of attempts so a session that reports neither data nor a stop cannot spin. -/
private partial def readPlaintext (carrier : H2Carrier) (count fuel : Nat) :
    IO (Except Http.H2.TransportError ByteArray) := do
  if count == 0 then
    return .ok .empty
  if fuel = 0 then
    return .error (.readFailed "the TLS session made no read progress")
  let generation ← carrier.inputGeneration.get
  let attempt : ReadAttempt ← carrier.sessionLock.atomically do
    if ← carrier.closedNow then
      return .closed
    match ← Tls.Session.read carrier.session count with
    | .error error => do
        carrier.markClosed
        return .failure (readErrorOfTls error)
    | .ok outcome =>
        match ← drainOutput carrier.socket carrier.session 65536 with
        | .error error => do
            carrier.markClosed
            return .failure (transportErrorOfAdapter error)
        | .ok () =>
            match outcome with
            | .data bytes =>
                if bytes.isEmpty then return .again else return .data bytes
            | .eof => do
                carrier.markClosed
                return .closed
            | .wantWrite => return .again
            | .wantRead => do
                if ← carrier.inputEnded.get then do
                  carrier.markClosed
                  return .failure (.readFailed
                    "the peer ended the connection without a TLS close_notify")
                else
                  return .needInput
  match attempt with
  | .data bytes => pure (.ok bytes)
  | .closed => pure (.ok .empty)
  | .again => readPlaintext carrier count (fuel - 1)
  | .failure error => pure (.error error)
  | .needInput =>
      match ← receiveAndFeed carrier generation with
      | .error error => pure (.error (transportErrorOfAdapter error))
      | .ok .stopped => pure (.error .closed)
      | .ok _ => readPlaintext carrier count (fuel - 1)

/-- Write every octet of `bytes` from `offset`, resuming at the count the session accepts and
waiting for input outside the session lock when the session reports it needs some. -/
private partial def writePlaintext (carrier : H2Carrier) (bytes : ByteArray) (offset : USize)
    (fuel : Nat) : IO (Except Http.H2.TransportError Unit) := do
  if offset.toNat >= bytes.size then
    pure (.ok ())
  else if fuel = 0 then
    pure (.error (.writeFailed "the TLS session accepted no plaintext"))
  else
    let generation ← carrier.inputGeneration.get
    let attempt : WriteAttempt ← carrier.sessionLock.atomically do
      if ← carrier.closedNow then
        return .failure (.writeFailed "the connection is closed")
      match ← Tls.Session.write carrier.session bytes offset with
      | .error error => do
          carrier.markClosed
          return .failure (writeErrorOfTls error)
      | .ok outcome =>
          match ← drainOutput carrier.socket carrier.session 65536 with
          | .error error => do
              carrier.markClosed
              return .failure (transportErrorOfAdapter error)
          | .ok () =>
              match outcome with
              | .written count =>
                  if count.toNat == 0 then return .again else return .written count
              | .wantWrite => return .again
              | .wantRead => do
                  if ← carrier.inputEnded.get then do
                    carrier.markClosed
                    return .failure (.writeFailed
                      "the peer ended the connection before the write completed")
                  else
                    return .needInput
    match attempt with
    | .written count => writePlaintext carrier bytes (offset + count) (fuel - 1)
    | .again => writePlaintext carrier bytes offset (fuel - 1)
    | .failure error => pure (.error error)
    | .needInput =>
        match ← receiveAndFeed carrier generation with
        | .error error => pure (.error (transportErrorOfAdapter error))
        | .ok .stopped => pure (.error (.writeFailed "the connection is closed"))
        | .ok _ => writePlaintext carrier bytes offset (fuel - 1)

/-- The byte carrier over the connection. Its `write` accepts every octet or reports a typed
write failure, and its `read` returns at most the requested count, keeping any remainder in the
session for the next call. A clean peer close is an empty read. -/
def carrier (connection : H2Carrier) : Http.H2.Carrier where
  write := fun bytes => writePlaintext connection bytes (0 : USize) 65536
  read := fun count => readPlaintext connection count 65536

/-- The reserved close's teardown: queue this side's `close_notify`, send what the close queued,
free the session, and shut down the socket's write side. Each step is attempted even when an
earlier one fails, so a later session release or socket shutdown still runs; the first typed
failure is stored in `closeNote`, and nothing escapes to the reserving close. -/
private def tearDown (connection : H2Carrier) : IO Unit := do
  let note ← IO.mkRef (none : Option Error)
  let record (error : Error) : IO Unit := do
    if (← note.get).isNone then
      note.set (some error)
  let attempt {α : Type} (errorOf : IO.Error → Error) (action : IO α) : IO (Option α) := do
    try
      return some (← action)
    catch error => do
      record (errorOf error)
      return none
  let _ ← attempt (fun error => .sendFailed s!"signalling the carrier's close: {error}")
    (Cancel.signal connection.stopInput)
  let locked : IO Unit := do
    connection.sessionLock.atomically do
      let started ← attempt
        (fun error => .sendFailed s!"starting the TLS close: {error}")
        (Tls.Session.shutdown connection.session)
      match started with
      | some .refused => record (.tls .record)
      | _ => pure ()
      let rec drain (fuel : Nat) : IO Unit := do
        if fuel = 0 then
          pure ()
        else do
          match ← attempt
              (fun error => .sendFailed s!"taking the TLS close_notify: {error}")
              (Tls.Session.takeOutput connection.session) with
          | none => pure ()
          | some bytes =>
              if bytes.isEmpty then
                pure ()
              else do
                let _ ← attempt
                  (fun error => .sendFailed s!"sending the TLS close_notify: {error}")
                  (Async.block (TCP.Socket.Client.sendAll connection.socket #[bytes]))
                drain (fuel - 1)
      drain 64
      let _ ← attempt
        (fun error => .sendFailed s!"releasing the carrier: {error}")
        (Tls.Session.free connection.session)
      pure ()
  let _ ← attempt (fun error => .sendFailed s!"starting the close: {error}") locked
  let socketShutdown : Except Error Unit ←
    try
      Async.block (TCP.Socket.Client.shutdown connection.socket)
      pure (.ok ())
    catch error =>
      pure (socketShutdownResult error)
  match socketShutdown with
  | .error error => record error
  | .ok () => pure ()
  connection.closeNote.set (← note.get)

/-- Close the connection: queue this side's `close_notify`, send what the close queued, free the
session, and shut down the socket's write side. The first call reserves the teardown; a later call
reports the same result, and a close that finds the teardown already reserved waits for it. A
refused TLS shutdown (the session produced no `close_notify`) is reported as `Error.tls
.record`, and a socket or send failure is reported as `Error.sendFailed`; a clean close is `.ok
()`. The teardown attempts each of its steps even after an earlier one fails, and its first typed
failure is the result: it is returned to the reserving call, never raised, and a later call
reports the same note. `Std.Async` has no full client-socket close, so the socket's remaining
resources may be finalized later. -/
def close (connection : H2Carrier) : IO (Except Error Unit) := do
  let owner ← connection.state.atomically do
    let state := ← get
    if state.closeStarted then
      return false
    else do
      set { state with closeStarted := true, closed := true }
      return true
  if !owner then
    let _ ← IO.wait connection.closeDone.result?
  else do
    try
      tearDown connection
    catch error => do
      if (← connection.closeNote.get).isNone then
        connection.closeNote.set (some (.sendFailed s!"releasing the carrier: {error}"))
    finally
      connection.closeDone.resolve ()
  match ← connection.closeNote.get with
  | some error => pure (.error error)
  | none => pure (.ok ())

/-! ## Setup errors -/

/-- Why `H2Carrier.connect` returned no carrier. `setup` carries the adapter's ordinary setup
failure — an unsupported scheme, an unusable URL, a resolve or connect refusal, a deadline, a
cancellation, or a TLS refusal — and `alpnMismatch` names the selection this `h2`-only route
refused (`"none"` when the peer selected no protocol). The shared `TransportStd.Error` and its
`alpnMismatch` rendering stay exactly the one-shot routes' vocabulary. -/
inductive ConnectError where
  | setup (error : Error)
  | alpnMismatch (protocol : String)
deriving Repr, BEq

/-- A setup refusal as one line, naming its class and detail. -/
def ConnectError.toString : ConnectError → String
  | .setup error => error.toString
  | .alpnMismatch protocol =>
      s!"the peer selected ALPN protocol {protocol}, but this route offers only h2"

instance : ToString ConnectError := ⟨ConnectError.toString⟩

/-- Establish a verified TLS connection to the origin `request` names and offer only ALPN `h2`.
The request supplies its URL to the same resolve, connect, and TLS setup the one-shot routes use;
it is never rendered or written, and the returned carrier sends only what the caller writes.
`Config.tlsCaFile` is the certificate-authority file added to the platform trust store;
`Config.tlsClientCertFile` and `Config.tlsClientKeyFile` are passed to the same setup, so the
carrier presents that identity when the peer requests one and the peer decides whether to trust
it. `Config.deadline`/`Config.connectTimeout` bound setup. No handshake byte is written before the
peer's certificate verifies, and a selection other than `h2` — including no selection — is
refused as `ConnectError.alpnMismatch` before the carrier is returned. Every other setup refusal
is `ConnectError.setup` carrying the adapter's unchanged `Error`. The `https` scheme is required;
no cleartext connection is made. -/
def connect (config : Config) (request : Request) : IO (Except ConnectError H2Carrier) := do
  let scheme := request.url.scheme.toLower
  if scheme != "https" then
    return .error (.setup (.unsupportedScheme request.url.scheme))
  match portFor scheme request.url with
  | .error error => return .error (.setup error)
  | .ok _ => do
      let now ← productionSetupHooks.now
      let deadlineAt := instantFromNow now config.deadline
      let setupAt := setupBound now config.connectTimeout deadlineAt
      let origin : Request := { method := .get, url := request.url }
      let start := Http.Engine.start config.limits origin
        (requestHeadMode origin .keepAlive)
      match startFailure? start with
      | some failure => return .error (.setup (errorOfFailure failure))
      | none => do
          let state ← IO.mkRef start.state
          let tlsConfig : Config := { config with tlsAlpn := #["h2"] }
          match ← openCarrier productionSetupHooks tlsConfig origin deadlineAt setupAt state
              .http11OrH2 with
          | .error failure =>
              match failure.cause with
              | .alpnMismatch protocol => pure (.error (.alpnMismatch protocol))
              | error => pure (.error (.setup error))
          | .ok impl =>
              match impl.raw.tls with
              | none =>
                  pure (.error (.setup (.connectFailed
                    "the TLS session was not established")))
              | some session =>
                  match ← Tls.Session.negotiatedAlpn session with
                  | some protocol =>
                      if protocol == "h2" then do
                        let sessionLock ← Std.Mutex.new ()
                        let inputLock ← Std.Mutex.new ()
                        let inputGeneration ← IO.mkRef 0
                        let carrierState ← Std.Mutex.new ({} : H2CarrierState)
                        let stopInput ← Cancel.new
                        let closeNote ← IO.mkRef (none : Option Error)
                        let closeDone ← (IO.Promise.new : IO (IO.Promise Unit))
                        pure (.ok {
                          socket := impl.raw.socket, session, config
                          sessionLock, inputLock, inputEnded := impl.raw.inputEnded
                          inputGeneration, state := carrierState
                          stopInput, closeNote, closeDone })
                      else do
                        Tls.Session.free session
                        pure (.error (.alpnMismatch protocol))
                  | none => do
                      Tls.Session.free session
                      pure (.error (.alpnMismatch "none"))


end H2Carrier

end TransportStd
