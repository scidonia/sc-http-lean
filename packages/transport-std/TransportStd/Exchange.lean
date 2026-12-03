/-
  HTTP/1.1 exchanges over a `Std.Async` TCP client, plain or verified TLS.

  A `Connection` is one open carrier: the connected client socket and, for `https`, one verified
  TLS session. It carries one exchange at a time, and `Connection.start` writes another exchange's
  request over the same socket and TLS session while the carrier is reusable. The carrier records
  a reuse disposition, so the caller never reconstructs it from the response: a response whose
  `Connection` field lists `close`, an HTTP/1.0 response that does not list `keep-alive`, a
  close-delimited body, an input that ends, any failure, or an explicit close ends the carrier.
  `TransportStd.exchange` remains the one-shot route over the same implementation: it opens a
  carrier for the request, runs one closing exchange over it, and closes the carrier at
  completion.

  The pure `Http.Engine` owns the exchange state. This module owns the effects around it: resolve
  the URL's authority, connect a client socket, establish a TLS session for `https`, write the
  request actions `Engine.start` emits, then read bytes and feed them to `Engine.step` as
  `.received`, or feed `.endOfInput` when the peer's input ends. Every action the engine emits is
  exposed as an `Event`, in order.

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
  for a client socket. A name resolution, a connect, or a write already in flight therefore cannot
  be preempted and can outlast a deadline or a cancellation signal; the signal is observed at the
  next phase boundary instead. Closing is the write-half `close_notify` of a TLS session; the
  socket handle is finalized rather than eagerly closed.

  A response is never assembled into one whole body here: body actions are delivered exactly as
  the engine emits them.
-/
import Std.Async
import Std.Sync.Mutex
import Http.Engine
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

/-- The mutable disposition of one carrier, guarded by its connection's mutex. Start and close
decide from this one value, so a second start cannot pass the eligibility check while the first is
still writing, and a close cannot mark a carrier a start has already reserved. -/
private structure CarrierState where
  /-- The carrier's close reserved or ran: no exchange may start and the session may be freed. -/
  closed : Bool := false
  /-- Whether the last completed exchange left the carrier eligible for another exchange. -/
  reusable : Bool := true
  /-- Whether an exchange holds the carrier; the carrier carries at most one at a time. -/
  inFlight : Bool := false

/-- One open carrier: a connected client socket and, for `https`, one verified TLS session. It
carries one exchange at a time, and only while the previous response leaves it reusable. The
reuse disposition is recorded here as the response is read, so a caller never reconstructs it
from framing the engine has already cleared. -/
structure Connection where
  private mk ::
  private socket : TCP.Socket.Client
  /-- The TLS session of an `https` carrier, `none` for `http`. -/
  private tls : Option Tls.Session
  private config : Config
  /-- The origin the carrier was opened for. -/
  private origin : Origin
  /-- Whether the transport's end was reported to the session with `inputEof`. -/
  private inputEnded : IO.Ref Bool
  /-- Why the carrier's close could not finish, when it could not. -/
  private closeNote : IO.Ref (Option Error)
  /-- The carrier's closed, reuse, and in-flight disposition, guarded by this mutex. Every start,
  close, and exchange transition decides from this one value rather than reading separate fields
  across an asynchronous carrier step. -/
  private state : Std.Mutex CarrierState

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

/-- One live exchange. The carrier, the engine state and the unconsumed actions are private: a
caller advances the exchange through `nextEvent` and inspects the close through `closeError?`. -/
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

/-- Why the adapter could not finish closing the carrier. This is not a response failure: a
response that completed is complete, and the close runs after its outcome is decided. -/
def Exchange.closeError? (exchange : Exchange) : IO (Option Error) :=
  exchange.connection.closeNote.get

/-- Mark the carrier closed under its mutex. `true` means this caller owns the teardown; `false`
means another path already reserved the close, so the session must not be freed twice. -/
private def Connection.claimClose (connection : Connection) : IO Bool :=
  connection.state.atomically do
    let state ← get
    if state.closed then
      return false
    else do
      set { state with closed := true, reusable := false }
      return true

/-- Tear down a carrier whose close this caller reserved: queue this side's `close_notify`, send
what the close queued, and free the session, then shut down the socket's write side. Closing is
best effort because the exchange outcome is already decided when it runs; a failure is preserved
in the carrier's close note rather than replacing that outcome. `Std.Async` has no full
client-socket close, so its remaining resources may be finalized later. -/
private def releaseCarrier (connection : Connection) : IO Unit := do
  match connection.tls with
  | none => pure ()
  | some session => do
      let note ← IO.mkRef (none : Option Error)
      match ← Tls.Session.shutdown session with
      | .error error => note.set (some (.tls error))
      | .ok () => pure ()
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
                Async.block (TCP.Socket.Client.sendAll connection.socket #[bytes])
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
      connection.closeNote.set (← note.get)
  let socketShutdown : Except Error Unit ←
    try
      Async.block (TCP.Socket.Client.shutdown connection.socket)
      pure (.ok ())
    catch e =>
      pure (.error (.sendFailed s!"shutting down the socket write side: {e}"))
  match socketShutdown with
  | .error error => do
      if (← connection.closeNote.get).isNone then
        connection.closeNote.set (some error)
  | .ok () => pure ()

/-- Close the carrier once: the caller that reserves the close tears it down, and every later call
leaves it alone. -/
private def closeConnection (connection : Connection) : IO Unit := do
  if ← connection.claimClose then
    releaseCarrier connection

/-- Reserve the carrier for one exchange, atomically and before the request's first write. The
refusals are the eligibility checks this one decision replaces, so a second start cannot pass them
while the first still writes. -/
private def Connection.claimExchange (connection : Connection) :
    IO (Except ConnectionError Unit) :=
  connection.state.atomically do
    let state ← get
    if state.closed then
      return .error (.notReusable "the connection is closed")
    else if state.inFlight then
      return .error .busy
    else if !state.reusable then
      return .error (.notReusable "the previous response ended the connection")
    else do
      set { state with inFlight := true }
      return .ok ()

/-- Record the exchange reservation on a carrier that has not been returned to a caller yet, so
nothing can compete for it. The same mutex and the same reservation are used as for a reused
carrier, which keeps the one-shot route on one release path. -/
private def reserveFresh (connection : Connection) : IO Unit :=
  connection.state.atomically do
    let state ← get
    set { state with inFlight := true }

/-- Release the exchange's reservation, on every terminal path: a start whose request write failed,
a completed response, and a terminal exchange failure. -/
private def Connection.releaseClaim (connection : Connection) : IO Unit :=
  connection.state.atomically do
    let state ← get
    set { state with inFlight := false }

/-- Whether the carrier can start an exchange now: it is open, no exchange holds it, and the last
completed response left it reusable. A fresh carrier is eligible. -/
def Connection.reusable? (connection : Connection) : IO Bool :=
  connection.state.atomically do
    let state ← get
    return !state.closed && !state.inFlight && state.reusable

/-- Close the carrier: queue this side's TLS `close_notify` when a session exists, then shut down
the socket's write side. This lets the peer observe EOF after queued writes without promising that
the full client socket's resources have been reclaimed. A carrier an exchange holds is refused as
`.error .busy` without touching it, because that exchange's next read would use a freed session and
because the caller driving the exchange may be the one calling here. A close that ran returns its
close note. -/
def Connection.close (connection : Connection) : IO (Except ConnectionError (Option Error)) := do
  let claimed ← connection.state.atomically do
    let state ← get
    if state.inFlight then
      return (.error .busy : Except ConnectionError Bool)
    else if state.closed then
      return .ok false
    else do
      set { state with closed := true, reusable := false }
      return .ok true
  match claimed with
  | .error error => pure (.error error)
  | .ok owned => do
      if owned then
        releaseCarrier connection
      pure (.ok (← connection.closeNote.get))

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
connect loop, so a host with several addresses is not given up on after the first refusal. -/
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

/-- Connect the first address that accepts. A fresh client socket is made per attempt, so a
refused address does not leave the next attempt with the previous one's state. A signal is
observed before each attempt after the first and once more after the last attempt fails: a connect
cannot be preempted, so a signal that arrives while one is in flight stops the exchange instead of
starting another attempt or being reported as a connect failure. -/
private def connectAddresses (config : Config) (deadlineAt : Option Nat)
    (state : IO.Ref Http.Engine.State) (addresses : Array SocketAddress) :
    IO (Except Error TCP.Socket.Client) := do
  let mut connected : Option TCP.Socket.Client := none
  let mut lastFailure : Option String := none
  let mut attempted := false
  for address in addresses do
    match connected with
    | some _ => pure ()
    | none => do
        if attempted then
          match ← boundaryStop state deadlineAt config.cancel with
          | some error => return .error error
          | none => pure ()
        attempted := true
        try
          let socket ← TCP.Socket.Client.mk
          Async.block (TCP.Socket.Client.connect socket address)
          connected := some socket
        catch e =>
          lastFailure := some s!"{address}: {e}"
  match connected with
  | some socket => pure (.ok socket)
  | none => do
      -- The last connect cannot be preempted; observe a signal it may have outlasted before
      -- reporting the transport failure.
      match ← boundaryStop state deadlineAt config.cancel with
      | some error => pure (.error error)
      | none => pure (.error (.connectFailed
          (lastFailure.getD "no resolved address could be connected to")))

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

/-! ## Taking over an upgraded carrier -/

/-- A carrier taken over after a switching response. The carrier is still open, and `prefetched` is
every byte already read after the response head terminator, so it is the caller's first payload
input. The carrier is transferred once: no further HTTP exchange may start on it, and the caller
drives it with `read?`, `write`, and `close`. -/
structure Takeover where
  private mk ::
  /-- The exact bytes read after the response head, the caller's first payload input. -/
  prefetched : ByteArray
  private connection : Connection
  /-- The engine state the exchange ended in; a switched state makes a stop signal emit nothing
  while still yielding the adapter's cancellation or deadline error. -/
  private state : IO.Ref Http.Engine.State

/-- Read one raw increment from a taken-over carrier through the exchange's own carrier read. The
exchange deadline does not survive the handoff; the caller's cancellation handle still applies. -/
private partial def readTakeover (takeover : Takeover) (fuel : Nat) :
    IO (Except Error (Option ByteArray)) := do
  if fuel = 0 then
    pure (.error (.receiveFailed "the carrier made no read progress"))
  else
    let observed ←
      match takeover.connection.tls with
      | none =>
          receiveRaw takeover.connection.socket takeover.connection.config none
      | some session =>
          readTlsPlaintext takeover.connection.socket session takeover.connection.config none
            takeover.connection.inputEnded 4096
    match observed with
    | .error error => pure (.error error)
    | .ok (.data bytes) =>
        if bytes.isEmpty then
          readTakeover takeover (fuel - 1)
        else
          pure (.ok (some bytes))
    | .ok .endOfInput => pure (.ok none)
    | .ok (.signal .cancel) => pure (.error .cancelled)
    | .ok (.signal .deadline) => pure (.error .deadlineExpired)

/-- Read raw bytes from a taken-over carrier. `none` is the peer's clean end of input. -/
def Takeover.read? (takeover : Takeover) : IO (Except Error (Option ByteArray)) :=
  readTakeover takeover 4096

/-- Write raw bytes over a taken-over carrier, through the same plain-socket or TLS write the
exchange used. -/
def Takeover.write (takeover : Takeover) (bytes : ByteArray) : IO (Except Error Unit) :=
  match takeover.connection.tls with
  | none => sendBytes takeover.connection.socket #[bytes]
  | some session =>
      writeTls takeover.connection.socket session takeover.connection.config none
        takeover.state takeover.connection.inputEnded bytes 0 4096

/-- Close the taken-over carrier once, releasing the exchange's claim and returning the carrier's
close note. Repeated calls leave an already-closed carrier alone. -/
def Takeover.close (takeover : Takeover) : IO (Option Error) := do
  closeConnection takeover.connection
  takeover.connection.releaseClaim
  takeover.connection.closeNote.get

/-- Take over the carrier of an exchange whose response switched protocols. Call it after the
`Event.head` for the `101` and before any other `nextEvent`: the pending
`Http.Engine.Action.switchProtocols` transfers the still-open carrier with the exact prefetched
suffix. After this call, `nextEvent` reports `none` and the carrier cannot carry another HTTP
exchange. Only the first call returns a handle; later calls return `none`. -/
def Exchange.takeover? (exchange : Exchange) : IO (Option Takeover) := do
  match ← exchange.upgraded.get with
  | some prefetched => do
      exchange.upgraded.set none
      exchange.finished.set true
      pure (some { prefetched, connection := exchange.connection, state := exchange.state })
  | none => do
      let pending ← exchange.pending.get
      match (pending[0]? : Option Http.Engine.Action) with
      | some (.switchProtocols prefetched) => do
          exchange.pending.set #[]
          exchange.finished.set true
          pure (some { prefetched, connection := exchange.connection, state := exchange.state })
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
private def refuseReuse (exchange : Exchange) : IO Unit := do
  exchange.connection.state.atomically do
    let state ← get
    set { state with reusable := false }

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
private def finishCarrier (exchange : Exchange) : IO Unit := do
  let carrier ← exchange.connection.state.atomically do
    let state ← get
    return state
  if exchange.connectionMode == .keepAlive && carrier.reusable then
    pure ()
  else
    closeConnection exchange.connection
  exchange.connection.releaseClaim

/-- End the exchange after a typed transport failure: queued actions are dropped and every later
pull reports that no further increment will arrive, so the failure is reported exactly once. The
carrier is closed, freed, and released here. -/
private def terminate (exchange : Exchange) : IO Unit := do
  closeConnection exchange.connection
  exchange.connection.releaseClaim
  exchange.pending.set #[]
  exchange.finished.set true

/-- Read the next increment from the exchange's carrier. -/
private def readExchange (exchange : Exchange) : IO (Except Error ReadResult) :=
  match exchange.connection.tls with
  | none => receiveRaw exchange.connection.socket exchange.connection.config exchange.deadlineAt
  | some session =>
      readTlsPlaintext exchange.connection.socket session exchange.connection.config
        exchange.deadlineAt exchange.connection.inputEnded 4096

/-- The absolute monotonic instant a deadline starting now names, `none` without a deadline. -/
private def deadlineFromNow (deadline : Option Std.Time.Millisecond.Offset) : IO (Option Nat) := do
  match deadline with
  | none => pure none
  | some duration => do
      let now ← IO.monoMsNow
      pure (some (now + duration.toInt.toNat))

/-- The engine failure a started exchange carries in its first actions, if any. -/
private def startFailure? (start : Http.Engine.Transition) : Option Http.Engine.Failure :=
  start.actions.findSome? fun action =>
    match action with
    | .fail failure => some failure
    | _ => none

/-- Open a carrier for the request's authority: resolve, connect, and, for `https`, perform the
verified TLS handshake. The engine state is the sink for a deadline or cancellation signal
observed before or during resolution, connection, or the handshake. Nothing of a request or a
response is written or read here. -/
private def openCarrier (config : Config) (request : Request) (deadlineAt : Option Nat)
    (state : IO.Ref Http.Engine.State) : IO (Except Error Connection) := do
  let scheme := request.url.scheme.toLower
  if scheme != "http" && scheme != "https" then
    return .error (.unsupportedScheme request.url.scheme)
  match portFor scheme request.url with
  | .error error => return .error error
  | .ok port => do
      match ← boundaryStop state deadlineAt config.cancel with
      | some error => return .error error
      | none => pure ()
      match ← resolve request.url.host (toString port.toNat) port with
      | .error error => do
          -- The lookup cannot be preempted; a signal it outlasted is the engine's decision and
          -- is observed before the transport error chosen after it.
          match ← boundaryStop state deadlineAt config.cancel with
          | some stop => return .error stop
          | none => return .error error
      | .ok addresses => do
          match ← boundaryStop state deadlineAt config.cancel with
          | some error => return .error error
          | none => pure ()
          match ← connectAddresses config deadlineAt state addresses with
          | .error error => return .error error
          | .ok socket => do
              -- A connect cannot be preempted by a selector; observe the signal at the boundary
              -- the connect leaves.
              match ← boundaryStop state deadlineAt config.cancel with
              | some error => return .error error
              | none => pure ()
              let inputEnded ← IO.mkRef false
              let tls? : Except Error (Option Tls.Session) ←
                if scheme == "http" then
                  pure (.ok (none : Option Tls.Session))
                else do
                  match ← Tls.Session.new {
                      host := request.url.host
                      caFile := config.tlsCaFile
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
                              if protocol == "http/1.1" then
                                pure (.ok (some session))
                              else do
                                Tls.Session.free session
                                pure (.error (.alpnMismatch protocol))
                          | none => pure (.ok (some session))
              match tls? with
              | .error error => return .error error
              | .ok tls => do
                  let closeNote ← IO.mkRef (none : Option Error)
                  let state ← Std.Mutex.new ({} : CarrierState)
                  pure (.ok {
                    socket, tls, config
                    origin := Origin.ofRequest scheme request port
                    inputEnded, closeNote, state })

/-- Write an already-started exchange's request actions over the carrier and return the live
exchange. The caller holds the carrier's exchange reservation and has heard no signal yet.

A whole-body request keeps its established single write set. A source-backed request writes the
rendered head first, then pulls the request's own source and writes each piece as it arrives; an
unknown-length source is framed as one wire chunk per nonempty piece, and a known-length source is
written raw under its declared count. -/
private def startFrom (connection : Connection) (request : Request)
    (connectionMode : Http.Wire.ConnectionMode) (deadlineAt : Option Nat)
    (start : Http.Engine.Transition) (state : IO.Ref Http.Engine.State) :
    IO (Except Error Exchange) := do
  match ← boundaryStop state deadlineAt connection.config.cancel with
  | some error => do
      connection.releaseClaim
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
        writeTransport connection.config deadlineAt connection.socket connection.tls state
          connection.inputEnded requestBytes
    | some source =>
        let headBytes := start.actions.filterMap fun action =>
          match action with
          | .writeRequestHead bytes => some bytes
          | _ => none
        match ← writeTransport connection.config deadlineAt connection.socket connection.tls state
            connection.inputEnded headBytes with
        | .error error => pure (.error error)
        | .ok () =>
            writeBodySource connection.config deadlineAt connection.socket connection.tls state
              connection.inputEnded source
  match ← writeRequest with
  | .error error => do
      closeConnection connection
      connection.releaseClaim
      return .error error
  | .ok () => do
      let pending ← IO.mkRef (#[] : Array Http.Engine.Action)
      let upgraded ← IO.mkRef (none : Option ByteArray)
      let finished ← IO.mkRef false
      pure (.ok {
        connection, connectionMode, deadlineAt, state, pending, upgraded, finished })

/-- Open a carrier for `request`'s origin without starting an exchange. The request is rendered
first, so an unrenderable request fails before a socket is made; the `https` handshake verifies
the peer before any request byte is sent. The carrier then carries exchanges through
`Connection.start` until its reuse disposition ends it. -/
def connect (config : Config) (request : Request) : IO (Except Error Connection) := do
  let deadlineAt ← deadlineFromNow config.deadline
  let scheme := request.url.scheme.toLower
  if scheme != "http" && scheme != "https" then
    return .error (.unsupportedScheme request.url.scheme)
  match portFor scheme request.url with
  | .error error => return .error error
  | .ok _ => do
      let start := Http.Engine.start config.limits request (requestHeadMode request .keepAlive)
      match startFailure? start with
      | some failure => return .error (errorOfFailure failure)
      | none => do
          let state ← IO.mkRef start.state
          openCarrier config request deadlineAt state

/-- Start one exchange over an open carrier. The request must name the carrier's origin, because
the socket and the verified TLS session are for that origin alone. Each exchange carries its own
deadline, measured from this call. A keep-alive exchange whose response leaves the carrier
reusable leaves it open for the next exchange; a closing exchange ends the carrier at completion.
`Connection.reusable?` reports the carrier's eligibility between exchanges. -/
def Connection.start (connection : Connection) (request : Request)
    (connectionMode : Http.Wire.ConnectionMode := .keepAlive) :
    IO (Except ConnectionError Exchange) := do
  let scheme := request.url.scheme.toLower
  if scheme != "http" && scheme != "https" then
    return .error (.exchange (.unsupportedScheme request.url.scheme))
  match portFor scheme request.url with
  | .error error => return .error (.exchange error)
  | .ok port => do
      if !connection.origin.isSameOrigin scheme request port then
        let requested := Origin.describe (Origin.ofRequest scheme request port)
        let carried := Origin.describe connection.origin
        return .error (.exchange (.invalidUrl
          s!"the request names {requested}, but the connection carries {carried}"))
      match ← connection.claimExchange with
      | .error error => return .error error
      | .ok () => pure ()
      let deadlineAt ← deadlineFromNow connection.config.deadline
      let start := Http.Engine.start connection.config.limits request
        (requestHeadMode request connectionMode)
      match startFailure? start with
      | some failure => do
          connection.releaseClaim
          return .error (.exchange (errorOfFailure failure))
      | none => do
          let state ← IO.mkRef start.state
          match ← startFrom connection request connectionMode deadlineAt start state with
          | .error error => pure (.error (.exchange error))
          | .ok exchange => pure (.ok exchange)

/-- Start one exchange and return it positioned to deliver the response. The request actions from
`Engine.start` are written before this returns; nothing of the response is read yet. This is the
one-shot route: it opens a carrier for the request, renders the request in the closing mode, and
closes the carrier when the exchange ends.

A request the renderer refuses fails before any socket is made. An `https` exchange verifies the
peer through the shared session before the request is written, so an untrusted chain, a hostname
mismatch or a protocol refusal is reported as `Error.tls` and no request byte is sent. -/
def exchange (config : Config) (request : Request) : IO (Except Error Exchange) := do
  let deadlineAt ← deadlineFromNow config.deadline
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
          match ← openCarrier config request deadlineAt state with
          | .error error => return .error error
          | .ok connection => do
              reserveFresh connection
              startFrom connection request .closing deadlineAt start state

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
`Http.Engine.step` does not emit request-write actions. -/
def nextEvent (exchange : Exchange) : IO (Except Error (Option Event)) := do
  if ← exchange.finished.get then
    return .ok none
  let mut outcome : Except Error (Option Event) := .ok none
  let mut done := false
  while !done do
    let pending ← exchange.pending.get
    match pending[0]? with
    | some action =>
        exchange.pending.set (pending.extract 1 pending.size)
        match action with
        | .responseHead head =>
            noteResponseHead exchange head
            outcome := .ok (some (.head head))
            done := true
        | .bodyChunk bytes =>
            if bytes.isEmpty then
              pure ()
            else
              outcome := .ok (some (.body bytes))
              done := true
        | .trailers fields =>
            outcome := .ok (some (.trailers fields))
            done := true
        | .complete =>
            finishCarrier exchange
            exchange.finished.set true
            outcome := .ok (some .complete)
            done := true
        | .switchProtocols prefetched =>
            exchange.upgraded.set (some prefetched)
            exchange.finished.set true
            outcome := .ok none
            done := true
        | .fail failure =>
            closeConnection exchange.connection
            exchange.connection.releaseClaim
            exchange.finished.set true
            outcome := .error (errorOfFailure failure)
            done := true
        | .writeRequestHead _ | .writeRequestBody _ | .writeRequestBodySource _ =>
            throw (IO.userError "Http.Engine.step emitted a request-write action after start")
    | none =>
        if ← exchange.finished.get then
          outcome := .ok none
          done := true
        else
          match ← readExchange exchange with
          | .error error =>
              terminate exchange
              outcome := .error error
              done := true
          | .ok (.signal signal) =>
              adoptInput exchange signal.input
          | .ok .endOfInput =>
              adoptInput exchange .endOfInput
              refuseReuse exchange
          | .ok (.data bytes) =>
              if bytes.isEmpty then
                pure ()
              else do
                adoptInput exchange (.received bytes)
                noteFraming exchange
  return outcome

end TransportStd
