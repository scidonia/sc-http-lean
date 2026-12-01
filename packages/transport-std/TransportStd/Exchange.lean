/-
  One HTTP/1.1 exchange over a `Std.Async` TCP client, plain or verified TLS.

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
  call from elsewhere.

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
import Http.Engine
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

/-! ## The exchange -/

/-- One live exchange. The socket, the TLS session, the engine state and the unconsumed actions are
private: a caller advances the exchange through `nextEvent` and inspects the close through
`closeError?`. -/
structure Exchange where
  private mk ::
  private socket : TCP.Socket.Client
  /-- The TLS session of an `https` exchange, `none` for `http`. -/
  private tls : Option Tls.Session
  private config : Config
  /-- The absolute monotonic instant the exchange deadline names, `none` without a deadline. -/
  private deadlineAt : Option Nat
  private state : IO.Ref Http.Engine.State
  private pending : IO.Ref (Array Http.Engine.Action)
  private finished : IO.Ref Bool
  /-- Whether the session's close has run, so it runs once. -/
  private closed : IO.Ref Bool
  /-- Whether the transport's end was reported to the session with `inputEof`. -/
  private inputEnded : IO.Ref Bool
  /-- Why the session's close could not finish, when it could not. -/
  private closeNote : IO.Ref (Option Error)

/-- Why the adapter could not finish closing the TLS session. This is not a response failure: a
response that completed is complete, and the close runs after its outcome is decided. -/
def Exchange.closeError? (exchange : Exchange) : IO (Option Error) :=
  exchange.closeNote.get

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

/-- Adopt one engine transition: remember its state and queue its actions in order. -/
private def adopt (exchange : Exchange) (transition : Http.Engine.Transition) : IO Unit := do
  exchange.state.set transition.state
  exchange.pending.set transition.actions

/-- Feed one input to the engine and queue the actions it emits. -/
private def adoptInput (exchange : Exchange) (input : Http.Engine.Input) : IO Unit := do
  let state ← exchange.state.get
  adopt exchange (Http.Engine.step state input)

/-- Close the session once: queue this side's `close_notify`, send what the close queued, and free
the session. Closing is best effort because the response outcome is already decided when it runs;
a failure is preserved in `closeNote` rather than replacing that outcome. The socket is not
closed: `Std.Async` offers no close, so its handle is finalized. -/
private def closeTransport (exchange : Exchange) : IO Unit := do
  if ← exchange.closed.get then
    pure ()
  else do
    exchange.closed.set true
    match exchange.tls with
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
                  Async.block (TCP.Socket.Client.sendAll exchange.socket #[bytes])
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
        exchange.closeNote.set (← note.get)

/-- End the exchange after a typed transport failure: queued actions are dropped and every later
pull reports that no further increment will arrive, so the failure is reported exactly once. The
TLS session, when there is one, is closed and freed here. -/
private def terminate (exchange : Exchange) : IO Unit := do
  closeTransport exchange
  exchange.pending.set #[]
  exchange.finished.set true

/-- Read the next increment from the exchange's transport. -/
private def readExchange (exchange : Exchange) : IO (Except Error ReadResult) :=
  match exchange.tls with
  | none => receiveRaw exchange.socket exchange.config exchange.deadlineAt
  | some session =>
      readTlsPlaintext exchange.socket session exchange.config exchange.deadlineAt
        exchange.inputEnded 4096

/-- Start one exchange and return it positioned to deliver the response. The request actions from
`Engine.start` are written before this returns; nothing of the response is read yet.

A request the renderer refuses fails before any socket is made. An `https` exchange verifies the
peer through the shared session before the request is written, so an untrusted chain, a hostname
mismatch or a protocol refusal is reported as `Error.tls` and no request byte is sent. -/
def exchange (config : Config) (request : Request) : IO (Except Error Exchange) := do
  let deadlineAt : Option Nat ←
    match config.deadline with
    | none => pure none
    | some duration => do
        let now ← IO.monoMsNow
        pure (some (now + duration.toInt.toNat))
  let scheme := request.url.scheme.toLower
  if scheme != "http" && scheme != "https" then
    return .error (.unsupportedScheme request.url.scheme)
  match portFor scheme request.url with
  | .error error => return .error error
  | .ok port => do
      let start := Http.Engine.start config.limits request
      match start.actions.findSome? (fun action =>
          match action with
          | .fail failure => some failure
          | _ => none) with
      | some failure => return .error (errorOfFailure failure)
      | none => do
          let state ← IO.mkRef start.state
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
                  -- A connect cannot be preempted by a selector; observe the signal at the
                  -- boundary the connect leaves.
                  match ← boundaryStop state deadlineAt config.cancel with
                  | some error => return .error error
                  | none => pure ()
                  let inputEnded ← IO.mkRef false
                  let requestBytes := start.actions.filterMap fun action =>
                    match action with
                    | .writeRequestHead bytes => some bytes
                    | .writeRequestBody bytes =>
                        if bytes.isEmpty then none else some bytes
                    | _ => none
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
                      match ← writeTransport config deadlineAt socket tls state inputEnded
                          requestBytes with
                      | .error error => do
                          match tls with
                          | some session => Tls.Session.free session
                          | none => pure ()
                          return .error error
                      | .ok () => do
                          let pending ← IO.mkRef (#[] : Array Http.Engine.Action)
                          let finished ← IO.mkRef false
                          let closed ← IO.mkRef false
                          let closeNote ← IO.mkRef (none : Option Error)
                          pure (.ok {
                            socket, tls, config, deadlineAt, state, pending, finished,
                            closed, inputEnded, closeNote })

/-- Deliver the next response increment, or `none` once the exchange has completed, failed, or been
stopped by a deadline or cancellation signal.

A typed response-path transport failure is reported once as `.error` and ends the exchange: queued
actions are dropped, the TLS session is freed, and every later call reports `.ok none`. A deadline
or cancellation signal is fed to the engine as `.deadline` or `.cancel`; the engine stops the
exchange and its failure is likewise terminal.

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
            closeTransport exchange
            exchange.finished.set true
            outcome := .ok (some .complete)
            done := true
        | .fail failure =>
            closeTransport exchange
            exchange.finished.set true
            outcome := .error (errorOfFailure failure)
            done := true
        | .writeRequestHead _ | .writeRequestBody _ =>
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
          | .ok (.data bytes) =>
              if bytes.isEmpty then
                pure ()
              else
                adoptInput exchange (.received bytes)
  return outcome

end TransportStd
