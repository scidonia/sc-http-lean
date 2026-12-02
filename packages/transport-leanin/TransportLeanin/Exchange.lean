/-
  One HTTP/1.1 exchange over LeanIn's TCP carrier and, for `https`, the shared TLS session.

  The pure `Http.Engine` owns the exchange state and every wire decision. This module owns the
  effects around it: resolve and connect the URL's authority, write the request actions
  `Engine.start` emits, feed received plaintext bytes to `Engine.step`, and translate the carrier's
  stop and read-bound outcomes into the engine's own `.cancel` and `.deadline` inputs.

  The carrier seam is one `Link`: a read reports data, a clean end, a stop, or an expiry; a write
  sends bytes; a close releases the carrier. Plain HTTP reports the TCP client's end as `.eof`.
  TLS reports `.eof` only for `Tls.Session`'s `close_notify` outcome; a raw transport end is
  handed to `Tls.Session.inputEof` first, and the session's `.truncated` refusal is a typed TLS
  failure rather than an HTTP end of input.

  Every carrier read runs on the caller's `Controls.hooks` and `Controls.clock`, and its bound is
  the caller's relative `Controls.readDeadline` passed to `LeanIn.Net.Tcp.recv?`. The adapter reads
  no clock of its own and measures no total exchange budget: the bound applies to one read.

  The exchange is pulled: `openStream` returns after the response head, and `Stream.read?` delivers
  body chunks and the trailer section in engine order. Completion yields `none`; a typed failure
  replaces every later pull.
-/
import LeanIn.Net.Tcp
import LeanIn.Task.Error
import Tls
import Http.Engine
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.Refinement

namespace TransportLeanin

/-- This package's error channel. -/
abbrev EA := LeanIn.Task.EAsync Error

open Http

/-! ## Small lifts and the carrier seam -/

/-- An `IO` action that this adapter models as infallible. Native calls that can fail return an
`Except` and are handled at their own site instead. -/
private def liftIO {α : Type} (action : IO α) : EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

/-- Run a carrier computation and hand its result back as a value, so a typed `.deadline` can be
classified before it is folded into a read failure. -/
private def captureNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    EA (Except LeanIn.Net.Error α) :=
  ⟨fun k ctx => action.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- A carrier failure's text, without re-classifying it. -/
private def netMessage : LeanIn.Net.Error → String
  | .connect message => message
  | .dns message => message
  | .deadline => "the carrier deadline expired"
  | .busy => "the carrier is already busy with another operation"
  | .closed => "the carrier is closed"
  | .io message => message

/-- A failure of one carrier operation, in the class of that operation. -/
private def netFailure (operation : String) : LeanIn.Net.Error → Error
  | .deadline => .connectFailed s!"{operation}: the deadline expired"
  | .dns message => .resolveFailed message
  | .connect message => .connectFailed message
  | error => .connectFailed s!"{operation}: {netMessage error}"

/-- One carrier observation. `eof` is a clean plaintext end: for TLS it is the peer's
`close_notify`, never a bare transport close. -/
inductive RawRead where
  | data (bytes : ByteArray)
  | eof
  | stopped
  | deadline

/-- The engine input one carrier observation denotes. The approved seam is
`ReadSignal.toEngineInput`; this is the only production mapping from a carrier observation to an
`Http.Engine.Input`, so the pump does not restate the signal-to-input cases. -/
private def RawRead.toEngineInput : RawRead → Http.Engine.Input
  | .data bytes => ReadSignal.toEngineInput (.bytes bytes)
  | .eof => ReadSignal.toEngineInput .peerClosed
  | .stopped => ReadSignal.toEngineInput .cancelled
  | .deadline => ReadSignal.toEngineInput .deadline

/-- The carrier seam the engine pump drives. Each field is a function so every pull asks the
carrier for one more observation; the closure's state is the live socket and, for TLS, the
session. -/
structure Link where
  read : Unit → EA RawRead
  write : ByteArray → EA Unit
  close : Unit → EA Unit

/-! ## TCP operations -/

/-- Connect the URL's authority with the configured connect deadline. The connect is not raced
against the caller's stop token or read bound. -/
private def connectClient (config : Config) (url : Url) (port : UInt16) :
    EA LeanIn.Net.Tcp.Client := do
  match ← captureNet (LeanIn.Net.Tcp.connectHost url.host port config.connectTimeout) with
  | .ok client => pure client
  | .error error => throw (netFailure "connect" error)

/-- One cancelable TCP read on the caller's hooks and clock. A stop reports `.stopped`; an expired
read bound reports `.deadline`; a raw end reports `.eof`. The bound is relative and applies to this
read alone, and the carrier consumes nothing when the stop or the bound wins. -/
private def readTcp (client : LeanIn.Net.Tcp.Client) (controls : Controls) : EA RawRead := do
  match ← captureNet
      (LeanIn.Net.Tcp.recv? client controls.hooks controls.clock controls.stop
        controls.readDeadline) with
  | .ok (some (some bytes)) => pure (.data bytes)
  | .ok (some none) => pure .eof
  | .ok none => pure .stopped
  | .error .deadline => pure .deadline
  | .error error => throw (.receiveFailed (netMessage error))

/-- Send one buffer over the TCP client. -/
private def writeTcp (client : LeanIn.Net.Tcp.Client) (bytes : ByteArray) :
    EA Unit := do
  if bytes.isEmpty then
    pure ()
  else
    match ← captureNet (LeanIn.Net.Tcp.transport.sendAll client #[bytes]) with
    | .ok () => pure ()
    | .error error => throw (.sendFailed (netMessage error))

/-- Release the TCP client. -/
private def closeTcp (client : LeanIn.Net.Tcp.Client) : EA Unit := do
  match ← captureNet (LeanIn.Net.Tcp.transport.close client) with
  | .ok () => pure ()
  | .error error => throw (.cleanupFailed (netMessage error))

/-- A release failure's own text, without its class prefix, so it is reported beside the failure
that caused the release instead of reading as two nested cleanup failures. -/
private def cleanupDetail : Error → String
  | .cleanupFailed detail => detail
  | error => toString error

/-- Release the TCP client, returning the failure as a value instead of raising it, so a caller
that has already failed can report both that failure and this release. -/
private def tryCloseTcp (client : LeanIn.Net.Tcp.Client) : EA (Option Error) := do
  try
    closeTcp client
    pure none
  catch error => pure (some error)

/-- The failure to report when releasing the carrier fails while another failure is being
reported: the original failure and the release failure are both named. -/
private def releaseFailure (primary cleanup : Error) : Error :=
  .cleanupFailed s!"{toString primary}; releasing the carrier failed: {cleanupDetail cleanup}"

/-! ## The plain carrier -/

/-- A plain HTTP carrier over the connected TCP client. The close is idempotent here, because both
an explicit `Stream.close` and the release after a typed failure can reach it. -/
private def plainLink (client : LeanIn.Net.Tcp.Client) (controls : Controls) : IO Link := do
  let closed ← IO.mkRef false
  let link : Link :=
    { read := fun () => readTcp client controls
      write := fun bytes => writeTcp client bytes
      close := fun () => do
        unless ← liftIO closed.get do
          closeTcp client
          liftIO (closed.set true) }
  return link

/-! ## The TLS carrier -/

/-- The session's plaintext read bound. `Tls.Session.read` applies its own ceiling; this keeps the
requested chunk within the configured read geometry. -/
private def tlsReadBound (config : Config) : Nat :=
  config.recvChunkSize.toNat

/-- Drain every ciphertext array the session wants sent, in order. -/
private partial def drainOutput (session : Tls.Session) (client : LeanIn.Net.Tcp.Client)
    (fuel : Nat) : EA Unit := do
  if fuel = 0 then
    throw (.sendFailed "the TLS session kept producing ciphertext")
  else
    let bytes ← liftIO (Tls.Session.takeOutput session)
    if bytes.isEmpty then
      pure ()
    else do
      writeTcp client bytes
      drainOutput session client (fuel - 1)

/-- Report the transport's end to the session, once, after every received byte was fed. -/
private def notifyInputEof (session : Tls.Session) (ended : IO.Ref Bool) : IO Unit := do
  unless ← ended.get do
    ended.set true
    Tls.Session.inputEof session

/-- One non-blocking handshake step, with its queued output drained after every call. A raw end
is reported to the session and the step is retried, so the session classifies a truncation
instead of this adapter inventing an end of input. -/
private partial def handshakeLoop (session : Tls.Session) (client : LeanIn.Net.Tcp.Client)
    (controls : Controls) (ended : IO.Ref Bool) (fuel : Nat) : EA Unit := do
  if fuel = 0 then
    throw (.tlsFailed .handshake)
  else
    match ← liftIO (Tls.Session.handshake session) with
    | .error error => throw (.tlsFailed error)
    | .ok step =>
        drainOutput session client fuel
        match step with
        | .complete => pure ()
        | .wantOutput => handshakeLoop session client controls ended (fuel - 1)
        | .wantInput =>
            match ← readTcp client controls with
            | .data bytes =>
                match ← liftIO (Tls.Session.feed session bytes) with
                | .error error => throw (.tlsFailed error)
                | .ok () => handshakeLoop session client controls ended (fuel - 1)
            | .eof =>
                liftIO (notifyInputEof session ended)
                handshakeLoop session client controls ended (fuel - 1)
            | .stopped => throw (.protocolFailed .cancelled)
            | .deadline => throw (.protocolFailed .deadlineExpired)

/-- Read plaintext through the session. `eof` is the peer's `close_notify`; a transport end is fed
to `inputEof` and the session's answer is what this reports, so `.truncated` never becomes an HTTP
end of input. -/
private partial def tlsRead (session : Tls.Session) (client : LeanIn.Net.Tcp.Client)
    (config : Config) (controls : Controls) (ended : IO.Ref Bool)
    (fuel : Nat) : EA RawRead := do
  if fuel = 0 then
    throw (.receiveFailed "the TLS session kept asking for input without producing plaintext")
  else
    drainOutput session client fuel
    match ← liftIO (Tls.Session.read session (tlsReadBound config)) with
    | .error error => throw (.tlsFailed error)
    | .ok (.data bytes) => pure (.data bytes)
    | .ok .eof => pure .eof
    | .ok .wantWrite => tlsRead session client config controls ended (fuel - 1)
    | .ok .wantRead =>
        match ← readTcp client controls with
        | .data bytes =>
            match ← liftIO (Tls.Session.feed session bytes) with
            | .error error => throw (.tlsFailed error)
            | .ok () => tlsRead session client config controls ended (fuel - 1)
        | .eof =>
            liftIO (notifyInputEof session ended)
            tlsRead session client config controls ended (fuel - 1)
        | .stopped => pure .stopped
        | .deadline => pure .deadline

/-- Write plaintext through the session, resuming at the accepted byte count and draining the
session's output after every step.

The `.wantRead` branch is defensive with the pinned session: renegotiation is disabled, a TLS 1.3
KeyUpdate is processed on a read, and the bridge maps a terminal write failure to a session error,
so no peer input reaches a `.wantRead` write today and no fixture exercises the branch. It stays
so that a session which does ask for input during a write is still classified correctly. -/
private partial def tlsWrite (session : Tls.Session) (client : LeanIn.Net.Tcp.Client)
    (controls : Controls) (ended : IO.Ref Bool) (plaintext : ByteArray)
    (offset : Nat) (fuel : Nat) : EA Unit := do
  if offset >= plaintext.size then
    drainOutput session client fuel
  else if fuel = 0 then
    throw (.sendFailed "the TLS session kept refusing the payload")
  else
    match ← liftIO (Tls.Session.write session plaintext (USize.ofNat offset)) with
    | .error error => throw (.tlsFailed error)
    | .ok (.written count) =>
        drainOutput session client fuel
        let accepted := count.toNat
        if accepted = 0 then
          throw (.sendFailed "the TLS session accepted no payload byte")
        else
          tlsWrite session client controls ended plaintext
            (offset + accepted) (fuel - 1)
    | .ok .wantWrite =>
        drainOutput session client fuel
        tlsWrite session client controls ended plaintext offset (fuel - 1)
    | .ok .wantRead =>
        match ← readTcp client controls with
        | .data bytes =>
            match ← liftIO (Tls.Session.feed session bytes) with
            | .error error => throw (.tlsFailed error)
            | .ok () =>
                tlsWrite session client controls ended plaintext offset (fuel - 1)
        | .eof =>
            liftIO (notifyInputEof session ended)
            tlsWrite session client controls ended plaintext offset (fuel - 1)
        | .stopped => throw (.protocolFailed .cancelled)
        | .deadline => throw (.protocolFailed .deadlineExpired)

/-- Start this side's close, send its queued output, and release the session.

The close notice is best effort: once the response is complete, a peer that has already closed its
side cannot accept another record, and that is not a response failure. Releasing the session is
separate from closing the socket: once `Tls.Session.free` has run, a retried close skips the
shutdown and the output drain, because a freed session cannot accept another of either. -/
private def releaseTls (session : Tls.Session) (client : LeanIn.Net.Tcp.Client)
    (fuel : Nat) : EA Unit := do
  match ← liftIO (Tls.Session.shutdown session) with
  | .error _ => pure ()
  | .ok () =>
      try drainOutput session client fuel catch _ => pure ()
  liftIO (Tls.Session.free session)

/-- Upgrade the connected TCP client to a verified TLS session and return the TLS carrier. A
refused chain or name, an unsupported protocol, a truncation, and every other typed failure while
the session is established are reported as they occurred; no field in this adapter can disable
verification. Every failure path here releases the connected client, and a release that itself
fails is reported as `cleanupFailed` naming both failures. -/
private def tlsLink (client : LeanIn.Net.Tcp.Client) (config : Config) (url : Url)
    (controls : Controls) : EA Link := do
  let ended ← liftIO (IO.mkRef false)
  let session ←
    match ← liftIO (Tls.Session.new {
        host := url.host
        caFile := config.caFile
        alpn := config.tlsAlpn }) with
    | .error error =>
        match ← tryCloseTcp client with
        | none => throw (.tlsFailed error)
        | some cleanup => throw (releaseFailure (.tlsFailed error) cleanup)
    | .ok session => pure session
  let closed ← liftIO (IO.mkRef false)
  let sessionReleased ← liftIO (IO.mkRef false)
  try
    handshakeLoop session client controls ended 1048576
    let selected ← liftIO (Tls.Session.negotiatedAlpn session)
    match selected with
    | none => pure ()
    | some protocol =>
        if protocol == "http/1.1" then pure ()
        else throw (.unsupportedAlpn protocol)
    let link : Link :=
      { read := fun () => tlsRead session client config controls ended 1048576
        write := fun bytes =>
          tlsWrite session client controls ended bytes 0 1048576
        close := fun () => do
          unless ← liftIO closed.get do
            unless ← liftIO sessionReleased.get do
              releaseTls session client 1048576
              liftIO (sessionReleased.set true)
            closeTcp client
            liftIO (closed.set true) }
    pure link
  catch error =>
    liftIO (Tls.Session.free session)
    match ← tryCloseTcp client with
    | none => throw error
    | some cleanup => throw (releaseFailure error cleanup)

/-! ## The stream -/

/-- A live response stream. `response` is the final head, available before any body byte;
`Stream.read?` delivers body chunks and the trailer section in engine order, then `none`. -/
structure Stream where
  private mk ::
  /-- The final response head. -/
  response : Http.StreamResponse
  private link : Link
  private engine : IO.Ref Http.Engine.State
  private pending : IO.Ref (Array Http.Engine.Action)
  private terminal : IO.Ref Bool
  private closed : IO.Ref Bool

/-- Remember one engine transition: its successor state and the actions the carrier must perform
in order. -/
private def Stream.adopt (stream : Stream) (transition : Http.Engine.Transition) : IO Unit := do
  stream.engine.set transition.state
  stream.pending.set transition.actions

/-- After a terminal failure, the caller receives the primary error. A failed best-effort
cleanup leaves `Stream.close` able to retry and report the release failure. -/
private def Stream.releaseQuietly (stream : Stream) : EA Unit := do
  if ← liftIO stream.closed.get then
    pure ()
  else
    try
      stream.link.close ()
      liftIO (stream.closed.set true)
    catch _ => pure ()

/-- Mark the exchange terminal before releasing it, so no later pull re-enters the engine. -/
private def Stream.terminate (stream : Stream) : EA Unit := do
  liftIO (stream.terminal.set true)
  if ← liftIO stream.closed.get then
    pure ()
  else do
    stream.link.close ()
    liftIO (stream.closed.set true)

/-- Release the carrier and stop delivering pieces. Idempotent. -/
def Stream.close (stream : Stream) : EA Unit := do
  if ← liftIO stream.closed.get then
    pure ()
  else do
    liftIO (stream.terminal.set true)
    stream.link.close ()
    liftIO (stream.closed.set true)

/-- One pull, after the head. A response head here is an engine invariant violation, reported
loudly rather than ignored. -/
private partial def Stream.pull (stream : Stream) :
    EA (Option Http.StreamPiece) := do
  if ← liftIO stream.terminal.get then
    pure none
  else
    let pending ← liftIO stream.pending.get
    match pending[0]? with
    | some action =>
        liftIO (stream.pending.set (pending.extract 1 pending.size))
        match action with
        | .bodyChunk bytes =>
            if bytes.isEmpty then Stream.pull stream else pure (some (.data bytes))
        | .trailers fields => pure (some (.trailers fields))
        | .complete =>
            stream.terminate
            pure none
        | .fail failure =>
            liftIO (stream.terminal.set true)
            stream.releaseQuietly
            throw (.protocolFailed failure)
        | .responseHead _ =>
            liftIO (stream.terminal.set true)
            stream.releaseQuietly
            throw (.receiveFailed "the engine delivered a second response head")
        | .writeRequestHead bytes | .writeRequestBody bytes =>
            stream.link.write bytes
            Stream.pull stream
    | none =>
        let state ← liftIO stream.engine.get
        let observation ← stream.link.read ()
        liftIO (stream.adopt (Http.Engine.step state observation.toEngineInput))
        Stream.pull stream

/-- Deliver the next response piece: one body chunk, the trailer section, or `none` after
completion. The head is already on `response`. A typed failure replaces every later pull. -/
def Stream.read? (stream : Stream) : EA (Option Http.StreamPiece) := do
  try
    Stream.pull stream
  catch error =>
    liftIO (stream.terminal.set true)
    stream.releaseQuietly
    throw error

/-! ## Opening the exchange -/

/-- The port the URL names, or the scheme's default, or why it cannot be used. -/
private def portFor (url : Url) (fallback : Nat) : Except Error UInt16 :=
  if url.host.isEmpty then
    .error (.invalidUrl "the URL has no host")
  else
    let port := url.port.getD fallback
    if port = 0 || port > 65535 then
      .error (.invalidUrl s!"port {port} is outside 1..65535")
    else
      .ok (UInt16.ofNat port)

/-- The request actions `Engine.start` emits, with an empty body write omitted. A render refusal
is returned before any socket is made. -/
private def requestBytes (start : Http.Engine.Transition) : Except Error (Array ByteArray) :=
  match start.actions.findSome? (fun action =>
      match action with
      | .fail failure => some failure
      | _ => none) with
  | some failure => .error (.protocolFailed failure)
  | none =>
      .ok (start.actions.filterMap fun action =>
        match action with
        | .writeRequestHead bytes => some bytes
        | .writeRequestBody bytes => if bytes.isEmpty then none else some bytes
        | _ => none)

/-- Pump the engine until the final response head arrives. A head is delivered before any body
bytes, so the returned stream is positioned at the first piece after it. -/
private partial def takeResponseHead (stream : Stream) : EA Stream := do
  let pending ← liftIO stream.pending.get
  match pending[0]? with
  | some action =>
      liftIO (stream.pending.set (pending.extract 1 pending.size))
      match action with
      | .responseHead head =>
          pure { stream with response := {
            version := head.version, status := head.status, headers := head.headers } }
      | .fail failure =>
          liftIO (stream.terminal.set true)
          stream.releaseQuietly
          throw (.protocolFailed failure)
      | .writeRequestHead bytes | .writeRequestBody bytes =>
          stream.link.write bytes
          takeResponseHead stream
      | _ =>
          liftIO (stream.terminal.set true)
          stream.releaseQuietly
          throw (.receiveFailed "the engine delivered body pieces before a response head")
  | none =>
      let state ← liftIO stream.engine.get
      let observation ← stream.link.read ()
      liftIO (stream.adopt (Http.Engine.step state observation.toEngineInput))
      takeResponseHead stream

/-- Carry one request and return the live stream positioned after the response head.

`http` runs over `LeanIn.Net.Tcp.Client`; `https` runs the same carrier through a
`Tls.Session`, whose chain and peer-name verification cannot be disabled. The caller's hooks,
clock, stop token, and relative read bound reach every carrier read through `Controls`. In the
response pump, stop and deadline map through `ReadSignal.toEngineInput`; a stop or deadline
observed while reading for the TLS handshake or a TLS write is reported directly as
`.protocolFailed .cancelled` or `.protocolFailed .deadlineExpired`. The TCP connect is not raced
against either signal, and neither is a plain request write or the transport write of TLS
ciphertext. A TLS request write can still need more protocol input, and that carrier read runs on
the caller's `Controls`, so a stop or an expired bound can end that read while the write is in
progress. A raw TCP end is not an HTTP end for TLS, because the session decides whether the
stream closed cleanly or was truncated. -/
def openStream (config : Config) (request : Request) (controls : Controls) :
    EA Stream := do
  let scheme := request.url.scheme.toLower
  let (port, secure) ←
    match scheme with
    | "http" =>
        match portFor request.url 80 with
        | .error error => throw error
        | .ok port => pure (port, false)
    | "https" =>
        match portFor request.url 443 with
        | .error error => throw error
        | .ok port => pure (port, true)
    | other => throw (.unsupportedScheme other)
  if secure && config.recvChunkSize == 0 then
    throw .invalidRecvChunkSize
  let start := Http.Engine.start config.limits request
  let bytes ← match requestBytes start with
    | .error error => throw error
    | .ok bytes => pure bytes
  let client ← connectClient config request.url port
  let link ←
    if secure then
      tlsLink client config request.url controls
    else
      liftIO (plainLink client controls)
  try
    bytes.forM fun chunk => link.write chunk
    let engine ← liftIO (IO.mkRef start.state)
    let pending ← liftIO (IO.mkRef (#[] : Array Http.Engine.Action))
    let terminal ← liftIO (IO.mkRef false)
    let closed ← liftIO (IO.mkRef false)
    let placeholder : Http.StreamResponse :=
      { version := Version.http11, status := { code := 0 }, headers := #[] }
    takeResponseHead
      { response := placeholder, link, engine, pending, terminal, closed }
  catch error =>
    let cleanup? ← try
        link.close ()
        pure none
      catch cleanup => pure (some cleanup)
    match cleanup? with
    | none => throw error
    | some cleanup => throw (releaseFailure error cleanup)

end TransportLeanin
