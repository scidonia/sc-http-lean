/-
  The RFC 6455 client over one taken-over `TransportLeanin` carrier.

  The upgrade is an ordinary HTTP exchange: the request carries `Upgrade: websocket`, the
  transport renders the generated `Connection: Upgrade`, and only a `101` whose accept, upgrade,
  and connection fields validate is accepted. `Stream.takeover?` then transfers the open carrier
  with the exact bytes already read after the head, which are this client's first frame input.

  Every read and write after the handoff is the `Takeover`'s, so the caller's `Controls` still
  own the read's stop token and relative bound. Frames are decoded by the shared
  `Http.WebSocket` codec, and the pure message layer is `Http.WebSocket.Message`: input
  accumulation, fragmentation sequencing, the message and fragment bounds — the latter also
  bounding empty fragments — judged from each frame's header before its payload is decoded or
  even awaited, UTF-8 validation over the joined text, and the reassembly that completes a
  message. This module owns the carrier-facing part: ping-to-pong, the one-read admission, the
  close handshake, and the transport and protocol error channel.

  The module also exposes test-only seams, which are not supported public API and which no
  production path may call: `WebSocketLeanin.InternalTesting.clientFromTakeover` builds a client
  over a supplied `Takeover` after the same initialization `connect` performs, and
  `WebSocketLeanin.InternalTesting.finalizeUpgradeFailure` reports an upgrade refusal through the
  same finalizer `connect` uses, for a supplied `Stream`. A check uses them to drive the frame
  layer over a carrier it built, and to drive the refusal path with a stream whose close fails.
-/
import Http.Value
import Http.WebSocket.Frame
import Http.WebSocket.Handshake
import Http.WebSocket.Message
import LeanIn.Net.WebSocket.Crypto
import Std.Sync.Mutex
import TransportLeanin
import WebSocketLeanin.Config
import WebSocketLeanin.Error

namespace WebSocketLeanin

open Http

/-- This package's carved error channel. -/
abbrev EA := LeanIn.Task.EAsync Error

/-- One application message or close observation, from the shared pure message layer. A close's
`code` is the peer's wire code when it sent one. -/
abbrev Message := Http.WebSocket.Message

private structure State where
  /-- Bytes already read from the carrier that do not yet form one complete frame. -/
  pending : Http.WebSocket.Message.Pending := {}
  /-- A receive owns the admission bit. -/
  reading : Bool := false
  /-- The frame layer ended: this side has closed, the carrier has ended, or a failure ended the
  client. A failed carrier release still leaves this set, so no later read or write resumes
  protocol processing. -/
  ended : Bool := false
  /-- The carrier's release completed; a later `close` is a no-op. A failed release leaves this
  unset, so a later `close` retries it even though the frame layer has ended. -/
  closed : Bool := false
  /-- The peer's close frame was observed. -/
  peerClosed : Bool := false
  /-- The fragmented message being collected, if one is. -/
  reassembly : Http.WebSocket.Message.Reassembly := {}

/-- A WebSocket client over one taken-over HTTP carrier. -/
structure Client where
  private mk ::
  private takeover : TransportLeanin.Takeover
  private state : Std.Mutex State
  /-- The message byte and fragment-count bounds. -/
  private bounds : Http.WebSocket.Message.Bounds

/-! ## Small lifts and state transitions -/

private def liftIO {α : Type} (action : IO α) : EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

/-- Run one carrier operation and keep its own typed constructor below `.transport`. -/
private def liftTransport {α : Type} (action : TransportLeanin.EA α) : EA α :=
  ⟨fun k ctx => action.step (fun result ctx' => k (match result with
    | .ok value => .ok value
    | .error cause => .error (.transport cause)) ctx') ctx⟩

private def readState (client : Client) : IO State := client.state.atomically do
  return (← get)

/-- Consume exactly `count` octets of the leading frame from the pending queue. The queue's own
`consume` advances past them and compacts amortized, so consuming a frame never copies the
unconsumed tail. -/
private def consumePending (client : Client) (count : Nat) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with pending := state.pending.consume count }

private def appendPending (client : Client) (bytes : ByteArray) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with pending := state.pending.append bytes }

/-- Replace the fragmented-message state the shared message layer returned. -/
private def setReassembly (client : Client)
    (reassembly : Http.WebSocket.Message.Reassembly) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with reassembly }

/-- Record that the frame layer ended: this side closed, the carrier ended, or a failure ended
the client. -/
private def markEnded (client : Client) (peer : Bool) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with ended := true, peerClosed := state.peerClosed || peer }

/-- Record that the carrier's release completed. -/
private def markClosed (client : Client) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with ended := true, closed := true }

private def markFailed (client : Client) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with ended := true, reassembly := {} }

private def admitRead (client : Client) : IO (Except Error Bool) :=
  client.state.atomically do
    let state ← get
    if state.ended then
      return .ok false
    if state.reading then
      return .error .busy
    set { state with reading := true }
    return .ok true

private def releaseRead (client : Client) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with reading := false }

/-- Release the taken-over carrier, recording success. A release failure is returned as a value
so the caller can report it beside the failure that ended the operation; a transport failure
thrown by the release is returned the same way. The carrier's own close is retryable, so a
second `close` may reserve the release again. -/
private def releaseCarrier (client : Client) : EA (Option TransportLeanin.Error) := do
  let outcome ←
    try
      liftTransport (TransportLeanin.Takeover.close client.takeover)
    catch error =>
      pure (some (match error with
        | .transport cause => cause
        | other => .cleanupFailed (Error.toString other)))
  match outcome with
  | some cleanup => pure (some cleanup)
  | none => do
      liftIO (markClosed client)
      pure none

/-- The failure to report: `error` alone, or both causes when releasing the carrier also failed. -/
private def withCleanup (error : Error) (cleanup : Option TransportLeanin.Error) : Error :=
  match cleanup with
  | some cause => .cleanupFailed error cause
  | none => error

/-- Mark the client failed, release its carrier, and report the failure together with a failed
release rather than replacing either cause. -/
private def failWith {α : Type} (client : Client) (error : Error) : EA α := do
  liftIO (markFailed client)
  let cleanup ← releaseCarrier client
  throw (withCleanup error cleanup)

private def failProtocol {α : Type} (client : Client) (message : String) : EA α :=
  failWith client (.protocol message)

/-! ## Sending one client frame -/

private def describeFrameError : Http.WebSocket.FrameError → String
  | error => reprStr error

private def sendFrame (client : Client) (frame : Http.WebSocket.Frame) : EA Unit := do
  let state ← liftIO (readState client)
  if state.ended then
    throw (.transport (.receiveFailed "the websocket client is closed"))
  let mask ← liftIO (IO.getRandomBytes 4)
  let bytes ←
    match Http.WebSocket.encode mask frame with
    | .error error => failWith client (.protocol (describeFrameError error))
    | .ok bytes => pure bytes
  try
    liftTransport (TransportLeanin.Takeover.write client.takeover bytes)
  catch error =>
    liftIO (markFailed client)
    let cleanup ← releaseCarrier client
    throw (withCleanup error cleanup)

/-- Map the shared message layer's refusal onto this client's error channel. A protocol refusal
ends the carrier like any other protocol failure; a bound refusal stays a terminal bound failure
rather than becoming a protocol one. -/
private def failRefusal {α : Type} (client : Client)
    (refusal : Http.WebSocket.Message.Refusal) : EA α :=
  match refusal with
  | .protocol message => failProtocol client message
  | .messageLimit bound => failWith client (.messageLimit bound)
  | .fragmentLimit bound => failWith client (.fragmentLimit bound)

/-! ## Receiving and reassembly -/

mutual

/-- Read one complete frame's worth of input, or return the message it completes.

The leading header is validated first and the announced data length and fragment count are
measured against what the message still allows — the configured message bound and frame count for
a new message, less what a fragmented message already holds — so an oversized or over-counted
frame is refused from its header, before the payload is decoded or even awaited. A frame that
breaks the message sequence stays a protocol failure rather than becoming a bound failure. -/
private partial def pump (client : Client) : EA (Option Message) := do
  let state ← liftIO (readState client)
  if state.ended then
    return none
  match state.pending.announcement? with
  | .error error => failProtocol client (describeFrameError error)
  | .ok (some header) => do
      match Http.WebSocket.Message.sequenceRefusal? state.reassembly header.opcode with
      | some message => failProtocol client message
      | none =>
          match Http.WebSocket.Message.boundRefusal? client.bounds state.reassembly header with
          | some refusal => failRefusal client refusal
          | none => pure ()
  | .ok none => pure ()
  match state.pending.readyFrame? with
  | none => readMore client
  | some bytes =>
      match Http.WebSocket.decode bytes with
      | .error error => failProtocol client (describeFrameError error)
      | .ok (.complete frame _) => do
          liftIO (consumePending client bytes.size)
          handleFrame client state frame
      | .ok .incomplete => readMore client

/-- One carrier read. A clean end with no partial frame and no fragmented message closes the
carrier and reports end of stream; an end inside either is a typed transport failure. -/
private partial def readMore (client : Client) : EA (Option Message) := do
  let observed ←
    try
      liftTransport (TransportLeanin.Takeover.read? client.takeover)
    catch error =>
      liftIO (markFailed client)
      let cleanup ← releaseCarrier client
      throw (withCleanup error cleanup)
  match observed with
  | some bytes => do
      liftIO (appendPending client bytes)
      pump client
  | none => do
      let state ← liftIO (readState client)
      if state.reassembly.fragmented.isSome || state.pending.bytes > 0 then
        failWith client (.transport (.receiveFailed "the carrier ended inside a message"))
      else do
        liftIO (markEnded client false)
        match ← releaseCarrier client with
        | some cause => throw (.transport cause)
        | none => pure none

private partial def handleFrame (client : Client) (state : State)
    (frame : Http.WebSocket.Frame) : EA (Option Message) := do
  match frame.opcode with
  | .ping =>
      sendFrame client { fin := true, opcode := .pong, payload := frame.payload }
      pump client
  | .pong => pump client
  | .close =>
      match Http.WebSocket.closeInfo frame with
      | .error error => failProtocol client (describeFrameError error)
      | .ok info => do
          -- Echo the close with no status: a received code such as 1010 is not a client-sendable
          -- wire code, and RFC 6455 accepts a close frame without a payload.
          sendFrame client { fin := true, opcode := .close, payload := ByteArray.empty }
          liftIO (markEnded client true)
          match ← releaseCarrier client with
          | some cause => throw (.transport cause)
          | none => pure (some (.close info.code info.reason))
  | .text | .binary | .continuation =>
      match Http.WebSocket.Message.step client.bounds state.reassembly frame with
      | .error refusal => failRefusal client refusal
      | .ok (reassembly, message?) => do
          liftIO (setReassembly client reassembly)
          match message? with
          | some message => pure (some message)
          | none => pump client

end

/-! ## Closing -/

mutual

/-- Wait for the peer's answering close frame after this side has written its own. A data frame
that arrives while the connection is ending is not delivered, but it is validated as one received
normally — text is retained by fragment and its joined payload checked as UTF-8 — and still counts
against the same message and fragment bounds; a ping is still answered. Any malformed frame is a
protocol failure, and a missing close (end of carrier, transport failure, or expired bound) is
typed after the carrier is released. A frame's header is validated, and a data frame's announced
length and fragment count are measured against the accumulated message, before the payload is
decoded, so an over-counted or oversized frame is refused from its header rather than after a
copy, and a fragmented message's accounting resets once a completed message validates. -/
private partial def awaitClose (client : Client) : EA Unit := do
  let state ← liftIO (readState client)
  if state.ended then
    pure ()
  else do
    match state.pending.announcement? with
    | .error error => failProtocol client (describeFrameError error)
    | .ok (some header) => do
        if !header.opcode.isControl then
          match Http.WebSocket.Message.sequenceRefusal? state.reassembly header.opcode with
          | some message => failProtocol client message
          | none =>
              match Http.WebSocket.Message.boundRefusal? client.bounds state.reassembly header with
              | some refusal => failRefusal client refusal
              | none => pure ()
        else pure ()
    | .ok none => pure ()
    match state.pending.readyFrame? with
    | none => readMoreClose client
    | some bytes =>
        match Http.WebSocket.decode bytes with
        | .error error => failProtocol client (describeFrameError error)
        | .ok (.complete frame _) => do
            liftIO (consumePending client bytes.size)
            match frame.opcode with
            | .close =>
                match Http.WebSocket.closeInfo frame with
                | .error error => failProtocol client (describeFrameError error)
                | .ok _ => do
                    liftIO (markEnded client true)
                    match ← releaseCarrier client with
                    | some cause => throw (.transport cause)
                    | none => pure ()
            | .ping => do
                sendFrame client { fin := true, opcode := .pong, payload := frame.payload }
                awaitClose client
            | .pong => awaitClose client
            | .text | .binary | .continuation =>
                match Http.WebSocket.Message.advance client.bounds state.reassembly frame with
                | .error refusal => failRefusal client refusal
                | .ok reassembly => do
                    liftIO (setReassembly client reassembly)
                    awaitClose client
        | .ok .incomplete => readMoreClose client

/-- One carrier read while waiting for the peer's close. End of carrier before the close frame is
a typed protocol failure, because the handshake the caller asked for did not complete. -/
private partial def readMoreClose (client : Client) : EA Unit := do
  let observed ←
    try
      liftTransport (TransportLeanin.Takeover.read? client.takeover)
    catch error =>
      liftIO (markFailed client)
      let cleanup ← releaseCarrier client
      throw (withCleanup error cleanup)
  match observed with
  | some bytes => do
      liftIO (appendPending client bytes)
      awaitClose client
  | none => failProtocol client "the carrier ended without the peer's close frame"

end

/-! ## The public client -/

private def describeHandshakeError : Http.WebSocket.Handshake.HandshakeError → String
  | error => reprStr error

private def transportUrl? (url : Url) : Except String Url :=
  match url.scheme.toLower with
  | "ws" => .ok { url with scheme := "http" }
  | "wss" => .ok { url with scheme := "https" }
  | other => .error s!"unsupported websocket scheme: {other}"

private def upgradeHeaders? (key : String) (protocol : Option String) :
    Except String (Array Header) := do
  let upgrade ←
    match Header.of? "Upgrade" "websocket" with
    | .ok header => pure header
    | .error error => throw s!"invalid Upgrade header: {reprStr error}"
  let connection ←
    match Header.of? "Sec-WebSocket-Key" key with
    | .ok header => pure header
    | .error error => throw s!"invalid Sec-WebSocket-Key header: {reprStr error}"
  let version ←
    match Header.of? "Sec-WebSocket-Version" "13" with
    | .ok header => pure header
    | .error error => throw s!"invalid Sec-WebSocket-Version header: {reprStr error}"
  let mut headers := #[upgrade, connection, version]
  match protocol with
  | some selected =>
      let header ←
        match Header.of? "Sec-WebSocket-Protocol" selected with
        | .ok header => pure header
        | .error error => throw s!"invalid Sec-WebSocket-Protocol header: {reprStr error}"
      headers := headers.push header
  | none => pure ()
  return headers

/-- Release a stream's carrier, returning a release failure as a value so it can be reported
beside the protocol failure that ended the upgrade. A transport failure thrown by the release is
returned the same way. -/
private def releaseStream (stream : TransportLeanin.Stream) :
    EA (Option TransportLeanin.Error) := do
  try
    liftTransport (TransportLeanin.Stream.close stream)
    pure none
  catch error =>
    pure (some (match error with
      | .transport cause => cause
      | other => .cleanupFailed (Error.toString other)))

/-- Release a stream that will not be handed over and report `error` beside any release failure,
keeping both causes. Every upgrade refusal after the stream exists ends here, so one release path
decides what a refusal reports. -/
private def failUpgrade {α : Type} (stream : TransportLeanin.Stream) (error : Error) : EA α := do
  let cleanup ← releaseStream stream
  throw (withCleanup error cleanup)

/-- Build a client over a taken-over carrier: its prefetched bytes are the initial pending input,
and the configured message and fragment limits apply. This is the one construction path `connect`
and the test seam share. -/
private def fromTakeover (takeover : TransportLeanin.Takeover) (config : Config) : EA Client := do
  let pending : Http.WebSocket.Message.Pending :=
    if takeover.prefetched.isEmpty then {}
    else
      { chunks := #[takeover.prefetched],
        bytes := takeover.prefetched.size }
  let state ← liftIO (Std.Mutex.new ({ pending } : State))
  let bounds : Http.WebSocket.Message.Bounds :=
    { maxMessageBytes := config.maxMessageBytes,
      maxMessageFragments := config.maxMessageFragments }
  pure ⟨takeover, state, bounds⟩

/-- Connect to `url`, complete a validated upgrade, and take over its carrier.

`url` must name `ws` or `wss`; those map to the carrier's `http` and verified `https`. The
handshake key is 16 random octets encoded with the shared base64; the caller's subprotocol, when
present, is offered and must be echoed exactly. A failed status or field validation, and a
response that does not hand over its carrier, release the carrier before the typed protocol error
is reported. -/
def connect (config : Config) (url : String) (controls : TransportLeanin.Controls) :
    EA Client := do
  let parsed ←
    match Url.parse? url with
    | some parsed => pure parsed
    | none => throw (.protocol s!"invalid websocket URL: {url}")
  let transportUrl ←
    match transportUrl? parsed with
    | .ok transportUrl => pure transportUrl
    | .error message => throw (.protocol message)
  let nonce ← liftIO (IO.getRandomBytes 16)
  let key := LeanIn.Net.WebSocket.Crypto.base64 nonce
  let headers ←
    match upgradeHeaders? key config.subprotocol with
    | .ok headers => pure headers
    | .error message => throw (.protocol message)
  let request : Request := { method := .get, url := transportUrl, headers }
  let stream ← liftTransport (TransportLeanin.openStream config.transport request controls)
  let response : Response := {
    version := stream.response.version,
    status := stream.response.status,
    headers := stream.response.headers }
  match Http.WebSocket.Handshake.validateResponse key config.subprotocol response with
  | .error error =>
      failUpgrade stream (.protocol (describeHandshakeError error))
  | .ok () => pure ()
  match ← liftTransport (TransportLeanin.Stream.takeover? stream) with
  | some takeover => fromTakeover takeover config
  | none =>
      failUpgrade stream (.protocol "the upgrade response did not hand over its carrier")

/-- Send one text message as a single masked text frame. -/
def sendText (client : Client) (value : String) : EA Unit :=
  sendFrame client { fin := true, opcode := .text, payload := value.toUTF8 }

/-- Send one binary message as a single masked binary frame, byte for byte. -/
def sendBinary (client : Client) (value : ByteArray) : EA Unit :=
  sendFrame client { fin := true, opcode := .binary, payload := value }

/-- Receive one message, answering a ping with a pong and sequencing fragments under the bound.

`none` means the carrier has ended or the client has already closed; a closed client does not
re-enter the admission. A second concurrent receive is `.busy` and leaves the carrier to the
first. A protocol, bound, or transport failure closes the carrier and is reported once. -/
def receive? (client : Client) : EA (Option Message) := do
  match ← liftIO (admitRead client) with
  | .error .busy => throw .busy
  | .error error => throw error
  | .ok false => pure none
  | .ok true =>
      try
        let message ← pump client
        liftIO (releaseRead client)
        pure message
      catch error =>
        liftIO (releaseRead client)
        throw error

/-- Close the client: send a close frame, await the peer's answering close frame under the
caller's controls, and release the carrier. The wait is the ordinary cancelable carrier read, so
a set stop and an expired relative bound are typed and release the carrier. A peer that ends the
carrier without a close frame is a typed protocol failure. Idempotent once the carrier is
released, and a no-op after the peer's close frame has already released it; a peer-initiated close
is echoed exactly once by `receive?`, never again here. A failed carrier release is reported as a
typed transport failure and leaves the close retryable: the client stays non-resumable, and a
later `close` retries only the release. A reason without a code, a code outside the client-sendable
wire set, and a reason over the control-frame size are protocol refusals. -/
def close (client : Client) (code : Option Nat := some 1000) (reason : String := "") :
    EA Unit := do
  let state ← liftIO (readState client)
  if state.closed then
    pure ()
  else if state.ended then do
    -- The handshake already ended and its release failed; retry only the release.
    match ← releaseCarrier client with
    | some cause => throw (.transport cause)
    | none => pure ()
  else
    match ← liftIO (admitRead client) with
    | .error .busy => throw .busy
    | .error error => throw error
    | .ok false => pure ()
    | .ok true =>
        try
          let frame ←
            match Http.WebSocket.closeFrame code reason with
            | .ok frame => pure frame
            | .error error =>
                failWith client (.protocol (describeFrameError error))
          let mask ← liftIO (IO.getRandomBytes 4)
          let bytes ←
            match Http.WebSocket.encode mask frame with
            | .error error => failWith client (.protocol (describeFrameError error))
            | .ok bytes => pure bytes
          try
            liftTransport (TransportLeanin.Takeover.write client.takeover bytes)
          catch error =>
            liftIO (markFailed client)
            let cleanup ← releaseCarrier client
            throw (withCleanup error cleanup)
          awaitClose client
          liftIO (releaseRead client)
        catch error =>
          liftIO (releaseRead client)
          throw error

/-! ## The injection seam -/

namespace InternalTesting

/-- Build a client over an already taken-over carrier. This is a test-only seam: it exists so a
check can drive the frame layer over a `Takeover` it built itself, it is not supported public API,
and no production path may call it. Initialization is exactly `connect`'s: the takeover's
prefetched bytes are the initial pending input, and the configured message and fragment limits
apply. -/
def clientFromTakeover (takeover : TransportLeanin.Takeover) (config : Config) : EA Client :=
  fromTakeover takeover config

/-- Report a refused upgrade through the same finalizer `connect` uses, releasing the supplied
stream and preserving both the primary refusal and any cleanup failure. This is a test-only seam:
it exists so a check can drive the refusal path with a `Stream` whose close fails, it is not
supported public API, and no production path may call it. It returns no client. -/
def finalizeUpgradeFailure (stream : TransportLeanin.Stream) (error : Error) : EA Unit :=
  failUpgrade stream error

end InternalTesting

end WebSocketLeanin
