import TransportQuicBench.Support
import TransportQuicBench.Metrics
import QuicDriver
import QuicCrypto
import Http.H3
import LeanIn

/-!
# Benchmark-owned loopback HTTP/3 peer

A benchmark-only server process over `QuicDriver.Server`, never exported from `TransportQuic`
and never a product server route. It binds only `127.0.0.1:0`, prints `port=<n>`, serves until
its stdin reaches EOF, and then prints one `h3bench-peer` summary line.

Path-selected responses (no product routing):
* `/small` — status 200 with the fixed 256-octet deterministic body;
* `/stream?bytes=<n>&chunk=<c>` — status 200 with `n` deterministic octets sent in `c`-sized
  DATA frames;
* `/echo` — consumes the request body through FIN, then status 200 with the decimal body size;
* `/hold` — records the request and holds without sending a response until reset/stop/close;
* `/reset` — records the request, then resets the request stream with code `0x105`.

The peer encodes response heads and data with the pure static/literal-only QPACK encoder in
`Http.H3`. It uses the available `QuicDriver.Server` stream-handle shape (no server live hook).
-/

namespace TransportQuicBench

/-- Transport and response bounds of the benchmark peer. -/
structure BenchPeerConfig where
  idleTimeoutMs : Nat := 60000
  maxData : Nat := 4 * 1024 * 1024
  maxStreamDataBidiLocal : Nat := 16384
  maxStreamDataBidiRemote : Nat := 65536
  maxStreamDataUni : Nat := 65536
  maxStreamsBidi : Nat := 256
  maxStreamsUni : Nat := 16
  serverSendBufferBytes : Nat := 131072
  maxPendingOpens : Nat := 128

/-- Counters reported in the peer summary line, plus any first error for stderr diagnostics. -/
structure PeerState where
  acceptedConnections : Nat := 0
  requests : Nat := 0
  requestBodyBytes : Nat := 0
  responseBodyBytes : Nat := 0
  resets : Nat := 0
  stops : Nat := 0
  error : Option String := none
  clock : LeanIn.Runtime.Clock

/-- A running peer: server handle, bound loopback address, and shared counters. -/
structure PeerHandle where
  server : QuicDriver.ServerHandle
  addr : Std.Net.SocketAddress
  state : Std.Mutex PeerState

/-- Extract the bound port from a loopback socket address. -/
def socketPort (addr : Std.Net.SocketAddress) : Nat :=
  match addr with
  | .v4 a => a.port.toNat
  | .v6 a => a.port.toNat

private def varintOf (value : Nat) : Quic.Varint :=
  match Quic.Varint.ofNat? value with
  | .ok encoded => encoded
  | .error _ => ⟨0, by decide⟩

private def peerServerConfig (clock : LeanIn.Runtime.Clock) (files : CredentialFiles)
    (config : BenchPeerConfig) : QuicDriver.ServerConfig :=
  let serverScid : Quic.Bytes := [0x55, 0x66, 0x77, 0x88]
  let initialDcid : Quic.Bytes := [0x83, 0x94, 0xc8, 0xf0, 0x3e, 0x51, 0x57, 0x08]
  let transportParameters : Quic.TransportParameters :=
    { initialSourceConnectionId := some serverScid
      maxIdleTimeout := some (varintOf config.idleTimeoutMs)
      initialMaxData := some (varintOf config.maxData)
      initialMaxStreamDataBidiLocal := some (varintOf config.maxStreamDataBidiLocal)
      initialMaxStreamDataBidiRemote := some (varintOf config.maxStreamDataBidiRemote)
      initialMaxStreamDataUni := some (varintOf config.maxStreamDataUni)
      initialMaxStreamsBidi := some (varintOf config.maxStreamsBidi)
      initialMaxStreamsUni := some (varintOf config.maxStreamsUni) }
  { engineConfig :=
      { role := .server
        localTransportParameters := transportParameters
        initialDcid := initialDcid
        localInitialScid := serverScid
        originalDcid := initialDcid
        alpnProtocols := ["h3".toUTF8.toList]
        maxDatagramSize := 40000 }
    crypto := QuicCrypto.primitives
    credentials :=
      { host := ""
        caFile := some files.ca
        serverCertFile := some files.serverCert
        serverKeyFile := some files.serverKey }
    clock := clock
    bindAddr := LeanIn.Runtime.loopback 0
    maxSendBufferBytes := config.serverSendBufferBytes
    maxPendingOpens := config.maxPendingOpens }

private def encodeFrame (frame : Http.H3.Frame.Frame) : IOAsync ByteArray := do
  match Http.H3.Frame.encode frame 1048576 with
  | .ok bytes => pure bytes
  | .error error => throw (.userError s!"peer encode frame: {error.describe}")

private def encodeFieldSection (fields : Array Http.H3.Field) : IOAsync ByteArray := do
  match Http.H3.Qpack.Encoder.encodeFieldSection fields with
  | .ok bytes => pure bytes
  | .error error => throw (.userError s!"peer encode field section: {error.describe}")

private partial def parseFramesGo (buffer : ByteArray) (offset : Nat)
    (frames : Array Http.H3.Frame.Frame) :
    Array Http.H3.Frame.Frame × ByteArray :=
  if offset >= buffer.size then (frames, ByteArray.empty)
  else
    match Http.H3.Frame.decode buffer offset 1048576 with
    | .ok (frame, next) =>
        if next <= offset then (frames, buffer.extract offset buffer.size)
        else parseFramesGo buffer next (frames.push frame)
    | .error _ => (frames, buffer.extract offset buffer.size)

private def decodeRequestSectionAt (streamId : Nat) (fieldBytes : ByteArray) :
    Except String (Array Http.H3.Field) :=
  match Http.H3.Qpack.Decoder.decodeFieldSection
      (Http.H3.Qpack.Decoder.new 0 0 none) streamId fieldBytes with
  | .ok result =>
      if result.blocked then .error "unexpected blocked request field section"
      else .ok result.fields
  | .error error => .error error.describe

private structure ReadState where
  buffer : ByteArray := ByteArray.empty
  head? : Option (Array Http.H3.Field) := none
  bodyBytes : Nat := 0
  finSeen : Bool := false

/-! ## State updates -/

private def modifyState (state : Std.Mutex PeerState) (f : PeerState → PeerState) :
    IOAsync Unit :=
  liftIO (state.atomically do modify f)

private def countAcceptedConnection (state : Std.Mutex PeerState) : IOAsync Unit :=
  modifyState state fun s => { s with acceptedConnections := s.acceptedConnections + 1 }

private def countRequest (state : Std.Mutex PeerState) : IOAsync Unit :=
  modifyState state fun s => { s with requests := s.requests + 1 }

private def countRequestBody (state : Std.Mutex PeerState) (delta : Nat) : IOAsync Unit :=
  if delta == 0 then pure ()
  else modifyState state fun s => { s with requestBodyBytes := s.requestBodyBytes + delta }

private def countResponseBody (state : Std.Mutex PeerState) (delta : Nat) : IOAsync Unit :=
  if delta == 0 then pure ()
  else modifyState state fun s => { s with responseBodyBytes := s.responseBodyBytes + delta }

private def recordClientReset (state : Std.Mutex PeerState) : IOAsync Unit :=
  modifyState state fun s => { s with resets := s.resets + 1 }

private def recordClientStop (state : Std.Mutex PeerState) : IOAsync Unit :=
  modifyState state fun s => { s with stops := s.stops + 1 }

private def setPeerError (state : Std.Mutex PeerState) (message : String) : IOAsync Unit :=
  liftIO (state.atomically do
    modify fun s =>
      match s.error with
      | some _ => s
      | none => { s with error := some message })

/-! ## Request decoding -/

private def applyFramesCounted (streamId : Nat) (frames : Array Http.H3.Frame.Frame)
    (head? : Option (Array Http.H3.Field)) (bodyBytes : Nat) :
    Except String (Option (Array Http.H3.Field) × Nat) := do
  let mut head? := head?
  let mut bodyBytes := bodyBytes
  for frame in frames do
    match Http.H3.Frame.resolvedType frame.frameType with
    | .headers =>
        let fieldBytes ← match Http.H3.Frame.decodeHeaders frame with
          | .ok bytes => pure bytes
          | .error error => throw error.describe
        let fields ← decodeRequestSectionAt streamId fieldBytes
        if head?.isNone then head? := some fields
    | .data =>
        let payload ← match Http.H3.Frame.decodeData frame with
          | .ok payload => pure payload
          | .error error => throw error.describe
        bodyBytes := bodyBytes + payload.size
    | _ => pure ()
  pure (head?, bodyBytes)

/-- Parse complete frames currently buffered, counting new request body octets and reporting
whether the request head first appeared. -/
private def parseAndNote (stateRef : Std.Mutex PeerState) (sid : Nat)
    (state : ReadState) : IOAsync (ReadState × Bool) := do
  let prevHadHead := state.head?.isSome
  let prevBody := state.bodyBytes
  let (frames, rest) := parseFramesGo state.buffer 0 #[]
  match applyFramesCounted sid frames state.head? state.bodyBytes with
  | .error message =>
      setPeerError stateRef s!"request stream {sid}: {message}"
      pure ({ state with buffer := rest }, false)
  | .ok (head?, bodyBytes) =>
      let delta := bodyBytes - prevBody
      countRequestBody stateRef delta
      let appeared := !prevHadHead && head?.isSome
      pure ({ state with buffer := rest, head? := head?, bodyBytes := bodyBytes }, appeared)

private def fieldText? (fields : Array Http.H3.Field) (name : String) : Option String :=
  match fields.find? (fun field => String.fromUTF8! field.name == name) with
  | some field => some (String.fromUTF8! field.value)
  | none => none

private def queryNat (path : String) (key : String) (default : Nat) : Nat :=
  match path.splitOn "?" with
  | _ :: query :: _ =>
      let entries := query.splitOn "&"
      let found := entries.findSome? fun entry =>
        match entry.splitOn "=" with
        | [k, v] => if k == key then v.toNat? else none
        | _ => none
      found.getD default
  | _ => default

private inductive StreamEnd where
  | open
  | fin
  | reset (code : Nat)
  | stopped (code : Nat)
  | closed

/-! ## Response sending -/

private def noteSendError (stateRef : Std.Mutex PeerState) (error : QuicDriver.DriverError) :
    IOAsync Unit := do
  match error with
  | .streamReset _ => recordClientReset stateRef
  | .streamStopped _ => recordClientStop stateRef
  | .handleClosed => pure ()
  | .engine .connectionClosed => pure ()
  | other => setPeerError stateRef s!"stream send: {reprStr other}"

-- The driver's direct server stream path (no server live hook at c0e1c74) reports
-- `DriverError.engine .invalidState` whenever congestion admission refuses the in-flight write;
-- it does not park or queue and leaves the snapshot buffered. The benchmark peer submits each
-- frame in bounded 4096-octet stream writes and retries that refusal with a bounded 1 ms yield so
-- ACKs can be processed and the congestion window can grow, exercising real congestion
-- progression rather than failing the stream.
private def retrySleep (stateRef : Std.Mutex PeerState) : IOAsync Unit := do
  let clock ← liftIO (stateRef.atomically do pure (← get).clock)
  LeanIn.Task.EAsync.ofAsync (clock.sleep 1)

/-- Congestion admission and stream flow-control refusal on the direct server write path do not
park; the benchmark peer retries both with a bounded 1 ms yield. -/
private def retryableSendError : QuicDriver.DriverError → Bool
  | .engine .invalidState => true
  | .engine (.stream .flowControlExceeded) => true
  | _ => false

private partial def writeBytesRetry (stateRef : Std.Mutex PeerState)
    (stream : QuicDriver.StreamHandle) (piece : ByteArray) (attempts : Nat) : IOAsync Bool := do
  match attempts with
  | 0 =>
      setPeerError stateRef "stream write retry bound exhausted on congestion/flow-control refusal"
      pure false
  | attempts + 1 =>
      match ← captureDriver (QuicDriver.StreamHandle.writeBytes stream piece) with
      | .ok () => pure true
      | .error error =>
          if retryableSendError error then
            retrySleep stateRef
            writeBytesRetry stateRef stream piece attempts
          else
            noteSendError stateRef error
            pure false

private partial def flushRetry (stateRef : Std.Mutex PeerState)
    (stream : QuicDriver.StreamHandle) (attempts : Nat) : IOAsync Bool := do
  match attempts with
  | 0 =>
      setPeerError stateRef "stream flush retry bound exhausted on congestion/flow-control refusal"
      pure false
  | attempts + 1 =>
      match ← captureDriver (QuicDriver.StreamHandle.flush stream) with
      | .ok () => pure true
      | .error error =>
          if retryableSendError error then
            retrySleep stateRef
            flushRetry stateRef stream attempts
          else
            noteSendError stateRef error; pure false

private partial def sendRawPieces (stateRef : Std.Mutex PeerState)
    (stream : QuicDriver.StreamHandle) (bytes : ByteArray) (offset : Nat) : IOAsync Bool := do
  if offset >= bytes.size then pure true
  else
    let size := min 40000 (bytes.size - offset)
    let piece := bytes.extract offset (offset + size)
    if ← writeBytesRetry stateRef stream piece 100000 then
      if ← flushRetry stateRef stream 100000 then
        let next := offset + size
        -- Pace the server's unpaced direct writes to 32 KiB per 1 ms so a loopback UDP burst
        -- does not overflow the client receive buffer; the server direct path has no working
        -- PTO retransmission to fill a dropped-packet gap.
        if next / 32768 > offset / 32768 then retrySleep stateRef else pure ()
        sendRawPieces stateRef stream bytes next
      else pure false
    else pure false

private def sendRaw (stateRef : Std.Mutex PeerState) (stream : QuicDriver.StreamHandle)
    (bytes : ByteArray) : IOAsync Bool :=
  sendRawPieces stateRef stream bytes 0

private partial def finishRetry (stateRef : Std.Mutex PeerState)
    (stream : QuicDriver.StreamHandle) (attempts : Nat) : IOAsync Unit := do
  match attempts with
  | 0 => setPeerError stateRef "stream finish retry bound exhausted on congestion refusal"
  | attempts + 1 =>
      match ← captureDriver (QuicDriver.StreamHandle.finish stream) with
      | .ok () => pure ()
      | .error error =>
          if retryableSendError error then
            retrySleep stateRef
            finishRetry stateRef stream attempts
          else
            noteSendError stateRef error

private def finishStream (stateRef : Std.Mutex PeerState) (stream : QuicDriver.StreamHandle) :
    IOAsync Unit :=
  finishRetry stateRef stream 100000

private def sendHead (stateRef : Std.Mutex PeerState) (stream : QuicDriver.StreamHandle)
    (status : Nat) : IOAsync Bool := do
  let statusField : Http.H3.Field :=
    { name := ":status".toUTF8, value := (toString status).toUTF8 }
  let headSection ← encodeFieldSection #[statusField]
  let headFrame ← encodeFrame (Http.H3.Frame.headers headSection)
  sendRaw stateRef stream headFrame

private def sendData (stateRef : Std.Mutex PeerState) (stream : QuicDriver.StreamHandle)
    (chunk : ByteArray) : IOAsync Bool := do
  let frame ← encodeFrame (Http.H3.Frame.data chunk)
  if ← sendRaw stateRef stream frame then
    countResponseBody stateRef chunk.size
    pure true
  else pure false

private def sendFixedResponse (stateRef : Std.Mutex PeerState) (stream : QuicDriver.StreamHandle)
    (status : Nat) (body : ByteArray) : IOAsync Unit := do
  if ← sendHead stateRef stream status then
    if body.size == 0 then
      finishStream stateRef stream
    else
      if ← sendData stateRef stream body then
        finishStream stateRef stream

private partial def sendStreamChunks (stateRef : Std.Mutex PeerState)
    (stream : QuicDriver.StreamHandle) (total chunkSize offset : Nat) : IOAsync Unit := do
  if offset >= total then
    finishStream stateRef stream
  else
    let size := min chunkSize (total - offset)
    let chunk := bodyChunk offset size
    if ← sendData stateRef stream chunk then
      let next := offset + size
      -- Pace stream DATA frames on the peer clock: 32 KiB per 1 ms keeps a loopback UDP burst
      -- within the client receive buffer (the direct server path has no PTO gap recovery).
      if next / 32768 > offset / 32768 then retrySleep stateRef else pure ()
      sendStreamChunks stateRef stream total chunkSize next
    else pure ()

private def sendStreamResponse (stateRef : Std.Mutex PeerState) (stream : QuicDriver.StreamHandle)
    (total chunkSize : Nat) : IOAsync Unit := do
  let chunkSize := if chunkSize == 0 then 16384 else chunkSize
  if ← sendHead stateRef stream 200 then
    sendStreamChunks stateRef stream total chunkSize 0

/-! ## Request streaming -/

private partial def readHead (stateRef : Std.Mutex PeerState) (stream : QuicDriver.StreamHandle)
    (sid : Nat) (state : ReadState) : IOAsync (Option ReadState) := do
  let (state, appeared) ← parseAndNote stateRef sid state
  if appeared then countRequest stateRef
  if state.head?.isSome then pure (some state)
  else if state.finSeen then
    setPeerError stateRef s!"request stream {sid} ended without HEADERS"
    pure none
  else
    match ← captureDriver (QuicDriver.StreamHandle.readBytes stream 65536) with
    | .ok (.data bytes fin) =>
        let next := { state with buffer := state.buffer ++ bytes, finSeen := fin }
        readHead stateRef stream sid next
    | .ok (.reset _) =>
        recordClientReset stateRef
        pure none
    | .ok (.stopped _) =>
        recordClientStop stateRef
        pure none
    | .error _ => pure none

private partial def echoPump (stateRef : Std.Mutex PeerState) (stream : QuicDriver.StreamHandle)
    (sid : Nat) (state : ReadState) : IOAsync Unit := do
  if state.finSeen then
    let body := (toString state.bodyBytes).toUTF8
    sendFixedResponse stateRef stream 200 body
  else
    match ← captureDriver (QuicDriver.StreamHandle.readBytes stream 65536) with
    | .ok (.data bytes fin) =>
        if bytes.isEmpty && !fin then
          retrySleep stateRef
          echoPump stateRef stream sid state
        else
          let next := { state with buffer := state.buffer ++ bytes, finSeen := fin }
          let (next, _) ← parseAndNote stateRef sid next
          echoPump stateRef stream sid next
    | .ok (.reset _) =>
        recordClientReset stateRef
    | .ok (.stopped _) =>
        recordClientStop stateRef
    | .error _ => pure ()

private partial def holdLoop (stateRef : Std.Mutex PeerState) (stream : QuicDriver.StreamHandle)
    : IOAsync Unit := do
  match ← captureDriver (QuicDriver.StreamHandle.readBytes stream 4096) with
  | .ok (.data bytes _fin) =>
      if bytes.size > 0 then
        holdLoop stateRef stream
      else
        retrySleep stateRef
        holdLoop stateRef stream
  | .ok (.reset _) =>
      recordClientReset stateRef
  | .ok (.stopped _) =>
      recordClientStop stateRef
  | .error _ => pure ()

private partial def handleWithHead (stateRef : Std.Mutex PeerState)
    (stream : QuicDriver.StreamHandle) (sid : Nat) (state : ReadState)
    (fields : Array Http.H3.Field) : IOAsync Unit := do
  let path := (fieldText? fields ":path").getD "/"
  let pathOnly := (path.splitOn "?").head?.getD path
  if pathOnly == "/small" then
    sendFixedResponse stateRef stream 200 smallBody
  else if pathOnly == "/stream" then
    let total := queryNat path "bytes" 0
    let chunkSize := queryNat path "chunk" 16384
    sendStreamResponse stateRef stream total chunkSize
  else if pathOnly == "/echo" then
    echoPump stateRef stream sid state
  else if pathOnly == "/hold" then
    holdLoop stateRef stream
  else if pathOnly == "/reset" then
    let _ ← captureDriver (QuicDriver.StreamHandle.reset stream 0x105)
    pure ()
  else
    sendFixedResponse stateRef stream 404 "not-found".toUTF8

private def handleRequestStream (stateRef : Std.Mutex PeerState)
    (stream : QuicDriver.StreamHandle) : IOAsync Unit := do
  let sid := (QuicDriver.StreamHandle.streamId stream).value
  match ← readHead stateRef stream sid {} with
  | none => pure ()
  | some state =>
      match state.head? with
      | none => pure ()
      | some fields => handleWithHead stateRef stream sid state fields

private def handleRequestStreamSafe (stateRef : Std.Mutex PeerState)
    (stream : QuicDriver.StreamHandle) : IOAsync Unit := do
  try
    handleRequestStream stateRef stream
  catch error =>
    setPeerError stateRef s!"request stream: {toString error}"

/-! ## Client unidirectional streams -/

private partial def loopIgnore (stream : QuicDriver.StreamHandle) : IOAsync Unit := do
  match ← captureDriver (QuicDriver.StreamHandle.readBytes stream 65536) with
  | .ok (.data _bytes fin) =>
      if fin then pure ()
      else loopIgnore stream
  | _ => pure ()

private partial def readUniType (stream : QuicDriver.StreamHandle) (buffer : ByteArray) :
    IOAsync (Option Nat × ByteArray) := do
  match Http.H3.VarInt.decode buffer 0 with
  | .ok (value, offset) => pure (some value, buffer.extract offset buffer.size)
  | .error _ =>
      match ← captureDriver (QuicDriver.StreamHandle.readBytes stream 4096) with
      | .ok (.data bytes _fin) =>
          let buffer := buffer ++ bytes
          match Http.H3.VarInt.decode buffer 0 with
          | .ok (value, offset) => pure (some value, buffer.extract offset buffer.size)
          | .error _ =>
              if bytes.isEmpty then pure (none, buffer)
              else readUniType stream buffer
      | _ => pure (none, buffer)

private def handleClientUni (stream : QuicDriver.StreamHandle) : IOAsync Unit := do
  let (_, rest) ← readUniType stream ByteArray.empty
  let _ := rest
  loopIgnore stream

private def handleStreamSafe (stateRef : Std.Mutex PeerState)
    (stream : QuicDriver.StreamHandle) : IOAsync Unit := do
  try
    let sid := (QuicDriver.StreamHandle.streamId stream).value
    if sid % 4 == 2 then
      handleClientUni stream
    else if sid % 4 == 0 then
      let _ ← spawnAsync (handleRequestStreamSafe stateRef stream)
      pure ()
    else
      pure ()
  catch error =>
    setPeerError stateRef s!"stream: {toString error}"

/-! ## Connection acceptance -/

private partial def acceptStreamLoop (stateRef : Std.Mutex PeerState)
    (conn : QuicDriver.ConnectionHandle) : IOAsync Unit := do
  match ← captureDriver (QuicDriver.ConnectionHandle.acceptStream conn) with
  | .ok stream =>
      let _ ← spawnAsync (handleStreamSafe stateRef stream)
      acceptStreamLoop stateRef conn
  | .error _ => pure ()

private def handleConnectionSafe (stateRef : Std.Mutex PeerState)
    (conn : QuicDriver.ConnectionHandle) : IOAsync Unit := do
  try
    let _ ← mustDriver "peer waitEstablished"
      (QuicDriver.ConnectionHandle.waitEstablished conn)
    let control ← mustDriver "peer open control stream"
      (QuicDriver.ConnectionHandle.openStream conn .uni)
    let encoder ← mustDriver "peer open QPACK encoder stream"
      (QuicDriver.ConnectionHandle.openStream conn .uni)
    let decoder ← mustDriver "peer open QPACK decoder stream"
      (QuicDriver.ConnectionHandle.openStream conn .uni)
    let settings : Array Http.H3.Settings.Setting := #[
      { id := .qpackMaxTableCapacity, value := 0 },
      { id := .qpackBlockedStreams, value := 0 }]
    let settingsFrame ← match Http.H3.Frame.settingsFrame settings with
      | .ok frame => pure frame
      | .error error => throw (.userError s!"peer SETTINGS: {error.describe}")
    let settingsBytes ← encodeFrame settingsFrame
    let typeControl : ByteArray := ByteArray.mk #[0x00]
    let typeEncoder : ByteArray := ByteArray.mk #[0x02]
    let typeDecoder : ByteArray := ByteArray.mk #[0x03]
    let _ ← mustDriver "peer write control"
      (QuicDriver.StreamHandle.writeBytes control (typeControl ++ settingsBytes))
    let _ ← mustDriver "peer flush control" (QuicDriver.StreamHandle.flush control)
    let _ ← mustDriver "peer write encoder"
      (QuicDriver.StreamHandle.writeBytes encoder typeEncoder)
    let _ ← mustDriver "peer flush encoder" (QuicDriver.StreamHandle.flush encoder)
    let _ ← mustDriver "peer write decoder"
      (QuicDriver.StreamHandle.writeBytes decoder typeDecoder)
    let _ ← mustDriver "peer flush decoder" (QuicDriver.StreamHandle.flush decoder)
    acceptStreamLoop stateRef conn
  catch error =>
    setPeerError stateRef s!"connection: {toString error}"

private partial def acceptConnectionLoop (server : QuicDriver.ServerHandle)
    (stateRef : Std.Mutex PeerState) : IOAsync Unit := do
  match ← captureDriver (QuicDriver.ServerHandle.acceptConnection server) with
  | .ok conn =>
      countAcceptedConnection stateRef
      let _ ← spawnAsync (handleConnectionSafe stateRef conn)
      acceptConnectionLoop server stateRef
  | .error _ => pure ()

/-- Start the loopback benchmark peer on `127.0.0.1:0`. -/
def peerStart (clock : LeanIn.Runtime.Clock) (files : CredentialFiles)
    (config : BenchPeerConfig := {}) : IOAsync PeerHandle := do
  let server ← mustDriver "peer Server.start"
    (QuicDriver.Server.start (peerServerConfig clock files config))
  let addr ← liftIO (QuicDriver.ServerHandle.localAddr server)
  let stateRef ← liftIO (Std.Mutex.new ({ clock := clock } : PeerState))
  let _ ← spawnAsync (acceptConnectionLoop server stateRef)
  pure { server := server, addr := addr, state := stateRef }

/-- Read the peer counters snapshot. -/
def peerState (peer : PeerHandle) : IO PeerState :=
  peer.state.atomically do pure (← get)

/-- Shut down the server endpoint and its accepted connections; best-effort and idempotent. -/
def peerShutdown (peer : PeerHandle) : IOAsync Unit := do
  let _ ← captureDriver (QuicDriver.ServerHandle.close peer.server)
  pure ()

private def awaitJoinUnit (join : LeanIn.Task.Join Unit) : IOAsync Unit :=
  ⟨fun k ctx =>
    LeanIn.Task.Join.onReady join ctx (fun _ ctx' => k (.ok ()) ctx')⟩

/-- Long-running peer program: start the server, print `port=<n>` and announce it, serve until
`stop` resolves (stdin EOF from the runner), shut down, and print the one summary line. -/
def servePeer (files : CredentialFiles) (stop : LeanIn.Task.Join Unit)
    (onStarted : Nat → IO Unit) : IOAsync Unit := do
  let clock ← liftIO newShiftedLiveClock
  let peer ← peerStart clock files
  let port := socketPort peer.addr
  liftIO (IO.println s!"port={port}")
  liftIO do
    let out ← IO.getStdout
    out.flush
  liftIO (onStarted port)
  awaitJoinUnit stop
  peerShutdown peer
  let state ← liftIO (peerState peer)
  match state.error with
  | some message => liftIO (IO.eprintln s!"transport-quic-bench peer: {message}")
  | none => pure ()
  liftIO (IO.println
    (renderPeerSummary state.acceptedConnections state.requests state.requestBodyBytes
      state.responseBodyBytes state.resets state.stops))
  liftIO do
    let out ← IO.getStdout
    out.flush

end TransportQuicBench
