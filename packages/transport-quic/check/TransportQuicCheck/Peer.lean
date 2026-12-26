import TransportQuicCheck
import TransportQuicCheck.Support
import TransportQuic
import QuicDriver
import QuicCrypto
import Http.H3
import LeanIn

/-!
# Check-owned minimal HTTP/3 server peer

This is a test-only HTTP/3 peer over `QuicDriver.Server`, not a product server: it exists only
inside `transport-quic-check` and is not exported from `TransportQuic`. It accepts loopback
QUIC/TLS 1.3 connections with configurable ALPN and transport parameters, opens the three
server unidirectional streams (control with SETTINGS, QPACK encoder, QPACK decoder), reads and
parses the client's unidirectional streams and request streams with the pure `Http.H3` codecs
and QPACK decoder, and answers each completed request with a scripted response head, body
chunks, and trailers encoded by the pure static/literal QPACK encoder. Every decoded request
and observed reset/STOP_SENDING/decoder-stream instruction is published in `PeerObservation`.

Further scenarios extend `PeerConfig` with dynamic QPACK inserts, delayed encoder-stream inserts,
gated response interleaving, GOAWAY, and constrained flow control; the observation vocabulary
and response script keep those seams open.
-/

namespace TransportQuicCheck

/-- One decoded client request observed by the peer. -/
structure PeerRequest where
  streamId : Nat
  fields : Array Http.H3.Field := #[]
  body : ByteArray := ByteArray.empty
  trailers : Array Http.H3.Field := #[]
  complete : Bool := false
  deriving BEq

/-- Everything the check peer observed on its accepted connection(s). -/
structure PeerObservation where
  clientControlStreamId : Option Nat := none
  clientControlSeen : Bool := false
  clientSettings : Array Http.H3.Settings.Setting := #[]
  clientEncoderStreamId : Option Nat := none
  clientDecoderStreamId : Option Nat := none
  requestStreams : Array PeerRequest := #[]
  resets : Array (Nat × Nat) := #[]
  stops : Array (Nat × Nat) := #[]
  clientDecoderInstructions : Array Http.H3.Qpack.Decoder.DecoderInstruction := #[]
  error : Option String := none
  deriving BEq

/-- The scripted response and transport-parameter shape of one check peer. -/
structure PeerConfig where
  alpn : List Quic.Bytes := ["h3".toUTF8.toList]
  idleTimeoutMs : Nat := 30000
  maxData : Nat := 1048576
  maxStreamDataBidiLocal : Nat := 65536
  maxStreamDataBidiRemote : Nat := 65536
  maxStreamDataUni : Nat := 65536
  maxStreamsBidi : Nat := 16
  maxStreamsUni : Nat := 8
  responseStatus : Nat := 200
  responseHeaders : Array Http.H3.Field := #[]
  responseBodyChunks : Array ByteArray := #[]
  responseTrailers : Array Http.H3.Field := #[]

/-- A running check peer: the server handle, its bound loopback address, the shared
observation, and every accepted connection handle for shutdown. -/
structure PeerHandle where
  server : QuicDriver.ServerHandle
  addr : Std.Net.SocketAddress
  report : Std.Mutex PeerObservation
  connections : IO.Ref (List QuicDriver.ConnectionHandle)

namespace PeerHandle

/-- Read the peer's current observation snapshot. -/
def observation (peer : PeerHandle) : IO PeerObservation :=
  peer.report.atomically do pure (← get)

end PeerHandle

private def varintOf (value : Nat) : Quic.Varint :=
  match Quic.Varint.ofNat? value with
  | .ok encoded => encoded
  | .error _ => ⟨0, by decide⟩

private def encodeFrame (frame : Http.H3.Frame.Frame) : IOAsync ByteArray := do
  match Http.H3.Frame.encode frame 1048576 with
  | .ok bytes => pure bytes
  | .error error => throw (.userError s!"peer encode frame: {error.describe}")

private def encodeFieldSection (fields : Array Http.H3.Field) : IOAsync ByteArray := do
  match Http.H3.Qpack.Encoder.encodeFieldSection fields with
  | .ok bytes => pure bytes
  | .error error => throw (.userError s!"peer encode field section: {error.describe}")

private def peerServerConfig (clock : LeanIn.Runtime.Clock) (files : CredentialFiles)
    (config : PeerConfig) : QuicDriver.ServerConfig :=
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
        alpnProtocols := config.alpn }
    crypto := QuicCrypto.primitives
    credentials :=
      { host := ""
        caFile := some files.ca
        serverCertFile := some files.serverCert
        serverKeyFile := some files.serverKey }
    clock := clock
    bindAddr := LeanIn.Runtime.loopback 0 }

/-! ## Pure parsing helpers -/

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

private partial def parseDecoderInstructions (buffer : ByteArray) (offset : Nat)
    (acc : Array Http.H3.Qpack.Decoder.DecoderInstruction) :
    Array Http.H3.Qpack.Decoder.DecoderInstruction × ByteArray :=
  if offset >= buffer.size then (acc, ByteArray.empty)
  else
    let first := buffer.get! offset
    let prefixBits := if (first &&& 0x80) != 0 then 7 else 6
    match Http.H3.Qpack.Prefix.decode buffer offset prefixBits with
    | .ok (value, next) =>
        if next <= offset then (acc, buffer.extract offset buffer.size)
        else
          let instruction : Http.H3.Qpack.Decoder.DecoderInstruction :=
            if (first &&& 0x80) != 0 then .sectionAcknowledgment value
            else if (first &&& 0xC0) == 0x40 then .streamCancellation value
            else .insertCountIncrement value
          parseDecoderInstructions buffer next (acc.push instruction)
    | .error _ => (acc, buffer.extract offset buffer.size)

private def decodeRequestSectionAt (streamId : Nat) (fieldBytes : ByteArray) :
    Except String (Array Http.H3.Field) :=
  match Http.H3.Qpack.Decoder.decodeFieldSection
      (Http.H3.Qpack.Decoder.new 0 0 none) streamId fieldBytes with
  | .ok result =>
      if result.blocked then .error "unexpected blocked request field section"
      else .ok result.fields
  | .error error => .error error.describe

private def applyRequestFrames (streamId : Nat) (frames : Array Http.H3.Frame.Frame)
    (head? : Option (Array Http.H3.Field)) (body : ByteArray)
    (trailers : Array Http.H3.Field) :
    Except String (Option (Array Http.H3.Field) × ByteArray × Array Http.H3.Field) := do
  let mut head? := head?
  let mut body := body
  let mut trailers := trailers
  for frame in frames do
    match Http.H3.Frame.resolvedType frame.frameType with
    | .headers =>
        let fieldBytes ← match Http.H3.Frame.decodeHeaders frame with
          | .ok bytes => pure bytes
          | .error error => throw error.describe
        let fields ← decodeRequestSectionAt streamId fieldBytes
        if head?.isNone then
          head? := some fields
        else
          trailers := trailers ++ fields
    | .data =>
        let payload ← match Http.H3.Frame.decodeData frame with
          | .ok payload => pure payload
          | .error error => throw error.describe
        body := body ++ payload
    | _ => pure ()
  pure (head?, body, trailers)

private inductive StreamEnd where
  | fin
  | reset (code : Nat)
  | stopped (code : Nat)
  | closed

/-! ## Stream readers -/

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

private partial def loopIgnore (stream : QuicDriver.StreamHandle) : IOAsync Unit := do
  match ← captureDriver (QuicDriver.StreamHandle.readBytes stream 65536) with
  | .ok (.data bytes fin) =>
      if fin || bytes.isEmpty then pure ()
      else loopIgnore stream
  | _ => pure ()

private def applyControlFrames (frames : Array Http.H3.Frame.Frame)
    (report : Std.Mutex PeerObservation) : IOAsync Unit := do
  for frame in frames do
    match Http.H3.Frame.resolvedType frame.frameType with
    | .settings =>
        match Http.H3.Frame.decodeSettings frame with
        | .ok settings =>
            liftIO (report.atomically do
              modify fun observation =>
                { observation with clientControlSeen := true, clientSettings := settings })
        | .error error =>
            liftIO (report.atomically do
              modify fun observation => { observation with error := some error.describe })
    | _ => pure ()

private partial def loopControl (stream : QuicDriver.StreamHandle) (buffer : ByteArray)
    (report : Std.Mutex PeerObservation) : IOAsync Unit := do
  let (frames, rest) := parseFramesGo buffer 0 #[]
  applyControlFrames frames report
  match ← captureDriver (QuicDriver.StreamHandle.readBytes stream 65536) with
  | .ok (.data bytes fin) =>
      if fin then
        let (finalFrames, _) := parseFramesGo (rest ++ bytes) 0 #[]
        applyControlFrames finalFrames report
      else if bytes.isEmpty then pure ()
      else loopControl stream (rest ++ bytes) report
  | .ok (.reset code) =>
      liftIO (report.atomically do
        modify fun observation =>
          { observation with resets := observation.resets.push ((QuicDriver.StreamHandle.streamId stream).value, code) })
  | .ok (.stopped code) =>
      liftIO (report.atomically do
        modify fun observation =>
          { observation with stops := observation.stops.push ((QuicDriver.StreamHandle.streamId stream).value, code) })
  | .error _ => pure ()

private def applyDecoderInstructions
    (instructions : Array Http.H3.Qpack.Decoder.DecoderInstruction)
    (report : Std.Mutex PeerObservation) : IOAsync Unit := do
  if instructions.size > 0 then
    liftIO (report.atomically do
      modify fun observation =>
        { observation with
          clientDecoderInstructions := observation.clientDecoderInstructions ++ instructions })

private partial def loopDecoder (stream : QuicDriver.StreamHandle) (buffer : ByteArray)
    (report : Std.Mutex PeerObservation) : IOAsync Unit := do
  let (instructions, rest) := parseDecoderInstructions buffer 0 #[]
  applyDecoderInstructions instructions report
  match ← captureDriver (QuicDriver.StreamHandle.readBytes stream 65536) with
  | .ok (.data bytes fin) =>
      if fin then
        let (finalInstructions, _) := parseDecoderInstructions (rest ++ bytes) 0 #[]
        applyDecoderInstructions finalInstructions report
      else if bytes.isEmpty then pure ()
      else loopDecoder stream (rest ++ bytes) report
  | .ok (.reset code) =>
      liftIO (report.atomically do
        modify fun observation =>
          { observation with resets := observation.resets.push ((QuicDriver.StreamHandle.streamId stream).value, code) })
  | .ok (.stopped code) =>
      liftIO (report.atomically do
        modify fun observation =>
          { observation with stops := observation.stops.push ((QuicDriver.StreamHandle.streamId stream).value, code) })
  | .error _ => pure ()

private def handleClientUni (stream : QuicDriver.StreamHandle) (config : PeerConfig)
    (report : Std.Mutex PeerObservation) : IOAsync Unit := do
  let _ := config
  let sid := (QuicDriver.StreamHandle.streamId stream).value
  let (streamType?, rest) ← readUniType stream ByteArray.empty
  match streamType? with
  | some 0 =>
      liftIO (report.atomically do
        modify fun observation => { observation with clientControlStreamId := some sid })
      loopControl stream rest report
  | some 2 =>
      liftIO (report.atomically do
        modify fun observation => { observation with clientEncoderStreamId := some sid })
      loopIgnore stream
  | some 3 =>
      liftIO (report.atomically do
        modify fun observation => { observation with clientDecoderStreamId := some sid })
      loopDecoder stream rest report
  | _ => loopIgnore stream

private partial def readRequestLoop (stream : QuicDriver.StreamHandle) (sid : Nat)
    (buffer : ByteArray) (head? : Option (Array Http.H3.Field)) (body : ByteArray)
    (trailers : Array Http.H3.Field) :
    IOAsync (Option (Array Http.H3.Field) × ByteArray × Array Http.H3.Field × StreamEnd) := do
  let (frames, rest) := parseFramesGo buffer 0 #[]
  let (head?, body, trailers) ←
    match applyRequestFrames sid frames head? body trailers with
    | .ok result => pure result
    | .error message => throw (.userError s!"peer request stream {sid}: {message}")
  match ← captureDriver (QuicDriver.StreamHandle.readBytes stream 65536) with
  | .ok (.data bytes fin) =>
      let buffer := rest ++ bytes
      if fin then
        let (frames, leftover) := parseFramesGo buffer 0 #[]
        if leftover.size > 0 then
          throw (.userError s!"peer request stream {sid}: trailing incomplete frame octets")
        let (head?, body, trailers) ←
          match applyRequestFrames sid frames head? body trailers with
          | .ok result => pure result
          | .error message => throw (.userError s!"peer request stream {sid}: {message}")
        pure (head?, body, trailers, .fin)
      else if bytes.isEmpty then
        pure (head?, body, trailers, .closed)
      else
        readRequestLoop stream sid buffer head? body trailers
  | .ok (.reset code) => pure (head?, body, trailers, .reset code)
  | .ok (.stopped code) => pure (head?, body, trailers, .stopped code)
  | .error _ => pure (head?, body, trailers, .closed)

private def sendResponse (stream : QuicDriver.StreamHandle) (config : PeerConfig) :
    IOAsync Unit := do
  let statusField : Http.H3.Field :=
    { name := ":status".toUTF8, value := (toString config.responseStatus).toUTF8 }
  let headFields := #[statusField] ++ config.responseHeaders
  let headSection ← encodeFieldSection headFields
  let headFrame ← encodeFrame (Http.H3.Frame.headers headSection)
  let _ ← mustDriver "peer write response head"
    (QuicDriver.StreamHandle.writeBytes stream headFrame)
  let _ ← mustDriver "peer flush response head" (QuicDriver.StreamHandle.flush stream)
  for chunk in config.responseBodyChunks do
    if chunk.size > 0 then
      let frame ← encodeFrame (Http.H3.Frame.data chunk)
      let _ ← mustDriver "peer write response body"
        (QuicDriver.StreamHandle.writeBytes stream frame)
      let _ ← mustDriver "peer flush response body" (QuicDriver.StreamHandle.flush stream)
  if config.responseTrailers.size > 0 then
    let trailerSection ← encodeFieldSection config.responseTrailers
    let trailerFrame ← encodeFrame (Http.H3.Frame.headers trailerSection)
    let _ ← mustDriver "peer write response trailers"
      (QuicDriver.StreamHandle.writeBytes stream trailerFrame)
    let _ ← mustDriver "peer flush response trailers" (QuicDriver.StreamHandle.flush stream)
  let _ ← mustDriver "peer finish response" (QuicDriver.StreamHandle.finish stream)
  pure ()

private def recordReset (report : Std.Mutex PeerObservation) (sid : Nat) (code : Nat) :
    IOAsync Unit :=
  liftIO (report.atomically do
    modify fun observation =>
      { observation with resets := observation.resets.push (sid, code) })

private def recordStop (report : Std.Mutex PeerObservation) (sid : Nat) (code : Nat) :
    IOAsync Unit :=
  liftIO (report.atomically do
    modify fun observation =>
      { observation with stops := observation.stops.push (sid, code) })

private def handleRequestStream (stream : QuicDriver.StreamHandle) (config : PeerConfig)
    (report : Std.Mutex PeerObservation) : IOAsync Unit := do
  let sid := (QuicDriver.StreamHandle.streamId stream).value
  let (head?, body, trailers, ending) ←
    readRequestLoop stream sid ByteArray.empty none ByteArray.empty #[]
  match ending with
  | .reset code => recordReset report sid code
  | .stopped code => recordStop report sid code
  | .closed => pure ()
  | .fin =>
      match head? with
      | none =>
          liftIO (report.atomically do
            modify fun observation =>
              { observation with error := some s!"request stream {sid} ended without HEADERS" })
      | some fields =>
          let request : PeerRequest :=
            { streamId := sid, fields := fields, body := body, trailers := trailers, complete := true }
          liftIO (report.atomically do
            modify fun observation =>
              let existing := observation.requestStreams.any (fun entry => entry.streamId == sid)
              let requests :=
                if existing then
                  observation.requestStreams.map
                    (fun entry => if entry.streamId == sid then request else entry)
                else
                  observation.requestStreams.push request
              { observation with requestStreams := requests })
          sendResponse stream config

private def handleStreamSafe (stream : QuicDriver.StreamHandle) (config : PeerConfig)
    (report : Std.Mutex PeerObservation) : IOAsync Unit := do
  try
    let sid := (QuicDriver.StreamHandle.streamId stream).value
    if sid % 4 == 2 then
      handleClientUni stream config report
    else if sid % 4 == 0 then
      handleRequestStream stream config report
    else
      pure ()
  catch error =>
    liftIO (report.atomically do
      modify fun observation => { observation with error := some (toString error) })

private partial def acceptStreamLoop (conn : QuicDriver.ConnectionHandle)
    (config : PeerConfig) (report : Std.Mutex PeerObservation) : IOAsync Unit := do
  match ← captureDriver (QuicDriver.ConnectionHandle.acceptStream conn) with
  | .ok stream =>
      let _ ← spawnAsync (handleStreamSafe stream config report)
      acceptStreamLoop conn config report
  | .error _ => pure ()

private def handleConnectionSafe (conn : QuicDriver.ConnectionHandle) (config : PeerConfig)
    (report : Std.Mutex PeerObservation) : IOAsync Unit := do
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
    acceptStreamLoop conn config report
  catch error =>
    liftIO (report.atomically do
      modify fun observation => { observation with error := some (toString error) })

private partial def acceptConnectionLoop (server : QuicDriver.ServerHandle)
    (config : PeerConfig) (report : Std.Mutex PeerObservation)
    (connections : IO.Ref (List QuicDriver.ConnectionHandle)) : IOAsync Unit := do
  match ← captureDriver (QuicDriver.ServerHandle.acceptConnection server) with
  | .ok conn =>
      liftIO (connections.modify fun list => conn :: list)
      let _ ← spawnAsync (handleConnectionSafe conn config report)
      acceptConnectionLoop server config report connections
  | .error _ => pure ()

/-- Start a check peer bound to an ephemeral loopback port. The peer accepts connections in the
background and answers each completed request according to `config`. -/
def peerStart (clock : LeanIn.Runtime.Clock) (files : CredentialFiles)
    (config : PeerConfig := {}) : IOAsync PeerHandle := do
  let server ← mustDriver "peer Server.start"
    (QuicDriver.Server.start (peerServerConfig clock files config))
  let addr ← liftIO (QuicDriver.ServerHandle.localAddr server)
  let report ← liftIO (Std.Mutex.new ({} : PeerObservation))
  let connections ← liftIO (IO.mkRef ([] : List QuicDriver.ConnectionHandle))
  let _ ← spawnAsync (acceptConnectionLoop server config report connections)
  pure { server := server, addr := addr, report := report, connections := connections }

/-- Shut down the peer's accepted connections and its server endpoint; idempotent. -/
def peerShutdown (peer : PeerHandle) : IOAsync Unit := do
  let conns ← liftIO peer.connections.get
  for conn in conns do
    let _ ← captureDriver (QuicDriver.ConnectionHandle.shutdown conn)
    pure ()
  let _ ← captureDriver (QuicDriver.ServerHandle.close peer.server)
  pure ()

end TransportQuicCheck
