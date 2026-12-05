/-
  The one-stream HTTP/2 exchange cases.

  Every case is an HTTP caller acting at the public `Http.H2.exchange` boundary: a `Carrier`
  the caller supplies plus a request. The loopback cases carry that exchange to the tracked
  `fixtures/h2/h2-peer.c` peer, compiled into a temporary directory, bound only to
  `127.0.0.1` on an ephemeral port, and stopped and removed after the case. The peer selects
  its scripted response by its mode argument, not by the request target, so a case can assert
  an emitted field independently of what the peer serves. The in-memory cases use a
  deterministic duplex byte carrier and reach no socket, clock, or external service.

  The peer modes are:
    healthy                  accept the preface, SETTINGS, ACK and request, send a 200 response
    response-fields          the same, with an obs-text field value, a body and a trailer
    malformed-padded-data    send valid SETTINGS and a PADDED DATA frame with an empty payload
    unexpected-settings-ack  send a SETTINGS ACK as the server's first frame, then a response
    forbidden-enable-push    send initial SETTINGS carrying ENABLE_PUSH, then a response
    reset-then-response      send RST_STREAM for stream 1 with code 8, then a response
    invalid-hpack-zero-index send a HEADERS block whose only octet is indexed index zero
    ordered-dynamic-table    insert `x-ordered` incrementally, then reference dynamic index 62
    goaway                   send GOAWAY with error code 8 and last-stream identifier 1
    interleaved-ping         fragment a 200 head, send PING, then the CONTINUATION
-/
import Http.H2
import SuiteReport
import Peer

open SuiteReport

namespace SuiteH2

/-- One character per octet, the `Http.Header` carrier's representation, so a raw obs-text
octet is reported as itself rather than decoded as UTF-8. -/
def octetText (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.map fun byte => Char.ofNat byte.toNat)

/-- The field pairs of an HPACK block, with names and values kept byte for byte. -/
def decodeFields (block : ByteArray) : Except String (Array (String × String)) := do
  match Http.H2.Codec.Hpack.decodeHeaders
      (Http.H2.Codec.Bytes.Slice.ofByteArray block) 65536 with
  | .error error => throw s!"the header block is not readable HPACK: {reprStr error}"
  | .ok (fields, _) =>
    pure (fields.map fun field => (octetText field.name, octetText field.value))

/-- The value bound to `name`, matched exactly. -/
def fieldValue? (fields : Array (String × String)) (name : String) : Option String :=
  fields.findSome? fun (fieldName, value) =>
    if fieldName == name then some value else none

/-- Decode every frame in a captured octet stream. `maxFrameSize` bounds one frame's payload,
so an observer can decode a stream containing a frame the exchange would itself refuse. -/
partial def decodeFrames (bytes : ByteArray) (offset : Nat)
    (acc : Array Http.H2.Codec.Frame)
    (maxFrameSize : Nat := Http.H2.Codec.defaultMaxFrameSize) :
    Except String (Array Http.H2.Codec.Frame) :=
  if offset >= bytes.size then
    pure acc
  else
    match Http.H2.Codec.decode bytes offset maxFrameSize with
    | .error error => throw s!"the captured stream has an unreadable frame: {reprStr error}"
    | .ok (frame, next) => decodeFrames bytes next (acc.push frame) maxFrameSize

/-- The first frame of a given type on a given stream. -/
def findFrame? (frames : Array Http.H2.Codec.Frame)
    (frameType : Http.H2.Codec.FrameType) (streamId : UInt32) :
    Option Http.H2.Codec.Frame :=
  frames.find? fun frame => frame.frameType == frameType && frame.streamId == streamId

/-- The client preface this exchange writes. -/
def clientPreface : ByteArray := "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".toUTF8

/-- The request's field block as the caller emitted it, decoded from a captured stream. -/
def emittedRequestFields? (captured : ByteArray) :
    Except String (Array (String × String)) := do
  if captured.size < clientPreface.size then
    throw "the captured client stream does not contain a connection preface"
  let frames ← decodeFrames captured clientPreface.size #[]
  let headers ← match findFrame? frames .headers 1 with
    | some frame => pure frame
    | none => throw "the caller emitted no HEADERS frame on stream 1"
  let block ← match Http.H2.Codec.applicationPayload? headers with
    | .ok block => pure block
    | .error error => throw s!"the HEADERS frame is unreadable: {reprStr error}"
  decodeFields block

/-- The tracked `fixtures/h2` directory. The documented command runs from `tests/suite`; a run
from the repository root finds it through the first candidate. -/
def locatePeerFixtures : IO System.FilePath := do
  let cwd ← IO.currentDir
  let candidates : Array System.FilePath := #[
    cwd / "fixtures" / "h2",
    cwd / ".." / ".." / "fixtures" / "h2"]
  let mut found : Option System.FilePath := none
  for candidate in candidates do
    if (← System.FilePath.pathExists (candidate / "h2-peer.c")) then
      if found.isNone then
        found := some candidate
  match found with
  | some directory => pure directory
  | none =>
    throw (IO.userError
      s!"the H2 fixture peer source was not found from {cwd}; run the suite from tests/suite")

/-- The compiled peer binary and the temporary directory that holds it. -/
structure PeerBuild where
  executable : System.FilePath
  tempDir : System.FilePath

/-- Compile the tracked peer into a fresh temporary directory. The compiler convention is the
suite's: `cc -O2 -std=c11 -Wall -Wextra -pthread`. -/
def buildPeer (fixturesDir : System.FilePath) : IO PeerBuild := do
  let tempDir ← IO.FS.createTempDir
  let executable := tempDir / "h2-peer"
  let source := fixturesDir / "h2-peer.c"
  let compiled ←
    try
      IO.Process.output {
        cmd := "cc"
        args := #["-O2", "-std=c11", "-Wall", "-Wextra", "-pthread",
          "-o", executable.toString, source.toString] }
    catch error => do
      SuitePeer.throwAfterCleanup
        s!"cc could not be started for the H2 fixture peer: {error}"
        (SuitePeer.removeTemp tempDir)
  if compiled.exitCode != 0 then do
    SuitePeer.throwAfterCleanup
      s!"cc failed to build the H2 fixture peer: {compiled.stderr.trimAscii.toString}"
      (SuitePeer.removeTemp tempDir)
  pure { executable, tempDir }

/-- One running peer instance: its loopback port and the action that kills and reaps it. -/
structure PeerInstance where
  port : Nat
  stop : IO Unit

/-- Start one peer instance in `mode` and return its loopback port. The peer prints exactly
`PORT <n>`; any other line, or a zero port, is a setup failure. -/
def startPeer (build : PeerBuild) (mode : String) : IO PeerInstance := do
  let child ←
    try
      IO.Process.spawn {
        cmd := build.executable.toString
        args := #[mode]
        stdin := .null
        stdout := .piped
        stderr := .null }
    catch error =>
      throw (IO.userError s!"the H2 fixture peer could not be started: {error}")
  let line ←
    try
      SuitePeer.readLineFrom child.stdout 128
    catch error => do
      try SuitePeer.stopChild child catch _ => pure ()
      throw (IO.userError s!"reading the H2 peer readiness line failed: {error}")
  let text := line.trimAscii.toString
  let port? : Option Nat :=
    if text.startsWith "PORT " then
      (text.drop 5).toString.toNat?
    else
      none
  match port? with
  | some port =>
    if port == 0 then do
      try SuitePeer.stopChild child catch _ => pure ()
      throw (IO.userError s!"the H2 fixture peer reported port zero: {reprStr text}")
    pure { port, stop := SuitePeer.stopChild child }
  | none => do
    try SuitePeer.stopChild child catch _ => pure ()
    throw (IO.userError
      s!"the H2 fixture peer printed {reprStr text} instead of a port line")

/-- Serve one exchange against a fresh peer instance and always stop it. -/
def withPeer (build : PeerBuild) (mode : String) (body : Nat → IO Bool) : IO Bool := do
  let peer ← startPeer build mode
  SuitePeer.withCleanup (body peer.port) #[("H2 fixture peer", peer.stop)]

/-- A carrier over an already-connected loopback socket. `recording`, when present, receives
the octets the exchange writes before they are forwarded, so a case can decode what the caller
actually emitted. -/
def socketCarrier (client : Std.Async.TCP.Socket.Client)
    (recording : Option (IO.Ref ByteArray)) : Http.H2.Carrier :=
  { write := fun bytes => do
      match recording with
      | some ref => ref.modify fun seen => seen ++ bytes
      | none => pure ()
      try
        Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client bytes)
        pure (.ok ())
      catch error =>
        pure (.error (.writeFailed (toString error)))
    read := fun count => do
      try
        match ← Std.Async.Async.block
            (Std.Async.TCP.Socket.Client.recv? client count.toUInt64) with
        | none => pure (.ok ByteArray.empty)
        | some chunk => pure (.ok chunk)
      catch error =>
        pure (.error (.readFailed (toString error))) }

/-- Open one loopback connection to a peer instance. -/
def connectTo (port : Nat) : IO Std.Async.TCP.Socket.Client := do
  let client ← Std.Async.TCP.Socket.Client.mk
  let address : Std.Net.SocketAddress :=
    .v4 { addr := .ofParts 127 0 0 1, port := UInt16.ofNat port }
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect client address)
  pure client

/-- Run one loopback exchange in `mode` and hand back the outcome with the octets the caller
wrote. The socket is shut down after the exchange so the peer observes the connection end. -/
def loopbackExchange (build : PeerBuild) (mode : String) (request : Http.Request)
    (after : Except Http.H2.ExchangeError Http.H2.Result → ByteArray → IO Bool) :
    IO Bool := do
  withPeer build mode fun port => do
    let captured ← IO.mkRef ByteArray.empty
    let client ← connectTo port
    let outcome ← Http.H2.exchange (socketCarrier client (some captured)) request
    try
      Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown client)
    catch _ => pure ()
    after outcome (← captured.get)

/-- A request to `path` on a loopback target. The peer instance selected by its mode decides
the response, so the target only has to be a valid origin-form path. -/
def requestFor (path : String) : Http.Request :=
  { url := { scheme := "http", host := "h2.test", path } }

/-- Record the exchange's typed refusal, or the fact that a response came back instead. -/
def expectError (failures : Failures) (label : String)
    (expected : Http.H2.ExchangeError)
    (outcome : Except Http.H2.ExchangeError Http.H2.Result) : IO Bool :=
  match outcome with
  | .error actual => failures.eq label expected actual
  | .ok _ => do
    failures.add label "the exchange returned a response instead of the typed refusal"
    pure false

/-- Record a successful exchange, or the typed refusal that replaced it. -/
def expectResult (failures : Failures) (label : String)
    (outcome : Except Http.H2.ExchangeError Http.H2.Result)
    (check : Http.H2.Result → IO Bool) : IO Bool :=
  match outcome with
  | .error error => do
    failures.add label s!"the exchange was refused: {repr error}"
    pure false
  | .ok result => check result

/-- Encode one frame, reporting a construction failure as a case setup error. -/
def encodedFrame (frame : Http.H2.Codec.Frame) : IO ByteArray := do
  match Http.H2.Codec.encode frame with
  | .ok bytes => pure bytes
  | .error error => throw (IO.userError s!"the frame did not encode: {reprStr error}")

/-- The client's initial SETTINGS frame, derived from the parameters the exchange itself sends. -/
def clientSettingsBytes : IO ByteArray := do
  match Http.H2.Codec.Settings.frame Http.H2.clientSettings with
  | .ok frame => encodedFrame frame
  | .error error =>
    throw (IO.userError s!"the client SETTINGS did not build: {reprStr error}")

/-- A valid server SETTINGS frame carrying no parameters, and so no explicit MAX_FRAME_SIZE. -/
def emptySettingsBytes : IO ByteArray := do
  match Http.H2.Codec.Settings.frame #[] with
  | .ok frame => encodedFrame frame
  | .error error =>
    throw (IO.userError s!"the server SETTINGS did not build: {reprStr error}")

/-- A complete status-200 response HEADERS frame on stream 1 for the scripted peer. -/
def okResponseBytes : IO ByteArray := do
  let statusBlock :=
    (Http.H2.Codec.Hpack.encodeHeaderList
      #[⟨":status".toUTF8, "200".toUTF8⟩] .empty .withoutIndexing false).1
  let response : Http.H2.Codec.Frame :=
    ⟨.headers,
      Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
        Http.H2.Codec.Flags.endStream,
      1, statusBlock⟩
  encodedFrame response

/-- A deterministic in-memory duplex carrier that records every write and counts both callbacks.
`read` serves `inbound` in order; `captured` is the flattened outbound stream. -/
structure RecordingCarrier where
  carrier : Http.H2.Carrier
  captured : IO.Ref ByteArray
  writes : IO.Ref Nat
  reads : IO.Ref Nat

def recordingCarrier (inbound : ByteArray) : IO RecordingCarrier := do
  let remaining ← IO.mkRef inbound
  let captured ← IO.mkRef (ByteArray.empty : ByteArray)
  let writes ← IO.mkRef 0
  let reads ← IO.mkRef 0
  let carrier : Http.H2.Carrier := {
    write := fun bytes => do
      writes.modify fun count => count + 1
      captured.modify fun seen => seen ++ bytes
      pure (.ok ())
    read := fun count => do
      reads.modify fun calls => calls + 1
      let data ← remaining.get
      let take := min count data.size
      remaining.set (data.extract take data.size)
      pure (.ok (data.extract 0 take)) }
  pure { carrier, captured, writes, reads }

/-- C1: the emitted request binds the HTTP/2 pseudo-header fields to the request and leaves
every connection-specific field and `Host` out, while the same exchange completes. -/
def requestFieldsCase (build : PeerBuild) : IO Bool :=
  runCase "h2-request-fields" fun failures => do
    let request : Http.Request := {
      method := .get
      url := {
        scheme := "http"
        host := "h2.test"
        port := some 8081
        path := "/orders/7"
        query := .params #[("view", "compact")] }
      headers := #[
        Http.Header.ofValid "Connection" "keep-alive" (by decide),
        Http.Header.ofValid "Keep-Alive" "timeout=5" (by decide),
        Http.Header.ofValid "Proxy-Connection" "keep-alive" (by decide),
        Http.Header.ofValid "Transfer-Encoding" "chunked" (by decide),
        Http.Header.ofValid "Upgrade" "h2c" (by decide),
        Http.Header.ofValid "TE" "trailers" (by decide),
        Http.Header.ofValid "Host" "h2.test:8081" (by decide),
        Http.Header.ofValid "X-Probe" "route-bound" (by decide)] }
    loopbackExchange build "healthy" request fun outcome captured => do
      let mut ok := true
      ok := (← failures.true "the client connection preface"
        (captured.extract 0 24 == clientPreface)) && ok
      let frames ←
        match decodeFrames captured 24 #[] with
        | .ok frames => pure frames
        | .error error => do
          failures.add "the emitted frames decode" error
          pure (#[] : Array Http.H2.Codec.Frame)
      ok := (← failures.true "the client SETTINGS frame comes first"
        (match frames[0]? with
         | some frame =>
             frame.frameType == .settings && frame.streamId == 0
               && !Http.H2.Codec.Flags.has frame.flags .ack
         | none => false)) && ok
      let headers? := findFrame? frames .headers 1
      ok := (← failures.true "the request HEADERS frame is on stream 1"
        headers?.isSome) && ok
      match headers? with
      | none => pure false
      | some headers => do
        ok := (← failures.true "the request HEADERS end the stream"
          (Http.H2.Codec.Flags.has headers.flags .endStream)) && ok
        ok := (← failures.true "the request HEADERS end the header block"
          (Http.H2.Codec.Flags.has headers.flags .endHeaders)) && ok
        let fields ←
          match emittedRequestFields? captured with
          | .ok fields => pure fields
          | .error error => do
            failures.add "the request field block decodes" error
            pure (#[] : Array (String × String))
        ok := (← failures.eq "the :method field" "GET"
          ((fieldValue? fields ":method").getD "<absent>")) && ok
        ok := (← failures.eq "the :scheme field" "http"
          ((fieldValue? fields ":scheme").getD "<absent>")) && ok
        ok := (← failures.eq "the :authority field" "h2.test:8081"
          ((fieldValue? fields ":authority").getD "<absent>")) && ok
        ok := (← failures.eq "the :path field" "/orders/7?view=compact"
          ((fieldValue? fields ":path").getD "<absent>")) && ok
        ok := (← failures.eq "the regular x-probe field" "route-bound"
          ((fieldValue? fields "x-probe").getD "<absent>")) && ok
        for forbidden in ["connection", "keep-alive", "proxy-connection",
            "transfer-encoding", "upgrade", "te", "host"] do
          ok := (← failures.true s!"the connection-specific field {forbidden} is absent"
            ((fieldValue? fields forbidden).isNone)) && ok
        ok := (← expectResult failures "the completed healthy exchange" outcome
          fun result => failures.eq "the response status" (some 200)
            (some result.status.code)) && ok
        pure ok

/-- C2: the response head, body, trailer and a raw obs-text octet survive the exchange. -/
def responseFieldsCase (build : PeerBuild) : IO Bool :=
  runCase "h2-response-fields" fun failures => do
    let raw := String.singleton (Char.ofNat 0x80)
    let rawHeader := Http.Header.ofValid "x-octet" raw (by decide)
    let trailerHeader := Http.Header.ofValid "x-tail" "done" (by decide)
    loopbackExchange build "response-fields" (requestFor "/response-fields")
        fun outcome _ =>
      expectResult failures "the response-fields exchange" outcome fun result => do
        let mut ok := true
        ok := (← failures.eq "the response status" (some 200)
          (some result.status.code)) && ok
        ok := (← failures.eqHeaders "the response headers" #[rawHeader]
          result.headers) && ok
        ok := (← failures.eqBytes "the response body" "hello".toUTF8
          result.body) && ok
        ok := (← failures.eqHeaders "the response trailers" #[trailerHeader]
          result.trailers) && ok
        pure ok

/-- C3: a DATA frame with PADDED and an empty payload is a typed malformed-frame refusal. -/
def malformedFrameCase (build : PeerBuild) : IO Bool :=
  runCase "h2-malformed-frame" fun failures => do
    loopbackExchange build "malformed-padded-data" (requestFor "/malformed")
        fun outcome _ =>
      expectError failures "the malformed frame refusal"
        (.protocol (.malformedFrame (.invalidPadding 0 0))) outcome

/-- C4: a server SETTINGS acknowledgement in the initial position is refused. -/
def unexpectedSettingsAckCase (build : PeerBuild) : IO Bool :=
  runCase "h2-unexpected-settings-ack" fun failures => do
    loopbackExchange build "unexpected-settings-ack" (requestFor "/settings-ack")
        fun outcome _ =>
      expectError failures "the unexpected SETTINGS acknowledgement refusal"
        (.protocol .unexpectedSettingsAck) outcome

/-- C4b: a server SETTINGS carrying ENABLE_PUSH is refused with the parameter's typed value. -/
def forbiddenServerSettingCase (build : PeerBuild) : IO Bool :=
  runCase "h2-forbidden-server-setting" fun failures => do
    loopbackExchange build "forbidden-enable-push" (requestFor "/enable-push")
        fun outcome _ =>
      expectError failures "the forbidden SETTINGS refusal"
        (.protocol (.forbiddenSetting .enablePush 1)) outcome

/-- C5: RST_STREAM on stream 1 preserves its error code in the typed refusal. -/
def resetStreamCase (build : PeerBuild) : IO Bool :=
  runCase "h2-reset-stream" fun failures => do
    loopbackExchange build "reset-then-response" (requestFor "/reset")
        fun outcome _ =>
      expectError failures "the RST_STREAM refusal"
        (.protocol (.reset 8)) outcome

/-- C6: an HPACK indexed representation naming index zero is a typed HPACK refusal. -/
def invalidHpackCase (build : PeerBuild) : IO Bool :=
  runCase "h2-invalid-hpack" fun failures => do
    loopbackExchange build "invalid-hpack-zero-index" (requestFor "/invalid-hpack")
        fun outcome _ =>
      expectError failures "the invalid HPACK refusal"
        (.hpack (.invalidIndex 0)) outcome

/-- C7-write: a carrier write failure keeps its typed cause, and no read is performed. -/
def carrierWriteErrorCase : IO Bool :=
  runCase "h2-carrier-write-error" fun failures => do
    let reads ← IO.mkRef 0
    let carrier : Http.H2.Carrier := {
      write := fun _ => pure (.error (.writeFailed "scripted write failure"))
      read := fun _ => do
        reads.modify fun count => count + 1
        pure (.error (.readFailed "the read callback must not run")) }
    let outcome ← Http.H2.exchange carrier (requestFor "/write-error")
    let mut ok := true
    ok := (← expectError failures "the carrier write refusal"
      (.transport (.writeFailed "scripted write failure")) outcome) && ok
    ok := (← failures.eq "the read callback was not called" 0 (← reads.get)) && ok
    pure ok

/-- C7-read: a carrier read failure keeps its typed cause after the valid server SETTINGS. -/
def carrierReadErrorCase : IO Bool :=
  runCase "h2-carrier-read-error" fun failures => do
    let settingsBytes ←
      match Http.H2.Codec.Settings.frame #[] with
      | .ok frame =>
        match Http.H2.Codec.encode frame with
        | .ok bytes => pure bytes
        | .error error => throw (IO.userError s!"the SETTINGS frame did not encode: {reprStr error}")
      | .error error => throw (IO.userError s!"the SETTINGS frame did not build: {reprStr error}")
    let buffer ← IO.mkRef settingsBytes
    let carrier : Http.H2.Carrier := {
      write := fun _ => pure (.ok ())
      read := fun count => do
        let remaining ← buffer.get
        if remaining.isEmpty then
          pure (.error (.readFailed "scripted read failure"))
        else do
          let take := min count 4
          let chunk := remaining.extract 0 take
          buffer.set (remaining.extract take remaining.size)
          pure (.ok chunk) }
    let outcome ← Http.H2.exchange carrier (requestFor "/read-error")
    expectError failures "the carrier read refusal"
      (.transport (.readFailed "scripted read failure")) outcome

/-- C8: a trailing block's dynamic-table reference reads the table the earlier block filled. -/
def dynamicTableOrderCase (build : PeerBuild) : IO Bool :=
  runCase "h2-dynamic-table-order" fun failures => do
    let ordered := Http.Header.ofValid "x-ordered" "first" (by decide)
    loopbackExchange build "ordered-dynamic-table" (requestFor "/ordered")
        fun outcome _ =>
      expectResult failures "the dynamic-table exchange" outcome fun result => do
        let mut ok := true
        ok := (← failures.eqHeaders "the inserted response header" #[ordered]
          result.headers) && ok
        ok := (← failures.eqHeaders "the referenced trailing header" #[ordered]
          result.trailers) && ok
        pure ok

/-- C13: an `https` request scheme is emitted unchanged on a caller-carried connection, with
no TLS handshake or socket in the case. -/
def httpsSchemeCase : IO Bool :=
  runCase "h2-https-scheme" fun failures => do
    let request : Http.Request := {
      url := { scheme := "https", host := "example.test", path := "/secure" } }
    let statusBlock :=
      (Http.H2.Codec.Hpack.encodeHeaderList
        #[⟨":status".toUTF8, "200".toUTF8⟩] .empty .withoutIndexing false).1
    let settingsFrame ←
      match Http.H2.Codec.Settings.frame #[] with
      | .ok frame => pure frame
      | .error error => throw (IO.userError s!"the SETTINGS frame did not build: {reprStr error}")
    let settingsBytes ←
      match Http.H2.Codec.encode settingsFrame with
      | .ok bytes => pure bytes
      | .error error => throw (IO.userError s!"the SETTINGS frame did not encode: {reprStr error}")
    let responseFrame : Http.H2.Codec.Frame :=
      ⟨.headers,
        Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
          Http.H2.Codec.Flags.endStream,
        1, statusBlock⟩
    let responseBytes ←
      match Http.H2.Codec.encode responseFrame with
      | .ok bytes => pure bytes
      | .error error => throw (IO.userError s!"the response frame did not encode: {reprStr error}")
    let buffer ← IO.mkRef (settingsBytes ++ responseBytes)
    let captured ← IO.mkRef ByteArray.empty
    let carrier : Http.H2.Carrier := {
      write := fun bytes => do
        captured.modify fun seen => seen ++ bytes
        pure (.ok ())
      read := fun count => do
        let remaining ← buffer.get
        let take := min count remaining.size
        buffer.set (remaining.extract take remaining.size)
        pure (.ok (remaining.extract 0 take)) }
    let outcome ← Http.H2.exchange carrier request
    expectResult failures "the caller-carried https exchange" outcome fun _ => do
      match emittedRequestFields? (← captured.get) with
      | .error error => do
        failures.add "the emitted request field block decodes" error
        pure false
      | .ok fields => do
        failures.eq "the emitted :scheme follows Request.url.scheme"
          request.url.scheme ((fieldValue? fields ":scheme").getD "<absent>")

/-- C14: GOAWAY is a typed refusal that preserves its error code and last-stream identifier. -/
def goAwayCase (build : PeerBuild) : IO Bool :=
  runCase "h2-goaway" fun failures => do
    loopbackExchange build "goaway" (requestFor "/goaway") fun outcome _ =>
      expectError failures "the GOAWAY refusal"
        (.protocol (.goAway 8 1)) outcome

/-- C15: a PING that arrives while a response header block is still open is refused, because
only CONTINUATION may follow a HEADERS block until END_HEADERS. -/
def continuationInterleavedPingCase (build : PeerBuild) : IO Bool :=
  runCase "h2-continuation-interleaved-ping" fun failures => do
    loopbackExchange build "interleaved-ping" (requestFor "/interleaved-ping")
        fun outcome _ =>
      expectError failures "the interleaved PING refusal"
        (.protocol (.unexpectedFrame .ping 0)) outcome

/-- C16: a request carrying whole-body bytes, or a body source, is refused at the public
exchange before the caller's Carrier sees any write or read. The bodyless request through a
fresh recording Carrier completes and advances both counters, so the zero counters above are
the absence and not a dead detector. -/
def bodyRefusalCase : IO Bool :=
  runCase "h2-unsupported-request-body" fun failures => do
    let script ← do
      let settings ← emptySettingsBytes
      let response ← okResponseBytes
      pure (settings ++ response)
    let expected : Http.H2.ExchangeError :=
      .unsupportedRequest "the one-stream exchange sends no request body"
    let bodyRequest : Http.Request :=
      { requestFor "/body" with body := "a request body".toUTF8 }
    let sourceRequest : Http.Request :=
      { requestFor "/body-source" with
        bodySource := some {
          length := some 0
          openReader := pure { next := pure .end } } }
    let bodyCarrier ← recordingCarrier script
    let bodyOutcome ← Http.H2.exchange bodyCarrier.carrier bodyRequest
    let sourceCarrier ← recordingCarrier script
    let sourceOutcome ← Http.H2.exchange sourceCarrier.carrier sourceRequest
    let bodyWrites ← bodyCarrier.writes.get
    let bodyReads ← bodyCarrier.reads.get
    let sourceWrites ← sourceCarrier.writes.get
    let sourceReads ← sourceCarrier.reads.get
    let controlCarrier ← recordingCarrier script
    let controlOutcome ← Http.H2.exchange controlCarrier.carrier (requestFor "/bodyless")
    let controlWrites ← controlCarrier.writes.get
    let controlReads ← controlCarrier.reads.get
    let mut ok := true
    ok := (← expectError failures "the whole-body request refusal" expected bodyOutcome) && ok
    ok := (← failures.eq "the whole-body request wrote no Carrier octets" 0 bodyWrites) && ok
    ok := (← failures.eq "the whole-body request read no Carrier octets" 0 bodyReads) && ok
    ok := (← expectError failures "the body-source request refusal" expected sourceOutcome) && ok
    ok := (← failures.eq "the body-source request wrote no Carrier octets" 0 sourceWrites) && ok
    ok := (← failures.eq "the body-source request read no Carrier octets" 0 sourceReads) && ok
    ok := (← expectResult failures "the bodyless control exchange" controlOutcome
      fun result => failures.eq "the control response status" (some 200)
        (some result.status.code)) && ok
    ok := (← failures.true "the control Carrier wrote octets" (0 < controlWrites)) && ok
    ok := (← failures.true "the control Carrier read octets" (0 < controlReads)) && ok
    pure ok

/-- C17: a request whose header block encodes to 16,385 octets is refused once the server's
SETTINGS has been acknowledged, before any request HEADERS octet is written. The equal-length
small request through a fresh recording Carrier emits a request HEADERS frame, so the captured
setup bytes and the absent HEADERS above are observable at the public boundary. -/
def oversizedHeaderCase : IO Bool :=
  runCase "h2-oversized-request-header-block" fun failures => do
    let script ← do
      let settings ← emptySettingsBytes
      let response ← okResponseBytes
      pure (settings ++ response)
    let largeValue := String.ofList (List.replicate 16361 'a')
    let largeHeader ←
      match Http.Header.of? "x-large" largeValue with
      | .ok header => pure header
      | .error error =>
        throw (IO.userError s!"the oversized request header did not build: {reprStr error}")
    let largeRequest : Http.Request :=
      { method := .get
        url := { scheme := "http", host := "h2.test", path := "/" }
        headers := #[largeHeader] }
    let expected : Http.H2.ExchangeError :=
      .unsupportedRequest
        "the request header block is 16385 octets, above the server's 16384-octet frame limit"
    let largeCarrier ← recordingCarrier script
    let largeOutcome ← Http.H2.exchange largeCarrier.carrier largeRequest
    let captured ← largeCarrier.captured.get
    let expectedSetup ← do
      let clientSettings ← clientSettingsBytes
      let ack ← encodedFrame Http.H2.Codec.Settings.ackFrame
      pure (Http.H2.connectionPreface ++ clientSettings ++ ack)
    let frames ←
      match decodeFrames captured Http.H2.connectionPreface.size #[]
          Http.H2.Codec.maxFramePayload with
      | .ok frames => pure frames
      | .error error => do
        failures.add "the captured setup stream decodes" error
        pure (#[] : Array Http.H2.Codec.Frame)
    let controlCarrier ← recordingCarrier script
    let controlOutcome ← Http.H2.exchange controlCarrier.carrier (requestFor "/small")
    let controlCaptured ← controlCarrier.captured.get
    let controlFrames ←
      match decodeFrames controlCaptured Http.H2.connectionPreface.size #[] with
      | .ok frames => pure frames
      | .error error => do
        failures.add "the control stream decodes" error
        pure (#[] : Array Http.H2.Codec.Frame)
    let controlHeaders? := findFrame? controlFrames .headers 1
    let mut ok := true
    ok := (← expectError failures "the oversized request refusal" expected largeOutcome) && ok
    ok := (← failures.eqBytes "the refused exchange wrote only the setup bytes"
      expectedSetup captured) && ok
    ok := (← failures.eq "the refused exchange wrote two setup frames" 2 frames.size) && ok
    ok := (← failures.true "the client SETTINGS frame comes first"
      (match frames[0]? with
       | some frame =>
           frame.frameType == .settings && frame.streamId == 0
             && !Http.H2.Codec.Flags.has frame.flags .ack
       | none => false)) && ok
    ok := (← failures.true "the server SETTINGS acknowledgement comes next"
      (match frames[1]? with
       | some frame =>
           frame.frameType == .settings && frame.streamId == 0
             && Http.H2.Codec.Flags.has frame.flags .ack
       | none => false)) && ok
    ok := (← failures.true "the refused exchange wrote no request HEADERS"
      (findFrame? frames .headers 1).isNone) && ok
    ok := (← expectResult failures "the small-request control exchange" controlOutcome
      fun result => failures.eq "the control response status" (some 200)
        (some result.status.code)) && ok
    ok := (← failures.true "the control exchange wrote a request HEADERS frame"
      controlHeaders?.isSome) && ok
    match controlHeaders? with
    | some frame =>
      ok := (← failures.true "the control request HEADERS end the stream"
        (Http.H2.Codec.Flags.has frame.flags .endStream)) && ok
    | none => pure ()
    pure ok

/-- Run every H2 case against one compiled peer binary. The binary's temporary directory is
removed after the cases, and its absence is checked. -/
def run : IO Bool := do
  let fixturesDir ← locatePeerFixtures
  let build ← buildPeer fixturesDir
  let ok ← SuitePeer.withCleanup (do
    let mut ok := true
    ok := (← requestFieldsCase build) && ok
    ok := (← responseFieldsCase build) && ok
    ok := (← malformedFrameCase build) && ok
    ok := (← unexpectedSettingsAckCase build) && ok
    ok := (← forbiddenServerSettingCase build) && ok
    ok := (← resetStreamCase build) && ok
    ok := (← invalidHpackCase build) && ok
    ok := (← carrierWriteErrorCase) && ok
    ok := (← carrierReadErrorCase) && ok
    ok := (← dynamicTableOrderCase build) && ok
    ok := (← httpsSchemeCase) && ok
    ok := (← goAwayCase build) && ok
    ok := (← continuationInterleavedPingCase build) && ok
    ok := (← bodyRefusalCase) && ok
    ok := (← oversizedHeaderCase) && ok
    pure ok) #[("H2 peer build directory", SuitePeer.removeTemp build.tempDir)]
  if ← System.FilePath.pathExists build.tempDir then do
    IO.println
      "FAIL h2-peer-cleanup: the temporary peer build directory was not removed"
    pure false
  else
    pure ok

end SuiteH2
