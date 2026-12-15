/-
  The HTTP/2 protocol cases.

  Every case is an HTTP caller acting at a public HTTP/2 boundary: either the retained one-shot
  `Http.H2.exchange` — a `Carrier` the caller supplies plus a request — or the
  `Http.H2.Multiplexer` handle boundary, where one connection carries several streams and each
  `StreamHandle` reports its own outcome. The loopback cases carry an exchange to a tracked peer
  compiled into a temporary directory, bound only to `127.0.0.1` on an ephemeral port, and
  stopped and removed after the case. The scripted `h2-peer.c` peer selects its response by its
  mode argument, not by the request target, so a case can assert an emitted field independently
  of what the peer serves. The in-memory cases use a deterministic duplex byte carrier and reach
  no socket, clock, or external service.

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
    two-stream-interleaved   read two request HEADERS, then interleave a 200 and a 201 response
                             across the two stream identifiers
    two-stream-cancel        the same two requests and the first stream's 200 head, wait for the
                             client's RST_STREAM for the first stream, send a late HEADERS block
                             on it that inserts a dynamic-table entry, then the second stream's
                             201 head referencing that entry and its END_STREAM DATA
    two-stream-deadline      the same two requests and heads, wait for the client's deadline
                             RST_STREAM, then a late DATA frame for the first stream and the
                             second stream's END_STREAM DATA
    two-stream-goaway        two request HEADERS, then GOAWAY with error code 11 and last-stream
                             identifier 1 while both streams are still active
    two-stream-reset         two request HEADERS, then RST_STREAM for the first stream with code
                             7 and a complete 201 response on the second
    mux-single               one request HEADERS, then a complete 200 response
    mux-receive-window       one request HEADERS, then a 200 head and 70,000 wire DATA octets:
                             the first padded, 69,992 application octets, with the final 4,465
                             octets released only after the client returned enough stream and
                             connection WINDOW_UPDATE credit before its PING acknowledgement
    settings-omit-max-frame  initial SETTINGS advertising MAX_FRAME_SIZE 32,768, then a later
                             SETTINGS omitting it once the first is acknowledged; the first
                             response follows that update's acknowledgement, and the second
                             request is one 16,385-octet HEADERS frame on stream 3, which the
                             peer answers with a 201 head and `frame-size-preserved`

  The `h2-nghttp2-multistream` case uses a second peer source,
  `fixtures/h2/h2-nghttp2-peer.c`. That peer performs no framing itself: libnghttp2 consumes the
  client's frames and produces both response streams, so the case checks the client against an
  independent implementation. It is compiled with the `pkg-config` flags the development shell
  reports for `libnghttp2`.

  The TLS modes take the certificate and key after the mode. The peer completes a verified
  handshake, prints `ALPN <protocol>` (or `ALPN none`), and then behaves as its mode names:
    tls-h2-response          select h2 and serve a 200 head, `hello` body and `x-tail: done`
    tls-h2-close             select h2 and wait for the client to close, then report the octet
                             count it received
    tls-h3                   select h3 and wait for the client
    tls-h1                   select http/1.1 and serve the fixed HTTP/1.1 200 response
    tls-no-alpn              select no protocol and serve the fixed HTTP/1.1 200 response
-/
import Http.H2
import Http.H2Driver
import TransportStd
import SuiteReport
import Peer

open SuiteReport
open Http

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
suite's: `cc -O2 -std=c11 -Wall -Wextra -pthread`, with the OpenSSL libraries the TLS modes
link. -/
def buildPeer (fixturesDir : System.FilePath) : IO PeerBuild := do
  let tempDir ← IO.FS.createTempDir
  let executable := tempDir / "h2-peer"
  let source := fixturesDir / "h2-peer.c"
  let compiled ←
    try
      IO.Process.output {
        cmd := "cc"
        args := #["-O2", "-std=c11", "-Wall", "-Wextra", "-pthread",
          "-o", executable.toString, source.toString, "-lssl", "-lcrypto"] }
    catch error => do
      SuitePeer.throwAfterCleanup
        s!"cc could not be started for the H2 fixture peer: {error}"
        (SuitePeer.removeTemp tempDir)
  if compiled.exitCode != 0 then do
    SuitePeer.throwAfterCleanup
      s!"cc failed to build the H2 fixture peer: {compiled.stderr.trimAscii.toString}"
      (SuitePeer.removeTemp tempDir)
  pure { executable, tempDir }

/-- The compile and link flags the development shell's `pkg-config` reports for `libnghttp2`.
The check never hard-codes a store path, so the peer links the library the shell exposes. -/
def nghttp2PkgConfigFlags : IO (Array String) := do
  let output ←
    try
      IO.Process.output {
        cmd := "pkg-config"
        args := #["--cflags", "--libs", "libnghttp2"] }
    catch error =>
      throw (IO.userError
        s!"pkg-config could not be started for libnghttp2: {error}; run this check through the repository flake")
  if output.exitCode != 0 then
    throw (IO.userError
      s!"pkg-config reported no libnghttp2 flags: {output.stderr.trimAscii.toString}")
  let flags := (output.stdout.trimAscii.toString.replace "\n" " ").splitOn " "
  pure (flags.filter fun flag => !flag.isEmpty).toArray

/-- Compile the independent `libnghttp2`-linked peer into a fresh temporary directory. Its
source does no HTTP/2 framing itself: the library consumes the client's frames and produces the
responses. The flags come from the shell's `pkg-config`, not a store path. -/
def buildNghttp2Peer (fixturesDir : System.FilePath) : IO PeerBuild := do
  let flags ← nghttp2PkgConfigFlags
  let tempDir ← IO.FS.createTempDir
  let executable := tempDir / "h2-nghttp2-peer"
  let source := fixturesDir / "h2-nghttp2-peer.c"
  let compiled ←
    try
      IO.Process.output {
        cmd := "cc"
        args := #["-O2", "-std=c11", "-Wall", "-Wextra", "-pthread",
          "-o", executable.toString, source.toString] ++ flags }
    catch error => do
      SuitePeer.throwAfterCleanup
        s!"cc could not be started for the nghttp2 fixture peer: {error}"
        (SuitePeer.removeTemp tempDir)
  if compiled.exitCode != 0 then do
    SuitePeer.throwAfterCleanup
      s!"cc failed to build the nghttp2 fixture peer: {compiled.stderr.trimAscii.toString}"
      (SuitePeer.removeTemp tempDir)
  pure { executable, tempDir }

/-- One running peer instance: its loopback port, its next structured report line, and the
action that kills and reaps it. Only the TLS modes print a report after `PORT`. -/
structure PeerInstance where
  port : Nat
  /-- The peer's next line after `PORT`: `ALPN <protocol>`, `CLOSED <octets>`, or an error. -/
  reportLine : IO String
  stop : IO Unit

/-- Start one peer instance in `mode` and return its loopback port. The peer prints exactly
`PORT <n>`; any other line, or a zero port, is a setup failure. A TLS mode takes the certificate
and key paths as its two further arguments. -/
def startPeer (build : PeerBuild) (mode : String)
    (tls : Option (String × String) := none) : IO PeerInstance := do
  let extra := match tls with
    | some (certificate, key) => #[certificate, key]
    | none => #[]
  let child ←
    try
      IO.Process.spawn {
        cmd := build.executable.toString
        args := #[mode] ++ extra
        stdin := .null
        stdout := .piped
        stderr := .null }
    catch error =>
      throw (IO.userError s!"the H2 fixture peer could not be started: {error}")
  let stdout := child.stdout
  let line ←
    try
      SuitePeer.readLineFrom stdout 128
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
    else pure ()
    pure { port := port, reportLine := (do pure ((← SuitePeer.readLineFrom stdout 128).trimAscii.toString)), stop := SuitePeer.stopChild child }
  | none => do
    try SuitePeer.stopChild child catch _ => pure ()
    throw (IO.userError
      s!"the H2 fixture peer printed {reprStr text} instead of a port line")

/-- Serve one exchange against a fresh peer instance and always stop it. -/
def withPeer (build : PeerBuild) (mode : String) (body : Nat → IO Bool)
    (tls : Option (String × String) := none) : IO Bool := do
  let peer ← startPeer build mode tls
  SuitePeer.withCleanup (body peer.port) #[("H2 fixture peer", peer.stop)]

/-- Serve one verified TLS exchange against a fresh peer instance, handing the case the peer's
report line so it can bind the negotiated protocol to its own exchange. -/
def withTlsPeer (build : PeerBuild) (mode : String) (certificate key : String)
    (body : Nat → IO String → IO Bool) : IO Bool := do
  let peer ← startPeer build mode (some (certificate, key))
  SuitePeer.withCleanup (body peer.port peer.reportLine) #[("H2 TLS fixture peer", peer.stop)]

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

/-- The direction one frame crossed the caller's `Carrier` boundary. -/
inductive MuxTraceDirection where
  | inbound
  | outbound
  deriving BEq, Repr

/-- One observation at the caller's `Carrier` boundary: a decoded frame, or a byte span that did
not decode as a frame. Every observation shares one trace, so the array order is the order the
boundary observed them. -/
inductive MuxTraceEvent where
  | frame (direction : MuxTraceDirection) (frame : Http.H2.Codec.Frame)
  | undecodable (detail : String)

/-- The frames decoded from the front of a byte span and the octets they occupy. A malformed frame
is recorded as an `undecodable` event and stops the scan; a trailing incomplete frame is left for
the next read. -/
structure TraceScan where
  events : Array MuxTraceEvent := #[]
  consumed : Nat := 0
  failure : Option String := none

/-- Decode every complete frame in `bytes` from `offset`, in order. -/
partial def scanTraceFrames (bytes : ByteArray) (offset : Nat)
    (direction : MuxTraceDirection) (scan : TraceScan) : TraceScan :=
  if offset >= bytes.size then
    scan
  else
    match Http.H2.Codec.decode bytes offset Http.H2.Codec.defaultMaxFrameSize with
    | .ok (frame, next) =>
        scanTraceFrames bytes next direction
          { scan with events := scan.events.push (.frame direction frame), consumed := next }
    | .error (Http.H2.Codec.FrameError.incompleteHeader) => scan
    | .error (Http.H2.Codec.FrameError.incompletePayload _ _) => scan
    | .error error =>
        { scan with
          events := scan.events.push (.undecodable
            s!"the frame at octet {offset} did not decode: {reprStr error}") }

/-- The ordered Carrier's inbound finalization step: a still-buffered partial frame tail is
recorded as an `undecodable` event, so a trace snapshotted after the multiplexer's handles
complete cannot silently omit a truncated frame. The truncated-frame control applies this same
function to its own pending buffer. -/
def finalizeInboundTail (record : MuxTraceEvent → IO Unit)
    (pending : Std.Mutex ByteArray) : IO Unit := do
  let rest ← pending.atomically do get
  if !rest.isEmpty then
    record (.undecodable
      s!"a partial inbound frame of {rest.size} octets remained buffered")

/-- The caller's ordered Carrier and its inbound finalization step. `finalizeInbound` records a
still-buffered partial inbound frame as an `undecodable` event, so a trace snapshotted after the
multiplexer's handles complete cannot silently omit a truncated frame tail. -/
structure OrderedCarrier where
  carrier : Http.H2.Carrier
  finalizeInbound : IO Unit

/-- The caller's `Carrier` over one loopback socket, with every complete frame recorded in one
ordered trace at the boundary: an outbound frame at `write` entry before its octets are forwarded,
and an inbound frame once its last octet has arrived but before any of them are handed to the
reader. Inbound chunks are buffered until they form a complete frame, so the reader's own chunk
boundary is preserved. The pending tail is guarded by a mutex, so `finalizeInbound` observes the
same buffer the reader filled without a sleep or elapsed-time assumption. -/
def orderedSocketCarrier (client : Std.Async.TCP.Socket.Client)
    (trace : IO.Ref (Array MuxTraceEvent)) : IO OrderedCarrier := do
  let ready ← IO.mkRef (ByteArray.empty : ByteArray)
  let pending ← Std.Mutex.new (ByteArray.empty : ByteArray)
  let traceLock ← Std.Mutex.new ()
  let record : MuxTraceEvent → IO Unit := fun event =>
    traceLock.atomically do
      trace.modify fun events => events.push event
  let recordAll (events : Array MuxTraceEvent) : IO Unit := do
    for event in events do
      record event
  let finalizeInbound : IO Unit := finalizeInboundTail record pending
  let carrier : Http.H2.Carrier := {
    write := fun bytes => do
      let skip :=
        if bytes.size >= clientPreface.size
            && bytes.extract 0 clientPreface.size == clientPreface then
          clientPreface.size
        else
          0
      let scan := scanTraceFrames bytes skip .outbound {}
      recordAll scan.events
      try
        Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client bytes)
        pure (.ok ())
      catch error =>
        pure (.error (.writeFailed (toString error)))
    read := fun count => do
      try
        let mut out ← ready.get
        let mut closed := false
        while out.isEmpty && !closed do
          match ← Std.Async.Async.block
              (Std.Async.TCP.Socket.Client.recv? client 65536) with
          | none => do
              closed := true
              let rest ← pending.atomically do
                let bytes ← get
                set ByteArray.empty
                pure bytes
              if !rest.isEmpty then
                record (.undecodable
                  s!"the peer closed with {rest.size} octets of a partial frame")
          | some chunk => do
              let (buffered, scan) ← pending.atomically do
                let bytes := (← get) ++ chunk
                let scan := scanTraceFrames bytes 0 .inbound {}
                set (bytes.extract scan.consumed bytes.size)
                pure (bytes, scan)
              recordAll scan.events
              ready.set (buffered.extract 0 scan.consumed)
              match scan.failure with
              | some detail => do
                  pending.atomically do set ByteArray.empty
                  throw (IO.userError detail)
              | none => pure ()
              out ← ready.get
        let take := min count out.size
        ready.set (out.extract take out.size)
        pure (.ok (out.extract 0 take))
      catch error =>
        pure (.error (.readFailed (toString error))) }
  pure { carrier, finalizeInbound }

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

/-- The client frames of a captured stream, decoded from after the connection preface. -/
def clientFrames (captured : ByteArray) : Except String (Array Http.H2.Codec.Frame) :=
  decodeFrames captured Http.H2.connectionPreface.size #[]

/-- The request DATA frames of a captured client stream: the preface-relative `clientFrames`
decode, filtered by frame type. Every no-request-DATA assertion and its positive control go
through this one detector. -/
def clientDataFrames (captured : ByteArray) : Except String (Array Http.H2.Codec.Frame) := do
  let frames ← clientFrames captured
  pure (frames.filter fun frame => frame.frameType == .data)

/-- A valid DATA frame on stream 1 with a nonempty payload, encoded after the connection
preface. The frame is test-local, so a case can exercise the DATA detector while a DATA frame
is present before it asserts that a capture carries none. -/
def dataDetectorControlBytes : IO ByteArray := do
  let frame : Http.H2.Codec.Frame :=
    ⟨.data, Http.H2.Codec.Flags.endStream, 1, "control-data".toUTF8⟩
  pure (Http.H2.connectionPreface ++ (← encodedFrame frame))

/-- Assert that a capture carries no request DATA, after the same detector found exactly one
DATA frame in the test-local control within this run. -/
def expectNoRequestData (failures : Failures) (label : String)
    (captured : ByteArray) : IO Bool := do
  let mut ok := true
  let control ←
    match clientDataFrames (← dataDetectorControlBytes) with
    | .ok frames => pure frames
    | .error error => do
      failures.add "the DATA detector control decodes" error
      pure (#[] : Array Http.H2.Codec.Frame)
  ok := (← failures.eq "the DATA detector finds the control DATA frame"
    1 control.size) && ok
  let data ←
    match clientDataFrames captured with
    | .ok frames => pure frames
    | .error error => do
      failures.add s!"{label}: the captured frames decode" error
      pure (#[] : Array Http.H2.Codec.Frame)
  ok := (← failures.eq label 0 data.size) && ok
  pure ok

/-- The captured client RST_STREAM frames. -/
def requestResetFrames (captured : ByteArray) :
    Except String (Array Http.H2.Codec.Frame) := do
  let frames ← clientFrames captured
  pure (frames.filter fun frame => frame.frameType == .rstStream)

/-- Start a multiplexer over one loopback peer, hand it and the caller's recorded octets to
`body`, and always shut the connection down and stop the peer. A handshake refusal is recorded
and the peer is stopped without running `body`. -/
def withMuxPeer (build : PeerBuild) (failures : Failures) (mode : String)
    (body : Http.H2.Multiplexer → IO.Ref ByteArray → IO Bool) : IO Bool := do
  withPeer build mode fun port => do
    let captured ← IO.mkRef ByteArray.empty
    let client ← connectTo port
    let ok ←
      match ← Http.H2.Multiplexer.new (socketCarrier client (some captured)) with
      | .error error => do
        failures.add "the multiplexer connection" (reprStr error)
        pure false
      | .ok mux => body mux captured
    try
      Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown client)
    catch _ => pure ()
    pure ok

/-- Start a multiplexer over one loopback peer with the ordered Carrier, hand it, the trace and the
inbound finalization step to `body`, and always shut the connection down and stop the peer. A
handshake refusal is recorded and the peer is stopped without running `body`. -/
def withOrderedMuxPeer (build : PeerBuild) (failures : Failures) (mode : String)
    (body : Http.H2.Multiplexer → IO.Ref (Array MuxTraceEvent) → IO Unit → IO Bool) :
    IO Bool := do
  withPeer build mode fun port => do
    let trace ← IO.mkRef (#[] : Array MuxTraceEvent)
    let client ← connectTo port
    let ordered ← orderedSocketCarrier client trace
    let ok ←
      match ← Http.H2.Multiplexer.new ordered.carrier with
      | .error error => do
        failures.add "the multiplexer connection" (reprStr error)
        pure false
      | .ok mux => body mux trace ordered.finalizeInbound
    try
      Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown client)
    catch _ => pure ()
    pure ok

/-- Submit one bodyless request, recording a typed refusal instead of a handle. -/
def submitOne (failures : Failures) (mux : Http.H2.Multiplexer) (path : String) :
    IO (Option Http.H2.StreamHandle) := do
  match ← Http.H2.Multiplexer.submit mux (requestFor path) with
  | .ok handle => pure (some handle)
  | .error error => do
    failures.add s!"the submission of {path}" (reprStr error)
    pure none

/-- Submit two bodyless requests on the same connection. -/
def submitTwo (failures : Failures) (mux : Http.H2.Multiplexer)
    (first second : String) :
    IO (Option Http.H2.StreamHandle × Option Http.H2.StreamHandle) := do
  let one ← submitOne failures mux first
  let two ← submitOne failures mux second
  pure (one, two)

/-- Record a stream submission's typed refusal, or the handle that replaced it. -/
def expectSubmitError (failures : Failures) (label : String)
    (expected : Http.H2.ExchangeError)
    (outcome : Except Http.H2.ExchangeError Http.H2.StreamHandle) : IO Bool :=
  match outcome with
  | .error actual => failures.eq label expected actual
  | .ok _ => do
    failures.add label "the submission returned a handle instead of the typed refusal"
    pure false

/-- Record a completed stream, or the typed stream outcome that replaced it. -/
def expectStreamResult (failures : Failures) (label : String)
    (outcome : Except Http.H2.StreamError Http.H2.Result)
    (check : Http.H2.Result → IO Bool) : IO Bool :=
  match outcome with
  | .error error => do
    failures.add label s!"the stream was refused: {repr error}"
    pure false
  | .ok result => check result

/-- Record a stream's terminal signal outcome, or the completed response that replaced it. -/
def expectStreamError (failures : Failures) (label : String)
    (expected : Http.H2.StreamError)
    (outcome : Except Http.H2.StreamError Http.H2.Result) : IO Bool :=
  match outcome with
  | .error actual => failures.eq label expected actual
  | .ok _ => do
    failures.add label "the stream completed instead of the typed outcome"
    pure false

/-- Record a `StreamHandle.cancel` or `StreamHandle.deadline` signal outcome. -/
def expectSignal (failures : Failures) (label : String)
    (outcome : Except Http.H2.StreamError Unit) : IO Bool :=
  match outcome with
  | .ok () => pure true
  | .error error => do
    failures.add label s!"the signal was refused: {repr error}"
    pure false

/-- The captured request frames of a multiplexed case: exactly two HEADERS frames on increasing
odd identifiers, each ending the header block and the stream, and no request DATA frame. The
DATA absence is checked by `expectNoRequestData`, which first validates its detector against a
valid DATA control. -/
def expectBodylessRequests (failures : Failures) (captured : ByteArray) : IO Bool := do
  let mut ok := true
  let frames ←
    match clientFrames captured with
    | .ok frames => pure frames
    | .error error => do
      failures.add "the captured request frames decode" error
      pure (#[] : Array Http.H2.Codec.Frame)
  let headers := frames.filter fun frame => frame.frameType == .headers
  ok := (← failures.eq "the captured request HEADERS count" 2 headers.size) && ok
  ok := (← failures.eq "the request HEADERS stream identifiers"
    (#[1, 3] : Array UInt32) (headers.map fun frame => frame.streamId)) && ok
  for frame in headers do
    ok := (← failures.true s!"stream {frame.streamId} request HEADERS end the stream"
      (Http.H2.Codec.Flags.has frame.flags .endStream)) && ok
    ok := (← failures.true s!"stream {frame.streamId} request HEADERS end the header block"
      (Http.H2.Codec.Flags.has frame.flags .endHeaders)) && ok
  ok := (← expectNoRequestData failures
    "the multiplexer emitted no request DATA" captured) && ok
  pure ok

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

/-- C14-mux: GOAWAY that arrives while two streams are active is the documented typed
connection-level failure for both handles, preserving the peer's error code and last-stream
identifier. The peer names last-stream identifier 1 while streams 1 and 3 are both open, so a
handle reporting a locally invented identifier does not pass. -/
def multiplexerGoAwayCase (build : PeerBuild) : IO Bool :=
  runCase "h2-multiplexer-goaway" fun failures => do
    withMuxPeer build failures "two-stream-goaway" fun mux _captured => do
      let mut ok := true
      let (first?, second?) ← submitTwo failures mux "/first" "/second"
      match first?, second? with
      | some first, some second => do
        ok := (← failures.eq "the first GOAWAY stream identifier" 1 first.streamId) && ok
        ok := (← failures.eq "the second GOAWAY stream identifier" 3 second.streamId) && ok
        ok := (← expectStreamError failures "the first active handle's GOAWAY outcome"
          (.protocol (.goAway 11 1)) (← first.await)) && ok
        ok := (← expectStreamError failures "the second active handle's GOAWAY outcome"
          (.protocol (.goAway 11 1)) (← second.await)) && ok
      | _, _ => pure ()
      pure ok

/-- C5-mux: the peer resets the first stream with code 7 and completes the second stream with
its own 201 response. The reset handle reports the typed reset code while the sibling handle
reports only its own response. -/
def multiplexerResetCase (build : PeerBuild) : IO Bool :=
  runCase "h2-multiplexer-reset" fun failures => do
    withMuxPeer build failures "two-stream-reset" fun mux _captured => do
      let mut ok := true
      let (first?, second?) ← submitTwo failures mux "/first" "/second"
      match first?, second? with
      | some first, some second => do
        ok := (← failures.eq "the reset stream identifier" 1 first.streamId) && ok
        ok := (← failures.eq "the surviving stream identifier" 3 second.streamId) && ok
        ok := (← expectStreamError failures "the reset handle's typed outcome"
          (.protocol (.reset 7)) (← first.await)) && ok
        ok := (← expectStreamResult failures "the surviving handle's response"
          (← second.await) fun result => do
            let mut ok := true
            ok := (← failures.eq "the surviving stream status" (some 201)
              (some result.status.code)) && ok
            ok := (← failures.eqBytes "the surviving stream body" "sibling".toUTF8
              result.body) && ok
            pure ok) && ok
      | _, _ => pure ()
      pure ok

/-- C5-independent: an independent peer linked against libnghttp2 serves two client-initiated
streams over one connection. The peer frames both responses through the library, and each public
handle reports the status and body bound to its own stream. -/
def nghttp2MultiStreamCase (build : PeerBuild) : IO Bool :=
  runCase "h2-nghttp2-multistream" fun failures => do
    withMuxPeer build failures "multi-stream" fun mux captured => do
      let mut ok := true
      let (first?, second?) ← submitTwo failures mux "/first" "/second"
      match first?, second? with
      | some first, some second => do
        ok := (← failures.eq "the independent peer's first stream identifier" 1
          first.streamId) && ok
        ok := (← failures.eq "the independent peer's second stream identifier" 3
          second.streamId) && ok
        ok := (← expectStreamResult failures "the independent peer's first response"
          (← first.await) fun result => do
            let mut ok := true
            ok := (← failures.eq "the independent peer's first status" (some 200)
              (some result.status.code)) && ok
            ok := (← failures.eqBytes "the independent peer's first body"
              "first".toUTF8 result.body) && ok
            pure ok) && ok
        ok := (← expectStreamResult failures "the independent peer's second response"
          (← second.await) fun result => do
            let mut ok := true
            ok := (← failures.eq "the independent peer's second status" (some 201)
              (some result.status.code)) && ok
            ok := (← failures.eqBytes "the independent peer's second body"
              "second".toUTF8 result.body) && ok
            pure ok) && ok
      | _, _ => pure ()
      ok := (← expectBodylessRequests failures (← captured.get)) && ok
      pure ok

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

/-- The absolute path of a dedicated test asset under `fixtures/h2`. -/
def tlsAsset (fixturesDir : System.FilePath) (name : String) : String :=
  (fixturesDir / name).toString

/-- The verified TLS configuration a case uses: the dedicated test CA, and the ALPN offer. -/
def tlsConfig (fixturesDir : System.FilePath) (alpn : Array String) :
    TransportStd.Config :=
  { tlsCaFile := some (tlsAsset fixturesDir "ca.crt"), tlsAlpn := alpn }

/-- A GET naming the test certificate's `localhost` authority on the peer's loopback port. -/
def tlsRequestFor (port : Nat) (path : String := "/") : Http.Request :=
  { method := .get
    url := { scheme := "https", host := "localhost", port := some port, path } }

/-- Every event the one-shot exchange delivers, up to completion or a typed failure. -/
partial def collectEvents (exchange : TransportStd.Exchange)
    (events : Array TransportStd.Event) (fuel : Nat) :
    IO (Except TransportStd.Error (Array TransportStd.Event)) := do
  if fuel == 0 then
    pure (.ok events)
  else
    match ← TransportStd.nextEvent exchange with
    | .error error => pure (.error error)
    | .ok none => pure (.ok events)
    | .ok (some event) => collectEvents exchange (events.push event) (fuel - 1)

/-- The response head among the delivered events. -/
def headOf? (events : Array TransportStd.Event) : Option Http.Wire.ResponseHead :=
  events.findSome? fun event =>
    match event with
    | .head head => some head
    | _ => none

/-- The body bytes across the delivered chunks. -/
def bodyBytesOf (events : Array TransportStd.Event) : ByteArray :=
  events.foldl (fun accumulated event =>
    match event with
    | .body bytes => accumulated ++ bytes
    | _ => accumulated) .empty

/-- The trailer section among the delivered events. -/
def trailersOf? (events : Array TransportStd.Event) : Option (Array Http.Header) :=
  events.findSome? fun event =>
    match event with
    | .trailers fields => some fields
    | _ => none

/-- Whether the last delivered event is the completion event. -/
def lastIsComplete (events : Array TransportStd.Event) : Bool :=
  match events[events.size - 1]? with
  | some .complete => true
  | _ => false

/-- Record the delivered response of an HTTP/1.1 exchange: a `200` head, the fixed `hello`
body, and completion. -/
def expectHttp1Hello (failures : Failures) (label : String)
    (events : Array TransportStd.Event) : IO Bool := do
  let mut ok := true
  let head? := headOf? events
  ok := (← failures.true s!"{label}: the response head arrives" head?.isSome) && ok
  match head? with
  | some head => do
    ok := (← failures.eq s!"{label}: the response version"
      ({ major := 1, minor := some 1 } : Http.Version) head.version) && ok
    ok := (← failures.eq s!"{label}: the response status" (some 200)
      (some head.status.code)) && ok
  | none => pure ()
  ok := (← failures.eqBytes s!"{label}: the response body" "hello".toUTF8
    (bodyBytesOf events)) && ok
  ok := (← failures.true s!"{label}: the exchange completes"
    (lastIsComplete events)) && ok
  pure ok

/-- C1/C2: the one-shot `https` route negotiates `h2` with the verified loopback peer and
delivers the peer's fixed parsed response, while the peer's own `ALPN h2` report binds the
selection to that same exchange. -/
def tlsH2ResponseCase (build : PeerBuild) (fixturesDir : System.FilePath) : IO Bool :=
  runCase "h2-tls-one-shot-response" fun failures => do
    withTlsPeer build "tls-h2-response" (tlsAsset fixturesDir "server.crt")
        (tlsAsset fixturesDir "server.key") fun port reportLine => do
      let mut ok := true
      match ← TransportStd.exchange (tlsConfig fixturesDir #["h2"])
          (tlsRequestFor port "/h2") with
      | .error error => do
        failures.add "the negotiated h2 exchange" (toString error)
        ok := false
      | .ok stream => do
        let collected ← collectEvents stream #[] 1000
        let _ ← stream.close
        match collected with
        | .error error => do
          failures.add "the negotiated h2 exchange" (toString error)
          ok := false
        | .ok events => do
          let head? := headOf? events
          ok := (← failures.true "the response head arrives" head?.isSome) && ok
          match head? with
          | some head => do
            ok := (← failures.eq "the response protocol version"
              ({ major := 2, minor := none } : Http.Version) head.version) && ok
            ok := (← failures.eq "the response status" (some 200)
              (some head.status.code)) && ok
          | none => pure ()
          ok := (← failures.eqBytes "the response body" "hello".toUTF8
            (bodyBytesOf events)) && ok
          ok := (← failures.eqHeaders "the response trailers"
            #[Http.Header.ofValid "x-tail" "done" (by decide)]
            ((trailersOf? events).getD #[])) && ok
          ok := (← failures.true "the exchange completes" (lastIsComplete events)) && ok
      -- The peer reports the protocol it selected for this exchange's one connection.
      ok := (← failures.eq "the peer's ALPN report" "ALPN h2" (← reportLine)) && ok
      pure ok

/-- C3/C4: a peer that selects an offered but unsupported protocol still produces the typed
refusal, in the same focused run as the successful h2 case above. -/
def tlsUnsupportedAlpnCase (build : PeerBuild) (fixturesDir : System.FilePath) : IO Bool :=
  runCase "h2-tls-unsupported-alpn" fun failures => do
    withTlsPeer build "tls-h3" (tlsAsset fixturesDir "server.crt")
        (tlsAsset fixturesDir "server.key") fun port reportLine => do
      let mut ok := true
      match ← TransportStd.exchange (tlsConfig fixturesDir #["h3"])
          (tlsRequestFor port "/h3") with
      | .error error =>
        ok := (← failures.eq "the unsupported ALPN refusal"
          (.alpnMismatch "h3") error) && ok
      | .ok stream => do
        let _ ← stream.close
        failures.add "the unsupported ALPN refusal"
          "the exchange started instead of refusing the selection"
        ok := false
      ok := (← failures.eq "the peer's ALPN report" "ALPN h3" (← reportLine)) && ok
      pure ok

/-- C5: with the default ALPN offer empty, a verified TLS peer that selects no protocol keeps
the existing HTTP/1.1 exchange. -/
def tlsDefaultAlpnCase (build : PeerBuild) (fixturesDir : System.FilePath) : IO Bool :=
  runCase "h2-tls-default-alpn-http1" fun failures => do
    withTlsPeer build "tls-no-alpn" (tlsAsset fixturesDir "server.crt")
        (tlsAsset fixturesDir "server.key") fun port reportLine => do
      let mut ok := true
      ok := (← failures.eq "the default ALPN offer"
        (#[] : Array String) ({} : TransportStd.Config).tlsAlpn) && ok
      match ← TransportStd.exchange (tlsConfig fixturesDir #[])
          (tlsRequestFor port "/default") with
      | .error error => do
        failures.add "the default-offer HTTP/1.1 exchange" (toString error)
        ok := false
      | .ok stream => do
        let collected ← collectEvents stream #[] 1000
        let _ ← stream.close
        match collected with
        | .error error => do
          failures.add "the default-offer HTTP/1.1 exchange" (toString error)
          ok := false
        | .ok events =>
          ok := (← expectHttp1Hello failures "the default-offer exchange" events) && ok
      ok := (← failures.eq "the peer's ALPN report" "ALPN none" (← reportLine)) && ok
      pure ok

/-- C5: an explicit `http/1.1` offer keeps the existing HTTP/1.1 exchange. -/
def tlsExplicitHttp1Case (build : PeerBuild) (fixturesDir : System.FilePath) : IO Bool :=
  runCase "h2-tls-explicit-http1" fun failures => do
    withTlsPeer build "tls-h1" (tlsAsset fixturesDir "server.crt")
        (tlsAsset fixturesDir "server.key") fun port reportLine => do
      let mut ok := true
      match ← TransportStd.exchange (tlsConfig fixturesDir #["http/1.1"])
          (tlsRequestFor port "/h1") with
      | .error error => do
        failures.add "the explicit http/1.1 exchange" (toString error)
        ok := false
      | .ok stream => do
        let collected ← collectEvents stream #[] 1000
        let _ ← stream.close
        match collected with
        | .error error => do
          failures.add "the explicit http/1.1 exchange" (toString error)
          ok := false
        | .ok events =>
          ok := (← expectHttp1Hello failures "the explicit-http1 exchange" events) && ok
      ok := (← failures.eq "the peer's ALPN report" "ALPN http/1.1" (← reportLine)) && ok
      pure ok

/-- C5: `openExchange` keeps refusing a negotiated `h2` selection, because the early-head route
cannot hand the carrier to the one-stream HTTP/2 exchange. -/
def tlsOpenExchangeRefusalCase (build : PeerBuild) (fixturesDir : System.FilePath) :
    IO Bool :=
  runCase "h2-tls-open-exchange-refusal" fun failures => do
    withTlsPeer build "tls-h2-close" (tlsAsset fixturesDir "server.crt")
        (tlsAsset fixturesDir "server.key") fun port reportLine => do
      let mut ok := true
      match ← TransportStd.openExchange (tlsConfig fixturesDir #["h2"])
          (tlsRequestFor port "/early") with
      | .error error =>
        ok := (← failures.eq "openExchange refuses negotiated h2"
          (.alpnMismatch "h2") error) && ok
      | .ok stream => do
        let _ ← stream.close
        failures.add "openExchange refuses negotiated h2"
          "the early exchange started instead of refusing the selection"
        ok := false
      ok := (← failures.eq "the peer's ALPN report" "ALPN h2" (← reportLine)) && ok
      pure ok

/-- C8: a negotiated `h2` exchange with a non-empty request body surfaces the typed
`Error.h2 (.unsupportedRequest …)` on the first pull and writes no request byte, which the peer
reports as a close with zero application octets. -/
def tlsBodyRefusalCase (build : PeerBuild) (fixturesDir : System.FilePath) : IO Bool :=
  runCase "h2-tls-unsupported-request-body" fun failures => do
    withTlsPeer build "tls-h2-close" (tlsAsset fixturesDir "server.crt")
        (tlsAsset fixturesDir "server.key") fun port reportLine => do
      let expected : TransportStd.Error :=
        .h2 (.unsupportedRequest "the one-stream exchange sends no request body")
      let request : Http.Request :=
        { tlsRequestFor port "/body" with body := "a request body".toUTF8 }
      let mut ok := true
      let mut closed := false
      -- The refusal is asserted at the same external result whichever call reports it: on the
      -- fixed route the handle starts and its first pull refuses, while a route that cannot
      -- start the h2 exchange refuses earlier.
      match ← TransportStd.exchange (tlsConfig fixturesDir #["h2"]) request with
      | .error error =>
        ok := (← failures.eq "the mapped h2 request refusal" expected error) && ok
      | .ok stream => do
        match ← TransportStd.nextEvent stream with
        | .error error =>
          ok := (← failures.eq "the mapped h2 request refusal" expected error) && ok
        | .ok (some _) => do
          failures.add "the mapped h2 request refusal"
            "the first pull delivered a response event instead of the typed refusal"
          ok := false
        | .ok none => do
          failures.add "the mapped h2 request refusal"
            "the first pull delivered no event instead of the typed refusal"
          ok := false
        let _ ← stream.close
        closed := true
      ok := (← failures.eq "the peer's ALPN report" "ALPN h2" (← reportLine)) && ok
      if closed then
        -- The peer observed the close itself and counted the octets the exchange sent.
        ok := (← failures.eq "the peer observed a close with no request bytes" "CLOSED 0"
          (← reportLine)) && ok
      pure ok

/-- C1: one connection carries two concurrent streams on increasing odd identifiers. Each handle
reports its own status and body, the second stream completes before the first, and the captured
request frames bind the identifiers to bodyless HEADERS frames with no request DATA. -/
def multiplexerInterleavedCase (build : PeerBuild) : IO Bool :=
  runCase "h2-multiplexer-interleaved" fun failures => do
    withMuxPeer build failures "two-stream-interleaved" fun mux captured => do
      let mut ok := true
      let (first?, second?) ← submitTwo failures mux "/first" "/second"
      match first?, second? with
      | some first, some second => do
        ok := (← failures.eq "the first stream identifier" 1 first.streamId) && ok
        ok := (← failures.eq "the second stream identifier" 3 second.streamId) && ok
        -- The peer completes the second stream while the first still has body DATA outstanding.
        ok := (← expectStreamResult failures "the second stream's response" (← second.await)
          fun result => do
            let mut ok := true
            ok := (← failures.eq "the second stream status" (some 201)
              (some result.status.code)) && ok
            ok := (← failures.eqBytes "the second stream body" "second".toUTF8
              result.body) && ok
            pure ok) && ok
        ok := (← expectStreamResult failures "the first stream's response" (← first.await)
          fun result => do
            let mut ok := true
            ok := (← failures.eq "the first stream status" (some 200)
              (some result.status.code)) && ok
            ok := (← failures.eqBytes "the first stream body" "first-body".toUTF8
              result.body) && ok
            pure ok) && ok
      | _, _ => pure ()
      ok := (← expectBodylessRequests failures (← captured.get)) && ok
      pure ok

/-- C2: cancelling one handle emits RST_STREAM for that identifier, that handle terminates,
and the connection stays open: after the reset the peer sends a late HEADERS block on the
cancelled stream whose HPACK insertion enters the connection-wide dynamic table, and the
surviving stream's response references that entry, so its status and body are reported only
when the late block was decoded. -/
def multiplexerCancelCase (build : PeerBuild) : IO Bool :=
  runCase "h2-multiplexer-cancel" fun failures => do
    withMuxPeer build failures "two-stream-cancel" fun mux captured => do
      let mut ok := true
      let (first?, second?) ← submitTwo failures mux "/first" "/second"
      match first?, second? with
      | some first, some second => do
        ok := (← expectSignal failures "the first stream's cancellation"
          (← first.cancel)) && ok
        ok := (← expectStreamResult failures "the surviving stream's response"
          (← second.await) fun result => do
            let mut ok := true
            ok := (← failures.eq "the surviving stream status" (some 201)
              (some result.status.code)) && ok
            ok := (← failures.eqBytes "the surviving stream body" "alive".toUTF8
              result.body) && ok
            pure ok) && ok
        ok := (← expectStreamError failures "the cancelled stream's outcome"
          .cancelled (← first.await)) && ok
        let resets ←
          match requestResetFrames (← captured.get) with
          | .ok frames => pure frames
          | .error error => do
            failures.add "the captured reset frames decode" error
            pure (#[] : Array Http.H2.Codec.Frame)
        ok := (← failures.eq "the emitted RST_STREAM count" 1 resets.size) && ok
        match resets[0]? with
        | some reset => do
          ok := (← failures.eq "the reset stream identifier" first.streamId
            reset.streamId) && ok
          ok := (← failures.eq "the reset error code" 8
            (Http.H2.readUInt32 reset.payload 0)) && ok
        | none => pure ()
      | _, _ => pure ()
      ok := (← expectBodylessRequests failures (← captured.get)) && ok
      pure ok

/-- C3: the deadline signal is terminal for its own handle only. The signal is a value the case
delivers, not a timer; the peer releases the reader by sending the surviving stream's completion
after the reset, and no elapsed time is asserted. -/
def multiplexerDeadlineCase (build : PeerBuild) : IO Bool :=
  runCase "h2-multiplexer-deadline" fun failures => do
    withMuxPeer build failures "two-stream-deadline" fun mux captured => do
      let mut ok := true
      let (first?, second?) ← submitTwo failures mux "/first" "/second"
      match first?, second? with
      | some first, some second => do
        ok := (← expectSignal failures "the first stream's deadline signal"
          (← first.deadline)) && ok
        ok := (← expectStreamResult failures "the surviving stream's response"
          (← second.await) fun result => do
            let mut ok := true
            ok := (← failures.eq "the surviving stream status" (some 201)
              (some result.status.code)) && ok
            ok := (← failures.eqBytes "the surviving stream body" "alive".toUTF8
              result.body) && ok
            pure ok) && ok
        ok := (← expectStreamError failures "the expired stream's outcome"
          .deadline (← first.await)) && ok
        let resets ←
          match requestResetFrames (← captured.get) with
          | .ok frames => pure frames
          | .error error => do
            failures.add "the captured reset frames decode" error
            pure (#[] : Array Http.H2.Codec.Frame)
        ok := (← failures.eq "the deadline emitted one RST_STREAM" 1 resets.size) && ok
      | _, _ => pure ()
      ok := (← expectBodylessRequests failures (← captured.get)) && ok
      pure ok

/-- The indices in `events` of the frames matching `direction`, `frameType` and `streamId`. -/
def traceFrameIndices (events : Array MuxTraceEvent)
    (direction : MuxTraceDirection) (frameType : Http.H2.Codec.FrameType)
    (streamId : UInt32) : Array Nat :=
  let rec go (index : Nat) (rest : List MuxTraceEvent) (acc : Array Nat) : Array Nat :=
    match rest with
    | [] => acc
    | event :: tail =>
        let acc :=
          match event with
          | .frame eventDirection frame =>
              if eventDirection == direction && frame.frameType == frameType
                  && frame.streamId == streamId then
                acc.push index
              else
                acc
          | .undecodable _ => acc
        go (index + 1) tail acc
  go 0 events.toList #[]

/-- The frames in `events` that crossed the boundary in `direction`. -/
def traceFrames (events : Array MuxTraceEvent) (direction : MuxTraceDirection) :
    Array Http.H2.Codec.Frame :=
  events.filterMap fun event =>
    match event with
    | .frame eventDirection frame =>
        if eventDirection == direction then some frame else none
    | .undecodable _ => none

/-- The byte spans a Carrier could not decode. -/
def traceUndecodableDetails (events : Array MuxTraceEvent) : Array String :=
  events.filterMap fun event =>
    match event with
    | .undecodable detail => some detail
    | .frame _ _ => none

/-- The increment a WINDOW_UPDATE frame credits, from its four-octet big-endian payload with the
reserved high bit masked. A payload of any other length, or a zero increment, is not a creditable
update and yields `none`. -/
def windowUpdateIncrement? (frame : Http.H2.Codec.Frame) : Option Nat :=
  if frame.payload.size != 4 then none
  else
    let increment := (Http.H2.readUInt32 frame.payload 0 &&& Http.H2.Codec.maxStreamId).toNat
    if increment == 0 then none else some increment

/-- The truncated-inbound detector's positive control: encode a valid inbound WINDOW_UPDATE, keep
only its nine-octet header and two of its four payload octets, and hand that span to the same
inbound scan and finalization step the ordered Carrier uses. A fresh trace must be flagged as
truncated, while the whole encoded frame scanned the same way stays clean, so the flag depends on
the missing payload rather than on the frame's value. -/
def expectTruncatedInboundDetected (failures : Failures) (label : String) : IO Bool := do
  let frame : Http.H2.Codec.Frame := {
    frameType := .windowUpdate
    flags := Http.H2.Codec.Flags.none
    streamId := 1
    payload := ByteArray.mk #[0, 0, 0x4e, 0x20] }
  match Http.H2.Codec.encode frame with
  | .error error => do
    failures.add s!"{label}: the truncated-frame control encodes" (reprStr error)
    pure false
  | .ok encoded => do
    let truncatedSpan := encoded.extract 0 (9 + 2)
    let whole := scanTraceFrames encoded 0 .inbound {}
    let truncatedScan := scanTraceFrames truncatedSpan 0 .inbound {}
    let mut ok := true
    ok := (← failures.eq s!"{label}: the whole control frame decodes" 1
      whole.events.size) && ok
    ok := (← failures.eq s!"{label}: the truncated control span decodes no frame" 0
      truncatedScan.events.size) && ok
    -- The upload trace's own event source: a fresh trace and its finalization step.
    let trace ← IO.mkRef (#[] : Array MuxTraceEvent)
    let lock ← Std.Mutex.new ()
    let record : MuxTraceEvent → IO Unit := fun event =>
      lock.atomically do trace.modify fun events => events.push event
    let pending :=
      truncatedSpan.extract truncatedScan.consumed truncatedSpan.size
    finalizeInboundTail record (← Std.Mutex.new pending)
    let details := traceUndecodableDetails (← trace.get)
    ok := (← failures.eq s!"{label}: the truncated frame is flagged once" 1
      details.size) && ok
    ok := (← failures.true s!"{label}: the flag reports the buffered partial frame"
      (details.any fun detail => "a partial inbound frame".isPrefixOf detail)) && ok
    ok := (← failures.true s!"{label}: the whole control frame is not flagged"
      (traceUndecodableDetails whole.events).isEmpty) && ok
    pure ok

/-- The deterministic upload body: the octet at index `index` is `index % 251`. -/
def indexedBody (size : Nat) : ByteArray :=
  ByteArray.mk (Array.ofFn fun index : Fin size => UInt8.ofNat (index.val % 251))

/-- A `BodySource` that declares `body.size` and yields the body in the given piece sizes. The
piece boundaries are inputs; they make no claim about how the transport frames its DATA. -/
def bodySourceFor (body : ByteArray) (pieceSizes : Array Nat) : IO Http.BodySource := do
  let source : Http.BodySource := {
    length := some body.size
    openReader := do
      let pieceIndex ← IO.mkRef (0 : Nat)
      let offset ← IO.mkRef (0 : Nat)
      pure {
        next := do
          let index ← pieceIndex.get
          match pieceSizes[index]? with
          | some size => do
              let start ← offset.get
              pieceIndex.set (index + 1)
              offset.set (start + size)
              pure (.piece (body.extract start (start + size)))
          | none => pure .end } }
  pure source

/-- The flow-control contract of one upload example: the peer's stream-1 WINDOW_UPDATE was
observed before every stream-1 DATA write, every request DATA frame is bound to stream 1, the
concatenated payload equals the submitted body, the body request HEADERS do not end its stream,
END_STREAM is set on the final DATA frame and on no earlier one, and the second bodyless request
on stream 3 ends in its HEADERS. A missing positive control or an undecodable span fails too. -/
def expectFlowControlledUpload (failures : Failures) (label : String)
    (events : Array MuxTraceEvent) (body : ByteArray) : IO Bool := do
  let mut ok := true
  let undecodable := traceUndecodableDetails events
  ok := (← failures.that s!"{label}: the Carrier trace decoded every frame"
    (String.intercalate "; " undecodable.toList)
    undecodable.isEmpty) && ok
  let updates := traceFrameIndices events .inbound .windowUpdate 1
  let dataIndices := traceFrameIndices events .outbound .data 1
  ok := (← failures.true s!"{label}: the peer sent a stream-1 WINDOW_UPDATE"
    !updates.isEmpty) && ok
  ok := (← failures.true s!"{label}: the client queued stream-1 DATA"
    !dataIndices.isEmpty) && ok
  match updates[0]? with
  | some firstUpdate =>
      ok := (← failures.true
        s!"{label}: the first stream-1 WINDOW_UPDATE precedes every stream-1 DATA write"
        (dataIndices.all fun index => firstUpdate < index)) && ok
  | none => pure ()
  let outbound := traceFrames events .outbound
  let headers := outbound.filter fun frame =>
    frame.frameType == .headers && frame.streamId == 1
  ok := (← failures.eq s!"{label}: the upload request emitted one HEADERS frame"
    1 headers.size) && ok
  for frame in headers do
    ok := (← failures.true s!"{label}: the upload HEADERS do not end the stream"
      (!Http.H2.Codec.Flags.has frame.flags .endStream)) && ok
    ok := (← failures.true s!"{label}: the upload HEADERS end the header block"
      (Http.H2.Codec.Flags.has frame.flags .endHeaders)) && ok
  let data := outbound.filter fun frame => frame.frameType == .data
  ok := (← failures.true s!"{label}: every request DATA frame is bound to stream 1"
    (data.all fun frame => frame.streamId == 1)) && ok
  let payload := data.foldl (fun acc frame => acc ++ frame.payload) ByteArray.empty
  ok := (← failures.eqBytes
    s!"{label}: the DATA payloads concatenate to the submitted body" body payload) && ok
  ok := (← failures.true s!"{label}: the final DATA frame ends the stream"
    (match data.back? with
     | some frame => Http.H2.Codec.Flags.has frame.flags .endStream
     | none => false)) && ok
  let earlier :=
    if data.size == 0 then (#[] : Array Http.H2.Codec.Frame)
    else data.extract 0 (data.size - 1)
  ok := (← failures.true s!"{label}: no earlier DATA frame ends the stream"
    (earlier.all fun frame =>
      !Http.H2.Codec.Flags.has frame.flags .endStream)) && ok
  let controlHeaders := outbound.filter fun frame =>
    frame.frameType == .headers && frame.streamId == 3
  ok := (← failures.eq s!"{label}: the control request emitted one HEADERS frame"
    1 controlHeaders.size) && ok
  for frame in controlHeaders do
    ok := (← failures.true s!"{label}: the control HEADERS end the stream"
      (Http.H2.Codec.Flags.has frame.flags .endStream)) && ok
  pure ok

/-- Run one upload example on a fresh connection to the zero-window peer: submit the body request,
then a bodyless request on the same connection while the first stream is open, and require both
handles to complete before checking the ordered trace. A refused submission is recorded and
returns immediately, so the connection is torn down without awaiting a handle or a peer barrier. -/
def uploadExample (build : PeerBuild) (failures : Failures) (label : String)
    (body : ByteArray) (request : IO Http.Request) : IO Bool := do
  withOrderedMuxPeer build failures "zero-window-upload" fun mux trace finalize => do
    let mut ok := true
    -- The ordered trace's truncated-tail detector is positively shown to reject a partial
    -- inbound frame before either upload assertion can end the example.
    ok := (← expectTruncatedInboundDetected failures label) && ok
    match ← Http.H2.Multiplexer.submit mux (← request) with
    | .error error => do
      failures.add s!"{label}: the upload submission was refused" (reprStr error)
      pure false
    | .ok first => do
      ok := (← failures.eq s!"{label}: the upload stream identifier" 1
        first.streamId) && ok
      match ← Http.H2.Multiplexer.submit mux (requestFor "/control") with
      | .error error => do
        failures.add s!"{label}: the control submission was refused" (reprStr error)
        pure false
      | .ok second => do
        ok := (← failures.eq s!"{label}: the control stream identifier" 3
          second.streamId) && ok
        ok := (← expectStreamResult failures s!"{label}: the upload response"
          (← first.await) fun result => do
            let mut ok := true
            ok := (← failures.eq s!"{label}: the upload status" (some 200)
              (some result.status.code)) && ok
            ok := (← failures.eqBytes s!"{label}: the upload response body"
              "ok".toUTF8 result.body) && ok
            pure ok) && ok
        ok := (← expectStreamResult failures s!"{label}: the control response"
          (← second.await) fun result => do
            let mut ok := true
            ok := (← failures.eq s!"{label}: the control status" (some 200)
              (some result.status.code)) && ok
            ok := (← failures.eqBytes s!"{label}: the control response body"
              "ok".toUTF8 result.body) && ok
            pure ok) && ok
        -- Both handles complete, so the reader has delivered every frame that spans them.
        -- Record a still-buffered partial tail before the trace is inspected.
        finalize
        ok := (← expectFlowControlledUpload failures label (← trace.get) body) && ok
        pure ok

/-- C1: both request body forms are flow-controlled on the multiplexed route. Each example uses a
fresh connection to a peer that advertises a zero stream window: the client submits a
70,000-octet indexed body request, then a bodyless request on stream 3 while the sender has no
stream credit, and both handles complete. The ordered Carrier trace shows a stream-1
WINDOW_UPDATE before every stream-1 DATA write, the concatenated DATA payload equals the
submitted body, the body request HEADERS do not end the stream, and END_STREAM falls on the final
DATA frame only. A bodyless control on its own connection completes and emits no request DATA. -/
def multiplexerBodylessCase (build : PeerBuild) : IO Bool :=
  runCase "h2-multiplexer-bodyless" fun failures => do
    let mut ok := true
    let body := indexedBody 70000
    ok := (← uploadExample build failures "the whole-body upload" body
      (pure { requestFor "/upload" with body := body })) && ok
    let sourceBody := indexedBody 70000
    let source ← bodySourceFor sourceBody #[1, 16384, 100, 20000, 33515]
    ok := (← uploadExample build failures "the BodySource upload" sourceBody
      (pure { requestFor "/upload" with bodySource := some source })) && ok
    -- The bodyless control request on a fresh connection opens its stream and completes.
    ok := (← withMuxPeer build failures "mux-single" fun mux captured => do
      let mut ok := true
      match ← Http.H2.Multiplexer.submit mux (requestFor "/control") with
      | .error error => do
        failures.add "the bodyless control submission" (reprStr error)
        ok := false
      | .ok handle => do
        ok := (← failures.eq "the control stream identifier" 1 handle.streamId) && ok
        ok := (← expectStreamResult failures "the bodyless control response"
          (← handle.await) fun result =>
            failures.eq "the control response status" (some 200)
              (some result.status.code)) && ok
        let frames ←
          match clientFrames (← captured.get) with
          | .ok frames => pure frames
          | .error error => do
            failures.add "the control's captured frames decode" error
            pure (#[] : Array Http.H2.Codec.Frame)
        ok := (← failures.eq "the control emitted one request HEADERS frame"
          1 (frames.filter fun frame => frame.frameType == .headers).size) && ok
        ok := (← expectNoRequestData failures "the control emitted no request DATA"
          (← captured.get)) && ok
      pure ok) && ok
    pure ok

/-- The receive-side flow-control contract of one bodyless response: the peer sends exactly the
protocol-default 65,535 octets of connection and stream credit in four DATA frames (the first
PADDED, so 65,527 application octets), then a PING, and releases the final 4,465 octets only if
the client returned enough stream and connection WINDOW_UPDATE credit before its PING
acknowledgement. The handle reports status 200 and the 69,992-octet indexed body; the ordered
Carrier trace carries the five inbound DATA wire lengths totaling 70,000 octets and outbound
stream-1 and stream-0 WINDOW_UPDATE totals of exactly 70,000 octets each, including the update
that follows the final DATA's END_STREAM. Reading the wire payload, not the stripped application
octets, charges the eight PADDED octets a payload-only check would miss. -/
def multiplexerReceiveWindowCase (build : PeerBuild) : IO Bool :=
  runCase "h2-multiplexer-receive-window" fun failures => do
    withOrderedMuxPeer build failures "mux-receive-window" fun mux trace finalize => do
      let label := "the receive-window response"
      let mut ok := true
      -- The ordered trace's truncated-tail detector is positively shown to reject a partial
      -- inbound frame before the live trace is inspected.
      ok := (← expectTruncatedInboundDetected failures label) && ok
      match ← Http.H2.Multiplexer.submit mux (requestFor "/receive-window") with
      | .error error => do
        failures.add s!"{label}: the submission was refused" (reprStr error)
        pure false
      | .ok handle => do
        ok := (← failures.eq s!"{label}: the stream identifier" 1 handle.streamId) && ok
        ok := (← expectStreamResult failures label (← handle.await) fun result => do
          let mut ok := true
          ok := (← failures.eq s!"{label}: the status" (some 200)
            (some result.status.code)) && ok
          ok := (← failures.eqBytes s!"{label}: the body"
            (indexedBody 69992) result.body) && ok
          pure ok) && ok
        -- A completed handle's terminal signal is a no-op that still takes the state mutex:
        -- the final DATA's dispatch publishes the response before writing the WINDOW_UPDATE
        -- frames it returned, and those writes happen under that same mutex.
        let _ ← handle.cancel
        finalize
        let events ← trace.get
        let undecodable := traceUndecodableDetails events
        ok := (← failures.that s!"{label}: the Carrier trace decoded every frame"
          (String.intercalate "; " undecodable.toList)
          undecodable.isEmpty) && ok
        let inbound := (traceFrames events .inbound).filter fun frame =>
          frame.frameType == .data && frame.streamId == 1
        let lengths := inbound.map fun frame => frame.payload.size
        ok := (← failures.eq s!"{label}: the inbound DATA wire lengths"
          (#[16384, 16384, 16384, 16383, 4465] : Array Nat) lengths) && ok
        let wireTotal := lengths.foldl (fun total length => total + length) 0
        ok := (← failures.eq s!"{label}: the inbound DATA wire total" 70000
          wireTotal) && ok
        let updates := (traceFrames events .outbound).filter fun frame =>
          frame.frameType == .windowUpdate
        let malformed := updates.filterMap fun frame =>
          match windowUpdateIncrement? frame with
          | some _ => none
          | none => some s!"stream {frame.streamId} carried {frame.payload.size} payload octets"
        for detail in malformed do
          failures.add s!"{label}: the outbound WINDOW_UPDATE decoded" detail
        ok := malformed.isEmpty && ok
        let foreign := updates.filter fun frame =>
          frame.streamId != 0 && frame.streamId != 1
        for frame in foreign do
          failures.add s!"{label}: the outbound WINDOW_UPDATE credits only streams 1 and 0"
            s!"stream {frame.streamId} received an update"
        ok := foreign.isEmpty && ok
        let creditFor (streamId : UInt32) : Nat :=
          updates.foldl (fun total frame =>
            if frame.streamId == streamId then
              match windowUpdateIncrement? frame with
              | some increment => total + increment
              | none => total
            else total) 0
        ok := (← failures.eq s!"{label}: the stream-1 WINDOW_UPDATE total" 70000
          (creditFor 1)) && ok
        ok := (← failures.eq s!"{label}: the stream-0 WINDOW_UPDATE total" 70000
          (creditFor 0)) && ok
        pure ok

/-- C7: a later SETTINGS that omits MAX_FRAME_SIZE keeps the frame limit the initial SETTINGS
negotiated. The peer advertises 32,768 octets, sends an update without that parameter, and
releases the first response only after that update's acknowledgement, so awaiting the first
handle orders the update before the second submission. That submission's encoded header block is
16,385 octets — one above the protocol default and within the advertised limit — and its handle,
on stream 3, reports the peer's 201 response with body `frame-size-preserved`. -/
def multiplexerSettingsOmissionCase (build : PeerBuild) : IO Bool :=
  runCase "h2-multiplexer-settings-omission" fun failures => do
    withMuxPeer build failures "settings-omit-max-frame" fun mux captured => do
      let advertisedFrameSize : Nat := 32768
      let mut ok := true
      -- The first request fits either limit; its response is the ordering point for the update
      -- that omits MAX_FRAME_SIZE, because the peer sends that response only after it has seen
      -- the update's acknowledgement.
      match ← Http.H2.Multiplexer.submit mux (requestFor "/first") with
      | .error error => do
        failures.add "the first stream's response" (reprStr error)
        pure false
      | .ok first => do
        ok := (← expectStreamResult failures "the first stream's response" (← first.await)
          fun result => do
            let mut ok := true
            ok := (← failures.eq "the first stream status" (some 200)
              (some result.status.code)) && ok
            ok := (← failures.eqBytes "the first stream body" "ready".toUTF8
              result.body) && ok
            pure ok) && ok
        -- The large header is the one-shot row's shape, whose encoded block is 16,385 octets.
        let largeHeader ←
          match Http.Header.of? "x-large"
              (String.ofList (List.replicate 16361 'a')) with
          | .ok header => pure header
          | .error error =>
            throw (IO.userError s!"the large request header did not build: {reprStr error}")
        let largeRequest : Http.Request :=
          { method := .get
            url := { scheme := "http", host := "h2.test", path := "/" }
            headers := #[largeHeader] }
        let block :=
          (Http.H2.Codec.Hpack.encodeHeaderList (Http.H2.requestFields largeRequest)
            .empty .withoutIndexing false).1
        ok := (← failures.eq "the large request's encoded header block size" 16385
          block.size) && ok
        match ← Http.H2.Multiplexer.submit mux largeRequest with
        | .error error => do
          failures.add "the second stream's response"
            s!"the submission was refused: {reprStr error}"
          pure false
        | .ok second => do
          ok := (← failures.eq "the second stream identifier" 3 second.streamId) && ok
          ok := (← expectStreamResult failures "the second stream's response"
            (← second.await) fun result => do
              let mut ok := true
              ok := (← failures.eq "the second stream status" (some 201)
                (some result.status.code)) && ok
              ok := (← failures.eqBytes "the second stream body"
                "frame-size-preserved".toUTF8 result.body) && ok
              pure ok) && ok
          let frames ←
            match decodeFrames (← captured.get) Http.H2.connectionPreface.size #[]
                Http.H2.Codec.maxFramePayload with
            | .ok frames => pure frames
            | .error error => do
              failures.add "the second request's captured frames decode" error
              pure (#[] : Array Http.H2.Codec.Frame)
          let requestHeaders := frames.filter fun frame =>
            frame.frameType == .headers && frame.streamId == second.streamId
          ok := (← failures.eq "the second stream's request HEADERS count" 1
            requestHeaders.size) && ok
          match requestHeaders[0]? with
          | some frame => do
            ok := (← failures.eq "the second request's HEADERS payload length" 16385
              frame.payload.size) && ok
            ok := (← failures.true
              "the second request's HEADERS payload is within the peer's limit"
              (frame.payload.size <= advertisedFrameSize)) && ok
          | none => pure ()
          pure ok

/-- Run every H2 case against one compiled peer binary. The binary's temporary directory is
removed after the cases, and its absence is checked. -/
def run : IO Bool := do
  let fixturesDir ← locatePeerFixtures
  let build ← buildPeer fixturesDir
  let nghttp2Build ←
    try
      buildNghttp2Peer fixturesDir
    catch error =>
      SuitePeer.throwAfterCleanup (toString error) (SuitePeer.removeTemp build.tempDir)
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
    ok := (← multiplexerGoAwayCase build) && ok
    ok := (← multiplexerResetCase build) && ok
    ok := (← nghttp2MultiStreamCase nghttp2Build) && ok
    ok := (← continuationInterleavedPingCase build) && ok
    ok := (← bodyRefusalCase) && ok
    ok := (← oversizedHeaderCase) && ok
    ok := (← multiplexerInterleavedCase build) && ok
    ok := (← multiplexerCancelCase build) && ok
    ok := (← multiplexerDeadlineCase build) && ok
    ok := (← multiplexerBodylessCase build) && ok
    ok := (← multiplexerReceiveWindowCase build) && ok
    ok := (← multiplexerSettingsOmissionCase build) && ok
    ok := (← tlsH2ResponseCase build fixturesDir) && ok
    ok := (← tlsUnsupportedAlpnCase build fixturesDir) && ok
    ok := (← tlsDefaultAlpnCase build fixturesDir) && ok
    ok := (← tlsExplicitHttp1Case build fixturesDir) && ok
    ok := (← tlsOpenExchangeRefusalCase build fixturesDir) && ok
    ok := (← tlsBodyRefusalCase build fixturesDir) && ok
    pure ok) #[
    ("H2 peer build directory", SuitePeer.removeTemp build.tempDir),
    ("H2 nghttp2 peer build directory", SuitePeer.removeTemp nghttp2Build.tempDir)]
  let mut ok := ok
  if ← System.FilePath.pathExists build.tempDir then do
    IO.println
      "FAIL h2-peer-cleanup: the temporary peer build directory was not removed"
    ok := false
  if ← System.FilePath.pathExists nghttp2Build.tempDir then do
    IO.println
      "FAIL h2-nghttp2-peer-cleanup: the temporary peer build directory was not removed"
    ok := false
  pure ok

end SuiteH2
