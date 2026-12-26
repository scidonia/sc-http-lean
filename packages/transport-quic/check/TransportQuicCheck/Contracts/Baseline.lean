import TransportQuicCheck
import TransportQuicCheck.Support
import TransportQuicCheck.Peer
import TransportQuic
import Http.H3
import Http.Value
import LeanIn

/-!
# Baseline behavior contracts: H3T1 (connect/TLS/mTLS) and H3R1 (basic request/response)

Both groups drive the public `TransportQuic.Client` over real loopback QUIC/TLS 1.3 against
the check-owned minimal HTTP/3 server peer, with runtime-generated credentials and a
`HarnessClock`.
-/

namespace TransportQuicCheck
namespace Contracts
namespace Baseline

open TransportQuicCheck

private def clientConfigWithTls (files : CredentialFiles) (clock : LeanIn.Runtime.Clock)
    (addr : Std.Net.SocketAddress) : TransportQuic.ClientConfig :=
  { remoteAddr := addr
    clock := clock
    tls :=
      { host := "localhost"
        caFile := some files.ca
        clientCertFile := some files.clientCert
        clientKeyFile := some files.clientKey } }

private def expectInvalidConfig (label : String)
    (config : TransportQuic.ClientConfig) : IOAsync Unit := do
  let error ← expectTransportError label
    (fun error => match error with
      | .invalidConfiguration _ => true
      | _ => false)
    (TransportQuic.Client.start config)
  liftIO (ensure s!"{label}: refusal detail is nonempty" (!error.describe.isEmpty))

private def expectAlpnRefusal (label : String)
    (config : TransportQuic.ClientConfig) : IOAsync Unit := do
  let error ← expectTransportError label
    (fun error => match error with
      | .alpnRefused _ => true
      | _ => false)
    (TransportQuic.Client.start config)
  liftIO (ensure s!"{label}: refusal detail is nonempty" (!error.describe.isEmpty))

private def isAlpnRefused : TransportQuic.Error → Bool
  | .alpnRefused _ => true
  | _ => false

private def isCertificateRefused : TransportQuic.Error → Bool
  | .certificateRefused _ => true
  | _ => false

private def isHandshakeFailed : TransportQuic.Error → Bool
  | .handshakeFailed _ => true
  | _ => false

private def isProtocolError : TransportQuic.Error → Bool
  | .protocolError _ => true
  | _ => false

private def isClosedError : TransportQuic.Error → Bool
  | .closed => true
  | _ => false

private def h3t1Program : IOAsync Unit := do
  let files ← liftIO readCredentials
  let hc ← liftIO LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clock hc
  let tempDir ← liftIO IO.FS.createTempDir
  let emptyFile := (tempDir / "empty.pem").toString
  liftIO (IO.FS.writeFile (tempDir / "empty.pem") "")
  let base : TransportQuic.ClientConfig :=
    { remoteAddr := LeanIn.Runtime.loopback 0, clock := clock }
  liftIO (ensureEq "H3T1 driver engine config carries default ALPN h3"
    (["h3".toUTF8.toList] : List Quic.Bytes)
    (TransportQuic.ClientConfig.driverEngineConfig base).alpnProtocols)
  liftIO (ensureEq "H3T1 driver engine config maps validated ALPN offer"
    (["h3".toUTF8.toList, "h2".toUTF8.toList] : List Quic.Bytes)
    (TransportQuic.ClientConfig.driverEngineConfig
      { base with tls := { host := "localhost", alpnProtocols := #["h3", "h2"] } }).alpnProtocols)
  expectInvalidConfig "H3T1 blank TLS host"
    { base with tls := { host := "   " } }
  expectInvalidConfig "H3T1 host control octet"
    { base with tls := { host := "local\nhost" } }
  expectInvalidConfig "H3T1 missing CA file"
    { base with tls := { host := "localhost", caFile := some "/nonexistent/transport-quic-ca.pem" } }
  expectInvalidConfig "H3T1 empty CA file"
    { base with tls := { host := "localhost", caFile := some emptyFile } }
  expectInvalidConfig "H3T1 client certificate without key"
    { base with tls := { host := "localhost", clientCertFile := some files.clientCert } }
  expectInvalidConfig "H3T1 client key without certificate"
    { base with tls := { host := "localhost", clientKeyFile := some files.clientKey } }
  expectInvalidConfig "H3T1 empty client key file"
    { base with tls :=
        { host := "localhost", clientCertFile := some files.clientCert, clientKeyFile := some emptyFile } }
  expectInvalidConfig "H3T1 zero buffered response bound"
    { base with limits := { maxBufferedResponseBytes := 0 } }
  expectInvalidConfig "H3T1 QPACK capacity over protocol limit"
    { base with limits := { qpackMaxTableCapacity := 0x40000000 } }
  expectInvalidConfig "H3T1 zero pending request bound"
    { base with limits := { maxPendingRequests := 0 } }
  expectInvalidConfig "H3T1 zero max frame size"
    { base with limits := { maxFrameSize := 0 } }
  expectInvalidConfig "H3T1 zero send buffer bound"
    { base with limits := { sendBufferBytes := 0 } }
  expectInvalidConfig "H3T1 zero pending open bound"
    { base with limits := { maxPendingOpens := 0 } }
  expectInvalidConfig "H3T1 QPACK blocked streams over protocol limit"
    { base with limits := { qpackBlockedStreams := 0x40000000 } }
  expectInvalidConfig "H3T1 max field section size over varint range"
    { base with limits := { maxFieldSectionSize := some (Http.H3.VarInt.maxValue + 1) } }
  expectInvalidConfig "H3T1 max data transport parameter over varint range"
    { base with limits := { maxData := Http.H3.VarInt.maxValue + 1 } }
  expectAlpnRefusal "H3T1 empty ALPN entry"
    { base with tls := { host := "localhost", alpnProtocols := #[""] } }
  expectAlpnRefusal "H3T1 comma-bearing ALPN entry"
    { base with tls := { host := "localhost", alpnProtocols := #["h3,h2"] } }
  expectAlpnRefusal "H3T1 empty ALPN offer"
    { base with tls := { host := "localhost", alpnProtocols := #[] } }
  expectAlpnRefusal "H3T1 ALPN offer omitting h3"
    { base with tls := { host := "localhost", alpnProtocols := #["h2"] } }

  -- Success: real loopback QUIC/TLS 1.3 with ALPN h3, generated CA, and mutual TLS.
  let peer ← peerStart clock files {}
  let client ← mustTransport "H3T1 connect"
    (TransportQuic.Client.start (clientConfigWithTls files clock peer.addr))
  let observation ← liftIO (TransportQuic.Client.observation client)
  liftIO (do
    ensure "H3T1 connection status is established"
      (observation.driver.status == Quic.Connection.Engine.Status.established)
    ensure "H3T1 handshake is complete" observation.driver.handshakeComplete
    ensure "H3T1 adapter HTTP/3 streams started" observation.started
    ensure "H3T1 observation reports not closed" (!observation.closed)
    ensureEq "H3T1 observation reports zero active requests" 0 observation.activeRequests
    ensureEq "H3T1 observation reports zero buffered response bytes" 0 observation.bufferedResponseBytes)
  let _ ← captureTransport (TransportQuic.Client.shutdown client)
  peerShutdown peer

  -- Untrusted CA: the client trusts a different authority than the one that signed the peer.
  let untrustedPeer ← peerStart clock files {}
  let _ ← expectTransportError "H3T1 untrusted CA"
    (fun error => match error with
      | .certificateRefused _ => true
      | _ => false)
    (TransportQuic.Client.start
      { clientConfigWithTls files clock untrustedPeer.addr with
          tls :=
            { host := "localhost"
              caFile := some files.untrustedCa
              clientCertFile := some files.clientCert
              clientKeyFile := some files.clientKey } })
  peerShutdown untrustedPeer

  -- Hostname mismatch: the certificate names localhost, the client verifies wrong.example.
  let hostnamePeer ← peerStart clock files {}
  let _ ← expectTransportError "H3T1 hostname mismatch"
    (fun error => match error with
      | .certificateRefused _ => true
      | _ => false)
    (TransportQuic.Client.start
      { clientConfigWithTls files clock hostnamePeer.addr with
          tls :=
            { host := "wrong.example"
              caFile := some files.ca
              clientCertFile := some files.clientCert
              clientKeyFile := some files.clientKey } })
  peerShutdown hostnamePeer

private partial def collectEvents (fuel : Nat) (handle : TransportQuic.RequestHandle)
    (acc : List TransportQuic.ResponseEvent) :
    IOAsync (List TransportQuic.ResponseEvent) := do
  match fuel with
  | 0 => throw (.userError "H3R1: too many response events")
  | fuel + 1 =>
      match ← mustTransport "H3R1 next?" (TransportQuic.RequestHandle.next? handle) with
      | some event =>
          if event == .completed then
            pure (acc ++ [event])
          else
            collectEvents fuel handle (acc ++ [event])
      | none => pure acc

private def expectCompleted (handle : TransportQuic.RequestHandle) : IOAsync Unit := do
  match ← mustTransport "H3R1 post-completion next?" (TransportQuic.RequestHandle.next? handle) with
  | some _ => throw (.userError "H3R1: next? returned an event after completion")
  | none => pure ()

private def headFirst (events : List TransportQuic.ResponseEvent) : Bool :=
  match events with
  | .head _ :: _ => true
  | _ => false

private def dataChunks (events : List TransportQuic.ResponseEvent) : List ByteArray :=
  events.filterMap fun event =>
    match event with
    | .data chunk => some chunk
    | _ => none

private def allChunksNonempty (chunks : List ByteArray) : Bool :=
  chunks.all fun chunk => chunk.size > 0

private def completedLastOnce (events : List TransportQuic.ResponseEvent) : Bool :=
  match events.reverse with
  | .completed :: rest => rest.all fun event => !(event == .completed)
  | _ => false

private def trailersBeforeCompleted (events : List TransportQuic.ResponseEvent) : Bool :=
  match events.reverse with
  | .completed :: rest =>
      rest.any fun event =>
        match event with
        | .trailers _ => true
        | _ => false
  | _ => false

private def ensureClientBidi (label : String) (handle : TransportQuic.RequestHandle)
    (observed : PeerRequest) : IO Unit := do
  ensure s!"{label}: streamId is a client-initiated bidirectional stream"
    (handle.streamId % 4 == 0)
  ensureEq s!"{label}: peer request stream matches handle streamId"
    handle.streamId observed.streamId

private def responseEventsFor (peer : PeerHandle) (handle : TransportQuic.RequestHandle) :
    IOAsync (List TransportQuic.ResponseEvent) := do
  let events ← collectEvents 64 handle []
  expectCompleted handle
  let observation ← liftIO (PeerHandle.observation peer)
  liftIO (ensure s!"peer observed no error: {reprStr observation.error}"
    observation.error.isNone)
  pure events

private def fieldTexts (fields : Array Http.H3.Field) (name : String) : List String :=
  fields.toList.filterMap fun field =>
    if String.fromUTF8! field.name == name then
      some (String.fromUTF8! field.value)
    else
      none

private def fieldText? (fields : Array Http.H3.Field) (name : String) : Option String :=
  match fieldTexts fields name with
  | value :: _ => some value
  | [] => none

private def peerRequestFor (peer : PeerHandle) (streamId : Nat) : IOAsync PeerRequest := do
  let observation ← liftIO (PeerHandle.observation peer)
  match observation.requestStreams.find? (fun request => request.streamId == streamId) with
  | some request => pure request
  | none => throw (.userError s!"H3R1: peer did not observe request stream {streamId}")

private def h3r1Program : IOAsync Unit := do
  let files ← liftIO readCredentials
  let hc ← liftIO LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clock hc
  let peer ← peerStart clock files
    { responseStatus := 200
      responseHeaders := #[
        ({ name := "content-type".toUTF8, value := "text/plain".toUTF8 } : Http.H3.Field),
        ({ name := "x-peer".toUTF8, value := "yes".toUTF8 } : Http.H3.Field)]
      responseBodyChunks := #["hello ".toUTF8, "h3".toUTF8]
      responseTrailers := #[
        ({ name := "x-trailer".toUTF8, value := "done".toUTF8 } : Http.H3.Field)] }
  let client ← mustTransport "H3R1 connect"
    (TransportQuic.Client.start (clientConfigWithTls files clock peer.addr))

  -- 1. Bodyless request with regular header mapping and scripted response event order.
  let request : TransportQuic.Request :=
    { method := "GET"
      scheme := "https"
      authority := "localhost"
      path := "/hello"
      headers := #[TransportQuic.RequestField.ofString "x-req" "one"] }
  let handle ← mustTransport "H3R1 open bodyless" (TransportQuic.Client.openRequest client request)
  let events ← responseEventsFor peer handle
  let expected : List TransportQuic.ResponseEvent :=
    [ .head { status := 200, headers := #[
        TransportQuic.RequestField.ofString "content-type" "text/plain",
        TransportQuic.RequestField.ofString "x-peer" "yes"] },
      .data "hello ".toUTF8,
      .data "h3".toUTF8,
      .trailers #[TransportQuic.RequestField.ofString "x-trailer" "done"],
      .completed ]
  liftIO (do
    ensureEq "H3R1 scripted response events arrive in order"
      expected events
    ensure "H3R1 bodyless response head arrives first" (headFirst events)
    ensure "H3R1 bodyless response DATA chunks are nonempty"
      (allChunksNonempty (dataChunks events))
    ensure "H3R1 bodyless response DATA chunks arrive in wire order"
      (dataChunks events == ["hello ".toUTF8, "h3".toUTF8])
    ensure "H3R1 bodyless response trailers precede completed"
      (trailersBeforeCompleted events)
    ensure "H3R1 bodyless response completed once and last"
      (completedLastOnce events))
  let observed ← peerRequestFor peer handle.streamId
  liftIO (do
    ensureClientBidi "H3R1 bodyless request" handle observed
    ensureEq "H3R1 peer observed :method"
      (some "GET") (fieldText? observed.fields ":method")
    ensureEq "H3R1 peer observed :scheme"
      (some "https") (fieldText? observed.fields ":scheme")
    ensureEq "H3R1 peer observed :authority"
      (some "localhost") (fieldText? observed.fields ":authority")
    ensureEq "H3R1 peer observed :path"
      (some "/hello") (fieldText? observed.fields ":path")
    ensureEq "H3R1 peer observed regular header"
      (some "one") (fieldText? observed.fields "x-req")
    ensureBytesEq "H3R1 peer observed empty body"
      (ByteArray.empty) observed.body)

  -- 2. Whole-body POST request.
  let wholeBody : TransportQuic.Request :=
    { method := "POST"
      scheme := "https"
      authority := "localhost"
      path := "/echo"
      headers := #[TransportQuic.RequestField.ofString "content-type" "text/plain"]
      body := some "payload-body".toUTF8 }
  let postHandle ← mustTransport "H3R1 open whole-body"
    (TransportQuic.Client.openRequest client wholeBody)
  let _ ← responseEventsFor peer postHandle
  let observedPost ← peerRequestFor peer postHandle.streamId
  liftIO (do
    ensureClientBidi "H3R1 whole-body request" postHandle observedPost
    ensureEq "H3R1 peer observed POST method"
      (some "POST") (fieldText? observedPost.fields ":method")
    ensureBytesEq "H3R1 peer observed whole body"
      ("payload-body".toUTF8) observedPost.body)

  -- 3. Incremental request body sent through sendBody and finishBody.
  let incremental : TransportQuic.Request :=
    { method := "PUT"
      scheme := "https"
      authority := "localhost"
      path := "/stream"
      incrementalBody := true }
  let streamHandle ← mustTransport "H3R1 open incremental"
    (TransportQuic.Client.openRequest client incremental)
  let _ ← mustTransport "H3R1 sendBody part-one"
    (TransportQuic.RequestHandle.sendBody streamHandle "part-one".toUTF8 false)
  let _ ← mustTransport "H3R1 sendBody part-two"
    (TransportQuic.RequestHandle.sendBody streamHandle "part-two".toUTF8 false)
  let _ ← mustTransport "H3R1 finishBody"
    (TransportQuic.RequestHandle.finishBody streamHandle)
  let _ ← responseEventsFor peer streamHandle
  let observedIncremental ← peerRequestFor peer streamHandle.streamId
  liftIO (do
    ensureClientBidi "H3R1 incremental request" streamHandle observedIncremental
    ensureEq "H3R1 peer observed PUT method"
      (some "PUT") (fieldText? observedIncremental.fields ":method")
    ensureBytesEq "H3R1 peer observed concatenated incremental body"
      ("part-onepart-two".toUTF8) observedIncremental.body)

  -- 4. Repository Http.Request whole-body mapping.
  let httpHeader ← match Http.Header.of? "x-from" "http" with
    | .ok header => pure header
    | .error error => throw (.userError s!"H3R1: header construction failed: {reprStr error}")
  let httpRequest : Http.Request :=
    { method := .post
      url := { host := "localhost", path := "/via-http" }
      headers := #[httpHeader]
      body := "via-http".toUTF8 }
  let httpHandle ← mustTransport "H3R1 open Http.Request"
    (TransportQuic.Client.openHttpRequest client httpRequest)
  let _ ← responseEventsFor peer httpHandle
  let observedHttp ← peerRequestFor peer httpHandle.streamId
  liftIO (do
    ensureClientBidi "H3R1 mapped Http.Request" httpHandle observedHttp
    ensureEq "H3R1 peer observed mapped Http.Request method"
      (some "POST") (fieldText? observedHttp.fields ":method")
    ensureEq "H3R1 peer observed mapped Http.Request path"
      (some "/via-http") (fieldText? observedHttp.fields ":path")
    ensureEq "H3R1 peer observed mapped Http.Request header"
      (some "http") (fieldText? observedHttp.fields "x-from")
    ensureBytesEq "H3R1 peer observed mapped Http.Request body"
      ("via-http".toUTF8) observedHttp.body)

  let beforeRefusals ← liftIO (PeerHandle.observation peer)
  let beforeRefusalStreams :=
    beforeRefusals.requestStreams.toList.map fun request => request.streamId

  -- 5. bodySource is refused typed before any command is queued.
  let bodySourceRequest : Http.Request :=
    { method := .post
      url := { host := "localhost", path := "/source" }
      bodySource := some (Http.BodySource.ofBytes "source-body".toUTF8) }
  let _ ← expectTransportError "H3R1 bodySource refusal"
    (fun error => match error with
      | .unsupportedRequest _ => true
      | _ => false)
    (TransportQuic.Client.openHttpRequest client bodySourceRequest)

  -- 5b. A request carrying both whole-body bytes and a body source is refused typed.
  let conflictingRequest : Http.Request :=
    { method := .post
      url := { host := "localhost", path := "/conflict" }
      body := "conflict-body".toUTF8
      bodySource := some (Http.BodySource.ofBytes "conflict-source".toUTF8) }
  let _ ← expectTransportError "H3R1 bodyConflict refusal"
    (fun error => match error with
      | .unsupportedRequest _ => true
      | _ => false)
    (TransportQuic.Client.openHttpRequest client conflictingRequest)

  -- 6. Invalid request field is refused typed as requestRefused.
  let invalidRequest : TransportQuic.Request :=
    { method := "GET"
      scheme := "https"
      authority := "localhost"
      path := "/bad"
      headers := #[TransportQuic.RequestField.ofString "X-Uppercase" "no"] }
  let _ ← expectTransportError "H3R1 invalid field refusal"
    (fun error => match error with
      | .requestRefused _ => true
      | _ => false)
    (TransportQuic.Client.openRequest client invalidRequest)

  let afterRefusals ← liftIO (PeerHandle.observation peer)
  liftIO (do
    ensureEq "H3R1 refused requests add no peer request streams"
      beforeRefusalStreams
      (afterRefusals.requestStreams.toList.map fun request => request.streamId)
    ensure "H3R1 peer observation error remains none after refusals"
      afterRefusals.error.isNone)

  let finalObservation ← liftIO (TransportQuic.Client.observation client)
  liftIO (do
    ensureEq "H3R1 final observation active requests is zero"
      0 finalObservation.activeRequests
    ensureEq "H3R1 final observation buffered response bytes is zero"
      0 finalObservation.bufferedResponseBytes
    ensure "H3R1 final observation reports not closed" (!finalObservation.closed))

  let _ ← captureTransport (TransportQuic.Client.shutdown client)
  peerShutdown peer

/-- H3T1: loopback connect with ALPN h3, generated CA, mutual TLS, and typed configuration/TLS
refusals. -/
def connectGroup : CheckGroup :=
  { name := "H3T1"
    cases := [
      checkBool "H3T1 default TLS ALPN offer is h3"
        (({} : TransportQuic.TlsConfig).alpnProtocols == #["h3"]),
      checkBool "H3T1 Error.ofCloseCode 0x178 classifies ALPN refused"
        (isAlpnRefused (TransportQuic.Error.ofCloseCode 0x178 "close")),
      checkBool "H3T1 Error.ofCloseCode 0x12a classifies certificate refused"
        (isCertificateRefused (TransportQuic.Error.ofCloseCode 0x12a "close")),
      checkBool "H3T1 Error.ofCloseCode 0x12f classifies handshake failed"
        (isHandshakeFailed (TransportQuic.Error.ofCloseCode 0x12f "close")),
      checkBool "H3T1 Error.ofCloseCode 0x101 classifies protocol error"
        (isProtocolError (TransportQuic.Error.ofCloseCode 0x101 "close")),
      checkBool "H3T1 Error.ofCloseCode 0x200 classifies protocol error"
        (isProtocolError (TransportQuic.Error.ofCloseCode 0x200 "close")),
      checkBool "H3T1 Error.ofCloseCode 0x100 classifies closed"
        (isClosedError (TransportQuic.Error.ofCloseCode 0x100 "close")),
      checkBool "H3T1 Error.ofDriver ALPN refusal classifies ALPN refused"
        (isAlpnRefused (TransportQuic.Error.ofDriver (.engine (.tls .alpnNotNegotiated)))),
      checkBool "H3T1 Error.ofDriver cipher suite refusal classifies handshake failed"
        (isHandshakeFailed (TransportQuic.Error.ofDriver (.engine (.tls .cipherSuiteNotAllowed)))),
      checkBool "H3T1 Error.ofDriver handleClosed classifies closed"
        (isClosedError (TransportQuic.Error.ofDriver .handleClosed)),
      checkBool "H3T1 Error.ofTlsError untrusted CA classifies certificate refused"
        (isCertificateRefused (TransportQuic.Error.ofTlsError
          (.native (.refused .untrustedCa none)))),
      checkBool "H3T1 Error.ofTlsError client identity required classifies certificate refused"
        (isCertificateRefused (TransportQuic.Error.ofTlsError
          (.native (.refused .clientIdentityRequired none)))),
      checkBool "H3T1 Error.ofTlsError peer certificate required classifies certificate refused"
        (isCertificateRefused (TransportQuic.Error.ofTlsError
          (.native (.peerCertificateRequired (some 0x74))))),
      checkBool "H3T1 Error.ofTlsError ALPN alert classifies ALPN refused"
        (isAlpnRefused (TransportQuic.Error.ofTlsError
          (.native (.refused .handshake (some 0x78))))),
      checkBool "H3T1 Error.ofTlsError binding ALPN close code classifies ALPN refused"
        (isAlpnRefused (TransportQuic.Error.ofTlsError
          (.binding (.handshake (.alert 0x78))))),
      checkBool "H3T1 Error.ofTlsError binding certificate close code classifies certificate refused"
        (isCertificateRefused (TransportQuic.Error.ofTlsError
          (.binding (.handshake (.alert 0x74))))),
      checkBool "H3T1 Error.ofTlsError binding cipher suite refusal classifies handshake failed"
        (isHandshakeFailed (TransportQuic.Error.ofTlsError
          (.binding .cipherSuiteNotAllowed)))
    ]
    ioCases := [ checkIO "H3T1 connect, mTLS, and typed refusals"
      (runScenario "H3T1" h3t1Program) ] }

/-- H3R1: bodyless, whole-body, incremental, and mapped `Http.Request` exchange against the
scripted check peer, plus typed local request refusals. -/
def requestGroup : CheckGroup :=
  { name := "H3R1"
    ioCases := [ checkIO "H3R1 request/response events and local request refusals"
      (runScenario "H3R1" h3r1Program) ] }

end Baseline
end Contracts
end TransportQuicCheck
