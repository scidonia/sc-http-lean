import TransportQuicCheck
import TransportQuicCheck.Support
import TransportQuicCheck.PeerExt
import TransportQuic
import Http.H3
import Quic
import LeanIn

/-!
# Congestion-refusal retry contract: H3S5

Drives the public `TransportQuic.Client` / `RequestHandle` API over real loopback QUIC/TLS 1.3
against the scripted check peer in `PeerExt.lean`:

* an incremental POST uploading 32 x 1024 octets without wall-clock pacing, retrying only typed
  `Error.bodyTooLarge` after peer request progress, completes with the scripted response and
  leaves the connection open and usable;
* an oversized incremental chunk is refused locally with typed `Error.bodyTooLarge` at
  `Limits.sendBufferBytes` and the connection remains usable;
* a peer `STOP_SENDING` on an incremental upload stream surfaces typed `Error.stopSending`
  with the matching code rather than being treated as congestion retry or completion.

Every assertion is an `ensure`/`ensureEq`/`ensureBytesEq`; `runScenario` converts a throw into
the group's failing `IOCheckCase`.
-/

namespace TransportQuicCheck
namespace Contracts
namespace Congestion

open TransportQuicCheck
open TransportQuicCheck.PeerExt
open TransportQuic

private def hfield (name value : String) : Http.H3.Field :=
  { name := name.toUTF8, value := value.toUTF8 }

private def rf (name value : String) : RequestField :=
  RequestField.ofString name value

private def clientConfigFor (files : CredentialFiles) (clock : LeanIn.Runtime.Clock)
    (addr : Std.Net.SocketAddress) (limits : Limits := {}) : ClientConfig :=
  { remoteAddr := addr
    clock := clock
    tls :=
      { host := "localhost"
        caFile := some files.ca
        clientCertFile := some files.clientCert
        clientKeyFile := some files.clientKey }
    limits := limits }

private def requestFor (method path : String) : Request :=
  { method := method, scheme := "https", authority := "localhost", path := path }

private partial def collectEvents (label : String) (fuel : Nat)
    (handle : RequestHandle) (acc : List ResponseEvent) :
    IOAsync (List ResponseEvent) := do
  match fuel with
  | 0 => throw (.userError s!"{label}: too many response events")
  | fuel + 1 =>
      match ← mustTransport s!"{label} next?" (RequestHandle.next? handle) with
      | some event =>
          if event == .completed then
            pure (acc ++ [event])
          else
            collectEvents label fuel handle (acc ++ [event])
      | none => pure acc

private def drainEvents (label : String) (handle : RequestHandle) :
    IOAsync (List ResponseEvent) := do
  let events ← collectEvents label 128 handle []
  match ← mustTransport s!"{label} post-completion next?" (RequestHandle.next? handle) with
  | some _ => throw (.userError s!"{label}: next? returned an event after completion")
  | none => pure events

private def nextError (label : String) (expected : TransportQuic.Error → Bool)
    (handle : RequestHandle) : IOAsync TransportQuic.Error := do
  match ← captureTransport (RequestHandle.next? handle) with
  | .ok none =>
      throw (.userError s!"{label}: expected a typed failure, observed completion")
  | .ok (some event) =>
      throw (.userError s!"{label}: expected a typed failure, observed event {reprStr event}")
  | .error error =>
      if expected error then pure error
      else throw (.userError s!"{label}: unexpected typed failure: {error.describe}")

private def shutdownQuiet (client : Client) : IOAsync Unit := do
  let _ ← captureTransport (Client.shutdown client)
  pure ()

private def peerRequestFor (label : String) (peer : PeerExtHandle) (streamId : Nat) :
    IOAsync PeerExtRequest := do
  let observation ← liftIO (PeerExt.observation peer)
  match observation.requestStreams.find? (fun entry => entry.streamId == streamId) with
  | some request => pure request
  | none => throw (.userError s!"{label}: peer did not observe request stream {streamId}")

private def congestionChunk (index : Nat) : ByteArray :=
  ByteArray.mk ((List.range 1024).map fun offset =>
    UInt8.ofNat ((index * 31 + offset) % 251)).toArray

private partial def sendCongestionChunk (peer : PeerExtHandle) (handle : RequestHandle)
    (sendBound : Nat) (chunk : ByteArray) (attempts : Nat) : IOAsync Unit := do
  match ← captureTransport (RequestHandle.sendBody handle chunk false) with
  | .ok () => pure ()
  | .error (.bodyTooLarge limit) =>
      if limit != sendBound then
        throw (.userError s!"H3S5 upload chunk refused at send bound {limit}, expected {sendBound}")
      else
        match attempts with
        | 0 => throw (.userError s!"H3S5 upload chunk still refused at send bound {limit}")
        | attempts + 1 =>
            let progress ← liftIO (PeerExt.requestProgress peer)
            PeerExt.awaitRequestProgress peer (progress + 1)
            sendCongestionChunk peer handle sendBound chunk attempts
  | .error error => throw (.userError s!"H3S5 upload sendBody refused: {error.describe}")

private partial def sendCongestionAll (peer : PeerExtHandle) (handle : RequestHandle)
    (sendBound index total : Nat) (expected : ByteArray) : IOAsync ByteArray := do
  if index >= total then pure expected
  else
    let chunk := congestionChunk index
    sendCongestionChunk peer handle sendBound chunk 512
    sendCongestionAll peer handle sendBound (index + 1) total (expected ++ chunk)

private def h3s5Program : IOAsync Unit := do
  let files ← liftIO readCredentials
  let hc ← liftIO LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clock hc
  let congestionScript : PeerExtScript :=
    { status := 200
      headers := #[hfield "x-upload" "ok"]
      bodyChunks := #["uploaded".toUTF8] }
  let oversizedScript : PeerExtScript :=
    { status := 200
      responseGate := some "hold-oversized" }
  let refusedScript : PeerExtScript :=
    { status := 200
      responseGate := some "hold-refused" }
  let afterScript : PeerExtScript :=
    { status := 200
      bodyChunks := #["after-congestion-ok".toUTF8] }
  let peer ← peerStartExt clock files
    { maxData := 65536
      maxStreamDataBidiLocal := 65536
      maxStreamDataBidiRemote := 65536
      maxStreamDataUni := 65536
      responses := #[
        ("/upload-congestion", congestionScript),
        ("/upload-oversized", oversizedScript),
        ("/upload-refused", refusedScript),
        ("/after-congestion", afterScript)] }
  let limits : Limits :=
    { sendBufferBytes := 4096
      maxFrameSize := 1024 }
  let client ← mustTransport "H3S5 connect"
    (Client.start (clientConfigFor files clock peer.addr limits))
  PeerExt.awaitGate peer "server-ready"

  -- Large unpaced incremental upload: 32 x 1024 octets, retrying only typed send-bound refusals.
  let uploadRequest : Request :=
    { method := "POST", scheme := "https", authority := "localhost",
      path := "/upload-congestion", incrementalBody := true }
  let uploadHandle ← mustTransport "H3S5 open congestion upload"
    (Client.openRequest client uploadRequest)
  PeerExt.awaitGate peer s!"stream-accepted:{uploadHandle.streamId}"
  let expectedBody ← sendCongestionAll peer uploadHandle limits.sendBufferBytes 0 32 ByteArray.empty
  liftIO (ensureEq "H3S5 congestion upload expected body size" (32768 : Nat) expectedBody.size)
  let _ ← mustTransport "H3S5 finish congestion upload" (RequestHandle.finishBody uploadHandle)
  let uploadEvents ← drainEvents "H3S5 congestion upload" uploadHandle
  liftIO (ensureEq "H3S5 unpaced incremental upload completes with scripted response"
    ([.head { status := 200, headers := #[rf "x-upload" "ok"] },
      .data "uploaded".toUTF8, .completed] : List ResponseEvent) uploadEvents)
  let observedUpload ← peerRequestFor "H3S5 congestion upload" peer uploadHandle.streamId
  liftIO (ensureBytesEq "H3S5 peer observes the exact 32768-octet upload body"
    expectedBody observedUpload.body)
  let afterUploadObs ← liftIO (Client.observation client)
  liftIO (do
    ensure "H3S5 connection remains open after the congestion-refusal upload"
      (!afterUploadObs.closed)
    ensure "H3S5 connection remains established after the congestion-refusal upload"
      (afterUploadObs.driver.status == Quic.Connection.Engine.Status.established))

  -- Control A: an oversized chunk is refused locally at sendBufferBytes and not swallowed.
  let oversizedHandle ← mustTransport "H3S5 open oversized upload"
    (Client.openRequest client
      { method := "POST", scheme := "https", authority := "localhost",
        path := "/upload-oversized", incrementalBody := true })
  let oversizedChunk := ByteArray.mk (Array.replicate 8192 (0x41 : UInt8))
  let _ ← expectTransportError "H3S5 oversized chunk refused typed at sendBufferBytes"
    (fun error =>
      match error with
      | .bodyTooLarge limit => limit == limits.sendBufferBytes
      | _ => false)
    (RequestHandle.sendBody oversizedHandle oversizedChunk false)
  let _ ← mustTransport "H3S5 cancel oversized upload" (RequestHandle.cancel oversizedHandle)
  let afterOversizedObs ← liftIO (Client.observation client)
  liftIO (ensure "H3S5 connection remains open after the local send-bound refusal"
    (!afterOversizedObs.closed))

  -- Control B: peer STOP_SENDING on an incremental upload stream remains a typed refusal.
  let refusedHandle ← mustTransport "H3S5 open refused upload"
    (Client.openRequest client
      { method := "POST", scheme := "https", authority := "localhost",
        path := "/upload-refused", incrementalBody := true })
  PeerExt.awaitGate peer s!"stream-accepted:{refusedHandle.streamId}"
  let refusedChunk := ByteArray.mk #[0x10, 0x20, 0x30]
  let _ ← mustTransport "H3S5 send refused upload chunk"
    (RequestHandle.sendBody refusedHandle refusedChunk false)
  let _ ← mustTransport "H3S5 finish refused upload" (RequestHandle.finishBody refusedHandle)
  PeerExt.awaitRequests peer 2
  PeerExt.stopSendingRequestStream peer refusedHandle.streamId 0x10c
  let _ ← nextError "H3S5 peer STOP_SENDING remains typed, not congestion retry or completion"
    (fun error =>
      match error with
      | .stopSending code => code == 0x10c
      | _ => false) refusedHandle

  -- The connection stays usable after both controls and the congestion upload.
  let afterHandle ← mustTransport "H3S5 open after-congestion request"
    (Client.openRequest client (requestFor "GET" "/after-congestion"))
  let afterEvents ← drainEvents "H3S5 after-congestion" afterHandle
  liftIO (ensureEq "H3S5 following small GET completes on the same connection"
    ([.head { status := 200, headers := #[] },
      .data "after-congestion-ok".toUTF8, .completed] : List ResponseEvent) afterEvents)
  let observation ← liftIO (PeerExt.observation peer)
  liftIO (do
    ensure s!"H3S5 peer observed error: {reprStr observation.error}" observation.error.isNone
    ensure "H3S5 peer recorded its STOP_SENDING"
      (observation.serverStops.any fun entry =>
        entry.1 == refusedHandle.streamId && entry.2 == 0x10c))
  shutdownQuiet client
  PeerExt.peerShutdownExt peer

/-- H3S5: congestion-refusal retry on unpaced incremental upload with local-bound and
peer-STOP_SENDING controls. -/
def group : CheckGroup :=
  { name := "H3S5"
    ioCases :=
      [ checkIO "H3S5 unpaced incremental upload, local send-bound refusal, peer STOP_SENDING"
          (runScenario "H3S5" h3s5Program) ] }

end Congestion
end Contracts
end TransportQuicCheck
