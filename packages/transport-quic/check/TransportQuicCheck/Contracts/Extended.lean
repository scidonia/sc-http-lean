import TransportQuicCheck
import TransportQuicCheck.Support
import TransportQuicCheck.PeerExt
import TransportQuic
import Http.H3
import LeanIn

/-!
# Slice-5 extended behavior contracts: H3S1–H3S4

These groups drive the public `TransportQuic.Client` / `RequestHandle` API over real loopback
QUIC/TLS 1.3 against the scripted check peer in `PeerExt.lean`:

* `H3S1` concurrent request handles, interleaved responses, dynamic QPACK inserts and a blocked
  response field section resolved from the server encoder stream;
* `H3S2` per-request cancel and explicit `Quic.Time` deadline emitting `H3_REQUEST_CANCELLED`
  reset/STOP_SENDING for that stream only, peer RESET_STREAM/STOP_SENDING mapping to typed
  handle failures, sibling completion and continued connection use;
* `H3S3` bounded paused-consumer response buffering with peer QUIC flow-control blocking, a
  proceeding sibling, and incremental request upload under constrained peer credit with a
  bounded send buffer/refusal and exact peer-observed bytes;
* `H3S4` peer GOAWAY last-stream scoping, graceful idempotent close/drain, idle timeout, and
  mid-stream connection close mapped to typed errors on active handles.

Every assertion is an `ensure`/`ensureEq`/`ensureBytesEq` (PASS silently, FAIL throws a readable
message); `runScenario` converts a throw into the group's failing `IOCheckCase`, so the check
executable prints `FAIL H3Sx/...` and exits nonzero through the existing `Contracts` runner.
-/

namespace TransportQuicCheck
namespace Contracts
namespace Extended

open TransportQuicCheck
open TransportQuicCheck.PeerExt
open TransportQuic

/-! ## Shared scenario helpers -/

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

/-- Collect every response event through `.completed` and assert the following `next?` is
`none`. -/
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

private def expectNextNone (label : String) (handle : RequestHandle) : IOAsync Unit := do
  match ← mustTransport label (RequestHandle.next? handle) with
  | some _ => throw (.userError s!"{label}: expected none, observed an event")
  | none => pure ()

private def shutdownQuiet (client : Client) : IOAsync Unit := do
  let _ ← captureTransport (Client.shutdown client)
  pure ()

private def peerNoError (label : String) (peer : PeerExtHandle) : IOAsync Unit := do
  let observation ← liftIO (PeerExt.observation peer)
  liftIO (ensure s!"{label}: peer observed error: {reprStr observation.error}"
    observation.error.isNone)

private def peerRequestFor (label : String) (peer : PeerExtHandle) (streamId : Nat) :
    IOAsync PeerExtRequest := do
  let observation ← liftIO (PeerExt.observation peer)
  match observation.requestStreams.find? (fun entry => entry.streamId == streamId) with
  | some request => pure request
  | none => throw (.userError s!"{label}: peer did not observe request stream {streamId}")

private def peerFieldText? (fields : Array Http.H3.Field) (name : String) : Option String :=
  match fields.find? (fun field => String.fromUTF8! field.name == name) with
  | some field => some (String.fromUTF8! field.value)
  | none => none

private def logIndexOf (entries : Array String) (entry : String) : Option Nat :=
  entries.findIdx? (fun item => item == entry)

private def bytesSentOn (entries : Array (Nat × Nat)) (streamId : Nat) : Nat :=
  entries.foldl (fun total entry =>
    if entry.1 == streamId then total + entry.2 else total) 0

/-- Advance the harness clock through its pending deadlines up to `target`, yielding to the
scheduler whenever no timer is pending yet (so the driver loop can arm the next timer) until
`isDone` holds or the bounded turn budget is spent. -/
private def yieldClock (clock : LeanIn.Runtime.Clock) : IOAsync Unit :=
  LeanIn.Task.EAsync.ofAsync (clock.sleep 0)

private partial def driveClock (hc : LeanIn.Runtime.HarnessClock)
    (clock : LeanIn.Runtime.Clock) (target : Nat)
    (isDone : IO Bool := pure false) (fuel : Nat := 64) : IOAsync Unit := do
  match fuel with
  | 0 => pure ()
  | fuel + 1 =>
      if ← liftIO isDone then pure ()
      else
        let now ← liftIO (LeanIn.Runtime.HarnessClock.now hc)
        if now >= target then pure ()
        else
          let pending ← liftIO (LeanIn.Runtime.HarnessClock.pending hc)
          if pending > 0 then
            let _ ← liftIO (LeanIn.Runtime.HarnessClock.advance hc)
          else
            yieldClock clock
          driveClock hc clock target isDone fuel

/-! ## H3S1 — concurrent streams and dynamic QPACK blocked response -/

private def h3s1Program : IOAsync Unit := do
  let files ← liftIO readCredentials
  let hc ← liftIO LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clock hc
  let dynamicScript : PeerExtScript :=
    { status := 200
      headers := #[hfield "x-static" "one"]
      dynamicCapacity := 220
      dynamicInserts := #[
        ("x-dyn".toUTF8, "alpha".toUTF8),
        ("x-dyn2".toUTF8, "beta".toUTF8)]
      dynamicHeaders := #[0, 1]
      sendHeadBeforeInserts := true
      insertGate := some "dyn-insert"
      afterHeadSignal := some "dyn-head-sent"
      bodyChunks := #["dynamic-".toUTF8, "body".toUTF8]
      trailers := #[hfield "x-end" "dynamic"] }
  let plainScript : PeerExtScript :=
    { status := 201
      headers := #[hfield "x-plain" "yes"]
      responseGate := some "plain-start"
      bodyChunks := #["plain-body".toUTF8]
      trailers := #[hfield "x-end" "plain"] }
  let peer ← peerStartExt clock files
    { responses := #[("/dynamic", dynamicScript), ("/plain", plainScript)] }
  let client ← mustTransport "H3S1 connect"
    (Client.start (clientConfigFor files clock peer.addr))
  PeerExt.awaitGate peer "server-ready"
  let dynHandle ← mustTransport "H3S1 open dynamic"
    (Client.openRequest client (requestFor "GET" "/dynamic"))
  let plainHandle ← mustTransport "H3S1 open plain"
    (Client.openRequest client (requestFor "GET" "/plain"))
  liftIO (do
    ensure "H3S1 concurrent handles have distinct stream ids"
      (dynHandle.streamId != plainHandle.streamId)
    ensureEq "H3S1 client bidi stream ids are 0 and 4"
      ([0, 4] : List Nat) [dynHandle.streamId, plainHandle.streamId])

  PeerExt.awaitRequests peer 2
  PeerExt.awaitGate peer "dyn-head-sent"
  let afterHead ← liftIO (PeerExt.observation peer)
  liftIO (do
    ensure "H3S1 peer observed both request streams"
      (afterHead.requestStreams.size == 2)
    ensure "H3S1 peer recorded the blocked dynamic head before inserts"
      ((logIndexOf afterHead.wireLog s!"head-sent:{dynHandle.streamId}").isSome)
    ensure "H3S1 no dynamic insert had been sent when the blocked head arrived"
      afterHead.dynamicInsertsSent.isEmpty)

  -- Release the plain response while the dynamic response stays blocked, proving interleaving.
  PeerExt.releaseGate peer "plain-start"
  let plainEvents ← drainEvents "H3S1 plain" plainHandle
  let expectedPlain : List ResponseEvent :=
    [ .head { status := 201, headers := #[rf "x-plain" "yes"] },
      .data "plain-body".toUTF8,
      .trailers #[rf "x-end" "plain"],
      .completed ]
  liftIO (ensureEq "H3S1 plain response events are isolated and ordered"
    expectedPlain plainEvents)
  let afterPlain ← liftIO (PeerExt.observation peer)
  liftIO (do
    ensure "H3S1 plain response completed at the peer"
      (afterPlain.responseCompleted.contains plainHandle.streamId)
    ensure "H3S1 dynamic response is still pending while inserts are held"
      (!afterPlain.responseCompleted.contains dynHandle.streamId))

  -- Release the dynamic inserts; the blocked field section resolves end to end.
  PeerExt.releaseGate peer "dyn-insert"
  let dynEvents ← drainEvents "H3S1 dynamic" dynHandle
  let expectedDynamic : List ResponseEvent :=
    [ .head { status := 200, headers := #[
        rf "x-static" "one", rf "x-dyn" "alpha", rf "x-dyn2" "beta"] },
      .data "dynamic-".toUTF8,
      .data "body".toUTF8,
      .trailers #[rf "x-end" "dynamic"],
      .completed ]
  liftIO (ensureEq "H3S1 dynamic QPACK response resolves with its own fields and body"
    expectedDynamic dynEvents)
  expectNextNone "H3S1 dynamic post-completion" dynHandle

  PeerExt.awaitGate peer s!"section-ack:{dynHandle.streamId}"
  let finalObs ← liftIO (PeerExt.observation peer)
  liftIO (do
    ensure s!"H3S1 peer observed no error: {reprStr finalObs.error}" finalObs.error.isNone
    ensure "H3S1 both responses completed at the peer"
      (finalObs.responseCompleted.contains dynHandle.streamId
        && finalObs.responseCompleted.contains plainHandle.streamId)
    ensure "H3S1 peer recorded both dynamic insert names"
      (finalObs.dynamicInsertsSent.contains "x-dyn"
        && finalObs.dynamicInsertsSent.contains "x-dyn2")
    let headIndex? := logIndexOf finalObs.wireLog s!"head-sent:{dynHandle.streamId}"
    let insertIndex? :=
      logIndexOf finalObs.wireLog s!"insert-sent:{dynHandle.streamId}:x-dyn"
    match headIndex?, insertIndex? with
    | some headIndex, some insertIndex =>
        ensure "H3S1 blocked response head preceded its dynamic insert on the wire"
          (headIndex < insertIndex)
    | _, _ => throw (IO.userError "H3S1 wire log lacks head/insert ordering rows")
    ensure "H3S1 client acknowledged the dynamic field section on its decoder stream"
      (finalObs.clientDecoderInstructions.any fun instruction =>
        match instruction with
        | .sectionAcknowledgment streamId => streamId == dynHandle.streamId
        | _ => false))
  shutdownQuiet client
  PeerExt.peerShutdownExt peer

/-! ## H3S2 — cancellation, deadline, peer reset/STOP_SENDING -/

private def h3s2Cancel (files : CredentialFiles) (_hc : LeanIn.Runtime.HarnessClock)
    (clock : LeanIn.Runtime.Clock) : IOAsync Unit := do
  let siblingScript : PeerExtScript :=
    { status := 200
      headers := #[hfield "x-sib" "yes"]
      responseGate := some "sib-release"
      bodyChunks := #["sibling-ok".toUTF8] }
  let afterScript : PeerExtScript :=
    { status := 200
      bodyChunks := #["after-cancel-ok".toUTF8] }
  let peer ← peerStartExt clock files
    { responses := #[
        ("/sibling", siblingScript),
        ("/after-cancel", afterScript)] }
  let client ← mustTransport "H3S2 cancel connect"
    (Client.start (clientConfigFor files clock peer.addr))
  PeerExt.awaitGate peer "server-ready"
  let cancelRequest : Request :=
    { method := "POST", scheme := "https", authority := "localhost", path := "/cancel",
      incrementalBody := true }
  let cancelHandle ← mustTransport "H3S2 open incremental cancel request"
    (Client.openRequest client cancelRequest)
  let _ ← mustTransport "H3S2 send partial request body"
    (RequestHandle.sendBody cancelHandle "partial".toUTF8 false)
  let siblingHandle ← mustTransport "H3S2 open sibling"
    (Client.openRequest client (requestFor "GET" "/sibling"))
  PeerExt.awaitRequests peer 1
  let _ ← mustTransport "H3S2 cancel request"
    (RequestHandle.cancel cancelHandle)
  let _ ← nextError "H3S2 cancelled handle" (fun error =>
    match error with
    | .streamCancelled => true
    | _ => false) cancelHandle
  PeerExt.releaseGate peer "sib-release"
  let siblingEvents ← drainEvents "H3S2 sibling" siblingHandle
  let expectedSibling : List ResponseEvent :=
    [ .head { status := 200, headers := #[rf "x-sib" "yes"] },
      .data "sibling-ok".toUTF8,
      .completed ]
  liftIO (ensureEq "H3S2 sibling completes after the other handle is cancelled"
    expectedSibling siblingEvents)
  let afterHandle ← mustTransport "H3S2 open after cancel"
    (Client.openRequest client (requestFor "GET" "/after-cancel"))
  let afterEvents ← drainEvents "H3S2 after cancel" afterHandle
  liftIO (ensureEq "H3S2 connection remains usable after cancellation"
    ([.head { status := 200, headers := #[] },
      .data "after-cancel-ok".toUTF8, .completed] : List ResponseEvent)
    afterEvents)
  let observation ← liftIO (PeerExt.observation peer)
  liftIO (do
    ensure s!"H3S2 cancel peer error: {reprStr observation.error}"
      observation.error.isNone
    ensure "H3S2 peer observed H3_REQUEST_CANCELLED reset (0x10c) on the cancelled stream"
      (observation.resets.any fun entry =>
        entry.1 == cancelHandle.streamId && entry.2 == 0x10c))
  shutdownQuiet client
  PeerExt.peerShutdownExt peer

private def h3s2Deadline (files : CredentialFiles) (hc : LeanIn.Runtime.HarnessClock)
    (clock : LeanIn.Runtime.Clock) : IOAsync Unit := do
  let siblingScript : PeerExtScript :=
    { status := 200
      responseGate := some "deadline-sib-release"
      bodyChunks := #["deadline-sibling-ok".toUTF8] }
  let afterScript : PeerExtScript :=
    { status := 200
      bodyChunks := #["after-deadline-ok".toUTF8] }
  let peer ← peerStartExt clock files
    { responses := #[
        ("/deadline-sibling", siblingScript),
        ("/after-deadline", afterScript)] }
  let client ← mustTransport "H3S2 deadline connect"
    (Client.start (clientConfigFor files clock peer.addr))
  PeerExt.awaitGate peer "server-ready"
  let now ← liftIO (LeanIn.Runtime.HarnessClock.now hc)
  let deadline := now + 50_000_000
  let deadlineRequest : Request :=
    { method := "POST", scheme := "https", authority := "localhost", path := "/deadline",
      incrementalBody := true }
  let deadlineHandle ← mustTransport "H3S2 open deadline request"
    (Client.openRequest client deadlineRequest { deadline := some deadline })
  let _ ← mustTransport "H3S2 deadline partial body"
    (RequestHandle.sendBody deadlineHandle "partial".toUTF8 false)
  let siblingHandle ← mustTransport "H3S2 deadline sibling"
    (Client.openRequest client (requestFor "GET" "/deadline-sibling"))
  PeerExt.awaitRequests peer 1
  driveClock hc clock deadline
  let _ ← nextError "H3S2 deadline handle" (fun error =>
    match error with
    | .deadline => true
    | _ => false) deadlineHandle
  PeerExt.releaseGate peer "deadline-sib-release"
  let siblingEvents ← drainEvents "H3S2 deadline sibling" siblingHandle
  liftIO (ensureEq "H3S2 sibling completes after sibling deadline expires"
    ([.head { status := 200, headers := #[] },
      .data "deadline-sibling-ok".toUTF8, .completed] : List ResponseEvent)
    siblingEvents)
  let afterHandle ← mustTransport "H3S2 open after deadline"
    (Client.openRequest client (requestFor "GET" "/after-deadline"))
  let afterEvents ← drainEvents "H3S2 after deadline" afterHandle
  liftIO (ensureEq "H3S2 connection remains usable after a deadline"
    ([.head { status := 200, headers := #[] },
      .data "after-deadline-ok".toUTF8, .completed] : List ResponseEvent)
    afterEvents)
  let observation ← liftIO (PeerExt.observation peer)
  liftIO (do
    ensure s!"H3S2 deadline peer error: {reprStr observation.error}"
      observation.error.isNone
    ensure "H3S2 peer observed H3_REQUEST_CANCELLED reset (0x10c) for the expired deadline"
      (observation.resets.any fun entry =>
        entry.1 == deadlineHandle.streamId && entry.2 == 0x10c))
  shutdownQuiet client
  PeerExt.peerShutdownExt peer

private def h3s2PeerTerminals (files : CredentialFiles) (_hc : LeanIn.Runtime.HarnessClock)
    (clock : LeanIn.Runtime.Clock) : IOAsync Unit := do
  let resetScript : PeerExtScript := { responseGate := some "hold-reset" }
  let stopScript : PeerExtScript := { responseGate := some "hold-stop" }
  let afterScript : PeerExtScript :=
    { status := 200, bodyChunks := #["after-term-ok".toUTF8] }
  let peer ← peerStartExt clock files
    { responses := #[
        ("/peer-reset", resetScript),
        ("/peer-stop", stopScript),
        ("/after-peer-term", afterScript)] }
  let client ← mustTransport "H3S2 peer-term connect"
    (Client.start (clientConfigFor files clock peer.addr))
  PeerExt.awaitGate peer "server-ready"
  let resetHandle ← mustTransport "H3S2 open peer-reset request"
    (Client.openRequest client (requestFor "GET" "/peer-reset"))
  PeerExt.awaitRequests peer 1
  PeerExt.resetRequestStream peer resetHandle.streamId 0x105
  let _ ← nextError "H3S2 peer reset maps typed" (fun error =>
    match error with
    | .streamReset code => code == 0x105
    | _ => false) resetHandle

  let stopHandle ← mustTransport "H3S2 open peer-stop request"
    (Client.openRequest client (requestFor "GET" "/peer-stop"))
  PeerExt.awaitRequests peer 2
  PeerExt.stopSendingRequestStream peer stopHandle.streamId 0x10c
  let _ ← nextError "H3S2 peer STOP_SENDING maps typed" (fun error =>
    match error with
    | .stopSending code => code == 0x10c
    | _ => false) stopHandle

  let afterHandle ← mustTransport "H3S2 open after peer terminal"
    (Client.openRequest client (requestFor "GET" "/after-peer-term"))
  let afterEvents ← drainEvents "H3S2 after peer terminal" afterHandle
  liftIO (ensureEq "H3S2 connection remains usable after peer reset/STOP_SENDING"
    ([.head { status := 200, headers := #[] },
      .data "after-term-ok".toUTF8, .completed] : List ResponseEvent)
    afterEvents)
  let observation ← liftIO (PeerExt.observation peer)
  liftIO (do
    ensure s!"H3S2 peer-term peer error: {reprStr observation.error}"
      observation.error.isNone
    ensure "H3S2 peer recorded its RESET_STREAM"
      (observation.serverResets.any fun entry =>
        entry.1 == resetHandle.streamId && entry.2 == 0x105)
    ensure "H3S2 peer recorded its STOP_SENDING"
      (observation.serverStops.any fun entry =>
        entry.1 == stopHandle.streamId && entry.2 == 0x10c))
  shutdownQuiet client
  PeerExt.peerShutdownExt peer

/-! ## H3S3 — flow control, bounded backpressure, constrained upload -/

private partial def sendUploadChunk (peer : PeerExtHandle) (handle : RequestHandle)
    (chunk : ByteArray) (attempts : Nat) : IOAsync Unit := do
  match ← captureTransport (RequestHandle.sendBody handle chunk false) with
  | .ok () => pure ()
  | .error (.bodyTooLarge limit) =>
      match attempts with
      | 0 =>
          throw (.userError s!"H3S3 upload chunk still refused at send bound {limit}")
      | attempts + 1 =>
          let progress ← liftIO (PeerExt.requestProgress peer)
          PeerExt.awaitRequestProgress peer (progress + 1)
          sendUploadChunk peer handle chunk attempts
  | .error error => throw (.userError s!"H3S3 sendBody refused: {error.describe}")

private def uploadChunk (index : Nat) : ByteArray :=
  ByteArray.mk ((List.range 256).map fun offset =>
    UInt8.ofNat ((index * 31 + offset) % 251)).toArray

private partial def sendUploadAll (peer : PeerExtHandle) (handle : RequestHandle)
    (index total : Nat) (expected : ByteArray) : IOAsync ByteArray := do
  if index >= total then pure expected
  else
    let chunk := uploadChunk index
    sendUploadChunk peer handle chunk 256
    sendUploadAll peer handle (index + 1) total (expected ++ chunk)

private def h3s3PausedResponse (files : CredentialFiles) (_hc : LeanIn.Runtime.HarnessClock)
    (clock : LeanIn.Runtime.Clock) : IOAsync Unit := do
  let chunk := ByteArray.mk (Array.replicate 512 (0x2E : UInt8))
  let chunks := Array.replicate 32 chunk
  let largeScript : PeerExtScript :=
    { status := 200
      headers := #[hfield "x-large" "yes"]
      responseGate := some "large-start"
      bodyChunks := chunks
      bodyChunkGates := #[none, none, none, none, some "large-continue"]
      chunkSignals := #[none, none, none, some "large-fourth-sent", some "large-fifth-sent"] }
  let smallScript : PeerExtScript :=
    { status := 200, bodyChunks := #["sibling-ok".toUTF8] }
  let peekScript : PeerExtScript :=
    { status := 200, bodyChunks := #["probe-ok".toUTF8] }
  let peer ← peerStartExt clock files
    { serverSendBufferBytes := 1024
      responses := #[
        ("/large", largeScript),
        ("/large-sibling", smallScript),
        ("/large-probe", peekScript)] }
  let limits : Limits :=
    { maxBufferedResponseBytes := 1024
      maxFrameSize := 512
      maxData := 8192
      maxStreamData := 4096
      sendBufferBytes := 1024 }
  let client ← mustTransport "H3S3 paused connect"
    (Client.start (clientConfigFor files clock peer.addr limits))
  PeerExt.awaitGate peer "server-ready"
  let largeHandle ← mustTransport "H3S3 open large response"
    (Client.openRequest client (requestFor "GET" "/large"))
  PeerExt.releaseGate peer "large-start"
  let headEvent ← mustTransport "H3S3 read large head"
    (RequestHandle.next? largeHandle)
  liftIO (ensureEq "H3S3 paused consumer sees the response head before pausing"
    (some (.head { status := 200, headers := #[rf "x-large" "yes"] })) headEvent)

  -- Let the peer write the first four chunks, then hold before the fifth chunk's gate.
  PeerExt.awaitGate peer "large-fourth-sent"
  let siblingHandle ← mustTransport "H3S3 open sibling while paused"
    (Client.openRequest client (requestFor "GET" "/large-sibling"))
  let siblingEvents ← drainEvents "H3S3 sibling" siblingHandle
  liftIO (ensureEq "H3S3 sibling proceeds while the large response consumer is paused"
    ([.head { status := 200, headers := #[] },
      .data "sibling-ok".toUTF8, .completed] : List ResponseEvent)
    siblingEvents)
  let pausedObs ← liftIO (Client.observation client)
  liftIO (ensure "H3S3 buffered response bytes stay within maxBufferedResponseBytes while paused"
    (pausedObs.bufferedResponseBytes ≤ limits.maxBufferedResponseBytes))
  let beforeRelease ← liftIO (PeerExt.observation peer)
  liftIO (ensure "H3S3 large response has not completed while the consumer is paused"
    (!beforeRelease.responseCompleted.contains largeHandle.streamId))

  -- Release the next chunk: the peer's send buffer holds only two framed chunks, so a following
  -- write parks on QUIC flow control/send-buffer capacity while the client withholds reads.
  PeerExt.releaseGate peer "large-continue"
  PeerExt.awaitGate peer "large-fifth-sent"
  let probeHandle ← mustTransport "H3S3 open probe while blocked"
    (Client.openRequest client (requestFor "GET" "/large-probe"))
  let probeEvents ← drainEvents "H3S3 probe" probeHandle
  liftIO (ensureEq "H3S3 probe completes while the large peer send is blocked"
    ([.head { status := 200, headers := #[] },
      .data "probe-ok".toUTF8, .completed] : List ResponseEvent)
    probeEvents)
  let blockedObs ← liftIO (PeerExt.observation peer)
  let afterObs ← liftIO (Client.observation client)
  liftIO (do
    ensure s!"H3S3 large peer error: {reprStr blockedObs.error}" blockedObs.error.isNone
    ensure "H3S3 large response did not complete under a paused consumer"
      (!blockedObs.responseCompleted.contains largeHandle.streamId)
    ensure "H3S3 peer has a started response chunk not yet sent (send blocked)"
      (blockedObs.responseChunksStarted.size > blockedObs.responseChunksSent.size)
    ensure "H3S3 peer sent only a bounded prefix of the large response"
      (bytesSentOn blockedObs.responseBytesSent largeHandle.streamId < 32 * 512)
    ensure "H3S3 client buffered response bytes remain bounded after the probe"
      (afterObs.bufferedResponseBytes ≤ limits.maxBufferedResponseBytes))
  shutdownQuiet client
  PeerExt.peerShutdownExt peer

private def h3s3Upload (files : CredentialFiles) (_hc : LeanIn.Runtime.HarnessClock)
    (clock : LeanIn.Runtime.Clock) : IOAsync Unit := do
  let uploadScript : PeerExtScript :=
    { status := 200
      headers := #[hfield "x-upload" "ok"]
      bodyChunks := #["uploaded".toUTF8] }
  let peer ← peerStartExt clock files
    { maxData := 1024
      maxStreamDataBidiLocal := 1024
      maxStreamDataBidiRemote := 1024
      maxStreamDataUni := 1024
      responses := #[("/upload", uploadScript)] }
  let limits : Limits :=
    { sendBufferBytes := 4096
      maxFrameSize := 256 }
  let client ← mustTransport "H3S3 upload connect"
    (Client.start (clientConfigFor files clock peer.addr limits))
  PeerExt.awaitGate peer "server-ready"
  let uploadRequest : Request :=
    { method := "POST", scheme := "https", authority := "localhost", path := "/upload",
      incrementalBody := true }
  let uploadHandle ← mustTransport "H3S3 open upload"
    (Client.openRequest client uploadRequest)
  PeerExt.awaitGate peer s!"stream-accepted:{uploadHandle.streamId}"
  let expectedBody ← sendUploadAll peer uploadHandle 0 16 ByteArray.empty
  liftIO (ensureEq "H3S3 upload expected body size" (4096 : Nat) expectedBody.size)
  let oversized := ByteArray.mk (Array.replicate 8192 (0x41 : UInt8))
  let _ ← expectTransportError "H3S3 oversized body chunk refused at sendBufferBytes"
    (fun error =>
      match error with
      | .bodyTooLarge limit => limit == limits.sendBufferBytes
      | _ => false)
    (RequestHandle.sendBody uploadHandle oversized false)
  let _ ← mustTransport "H3S3 finish upload" (RequestHandle.finishBody uploadHandle)
  let uploadEvents ← drainEvents "H3S3 upload" uploadHandle
  liftIO (ensureEq "H3S3 upload response completes"
    ([.head { status := 200, headers := #[rf "x-upload" "ok"] },
      .data "uploaded".toUTF8, .completed] : List ResponseEvent)
    uploadEvents)
  let observed ← peerRequestFor "H3S3 upload" peer uploadHandle.streamId
  liftIO (ensureBytesEq "H3S3 constrained-credit upload receives exact bytes"
    expectedBody observed.body)
  let observation ← liftIO (PeerExt.observation peer)
  liftIO (ensure s!"H3S3 upload peer error: {reprStr observation.error}"
    observation.error.isNone)
  shutdownQuiet client
  PeerExt.peerShutdownExt peer

/-! ## H3S4 — GOAWAY, close/drain, idle timeout, connection close -/

private def h3s4GoAway (files : CredentialFiles) (_hc : LeanIn.Runtime.HarnessClock)
    (clock : LeanIn.Runtime.Clock) : IOAsync Unit := do
  let lowScript : PeerExtScript :=
    { status := 200
      responseGate := some "low-release"
      bodyChunks := #["low-ok".toUTF8] }
  let highScript : PeerExtScript :=
    { status := 200
      responseGate := some "high-never"
      bodyChunks := #["high-never".toUTF8] }
  let peer ← peerStartExt clock files
    { responses := #[("/low", lowScript), ("/high", highScript)] }
  let client ← mustTransport "H3S4 goaway connect"
    (Client.start (clientConfigFor files clock peer.addr))
  PeerExt.awaitGate peer "server-ready"
  let lowHandle ← mustTransport "H3S4 open low"
    (Client.openRequest client (requestFor "GET" "/low"))
  let highHandle ← mustTransport "H3S4 open high"
    (Client.openRequest client (requestFor "GET" "/high"))
  PeerExt.awaitRequests peer 2
  PeerExt.sendGoAway peer 0
  let _ ← nextError "H3S4 request above GOAWAY last id" (fun error =>
    match error with
    | .goAway lastStreamId => lastStreamId == 0
    | _ => false) highHandle
  PeerExt.releaseGate peer "low-release"
  let lowEvents ← drainEvents "H3S4 low" lowHandle
  liftIO (ensureEq "H3S4 request at/below GOAWAY last id completes"
    ([.head { status := 200, headers := #[] },
      .data "low-ok".toUTF8, .completed] : List ResponseEvent)
    lowEvents)
  let observation ← liftIO (PeerExt.observation peer)
  liftIO (do
    ensure s!"H3S4 goaway peer error: {reprStr observation.error}"
      observation.error.isNone
    ensureEq "H3S4 peer recorded the GOAWAY last stream id"
      (some 0) observation.goAwaySent
    ensure "H3S4 low request completed at the peer"
      (observation.responseCompleted.contains lowHandle.streamId))
  shutdownQuiet client
  PeerExt.peerShutdownExt peer

private def h3s4CloseDrain (files : CredentialFiles) (hc : LeanIn.Runtime.HarnessClock)
    (clock : LeanIn.Runtime.Clock) : IOAsync Unit := do
  let holdScript : PeerExtScript := { responseGate := some "close-never" }
  let peer ← peerStartExt clock files { defaultResponse := holdScript }
  let client ← mustTransport "H3S4 close connect"
    (Client.start (clientConfigFor files clock peer.addr))
  PeerExt.awaitGate peer "server-ready"
  let activeHandle ← mustTransport "H3S4 open active request"
    (Client.openRequest client (requestFor "GET" "/close-active"))
  PeerExt.awaitRequests peer 1
  let now ← liftIO (LeanIn.Runtime.HarnessClock.now hc)
  let _ ← mustTransport "H3S4 first close" (Client.close client)
  let _ ← mustTransport "H3S4 idempotent close" (Client.close client)
  PeerExt.awaitConnectionClosed peer
  driveClock hc clock (now + 4_000_000_000)
  let _ ← mustTransport "H3S4 drain" (Client.drain client)
  let _ ← mustTransport "H3S4 idempotent drain" (Client.drain client)
  let observation ← liftIO (Client.observation client)
  liftIO (ensure "H3S4 graceful close marks the client observation closed"
    observation.closed)
  let _ ← nextError "H3S4 active handle after graceful close" (fun error =>
    match error with
    | .closed => true
    | _ => false) activeHandle
  let _ ← expectTransportError "H3S4 openRequest after close"
    (fun error =>
      match error with
      | .closed => true
      | _ => false)
    (Client.openRequest client (requestFor "GET" "/after-close"))
  PeerExt.awaitConnectionClosed peer
  let peerObservation ← liftIO (PeerExt.observation peer)
  liftIO (do
    ensure "H3S4 peer observed connection closed" peerObservation.connectionClosed
    ensureEq "H3S4 peer observed H3_NO_ERROR close code"
      (some 0x100) peerObservation.closeCode
    ensureEq "H3S4 peer observed the close from the client"
      (some "peer") peerObservation.closeSource)
  PeerExt.peerShutdownExt peer

private def h3s4IdleTimeout (files : CredentialFiles) (hc : LeanIn.Runtime.HarnessClock)
    (clock : LeanIn.Runtime.Clock) : IOAsync Unit := do
  let holdScript : PeerExtScript := { responseGate := some "idle-never" }
  let peer ← peerStartExt clock files
    { idleTimeoutMs := 1000
      defaultResponse := holdScript }
  let client ← mustTransport "H3S4 idle connect"
    (Client.start (clientConfigFor files clock peer.addr))
  PeerExt.awaitGate peer "server-ready"
  let idleHandle ← mustTransport "H3S4 open idle request"
    (Client.openRequest client (requestFor "GET" "/idle"))
  PeerExt.awaitRequests peer 1
  let now ← liftIO (LeanIn.Runtime.HarnessClock.now hc)
  driveClock hc clock (now + 2_000_000_000) (do
    let obs ← Client.observation client
    pure obs.closed) 64
  let _ ← nextError "H3S4 idle timeout" (fun error =>
    match error with
    | .idleTimeout => true
    | _ => false) idleHandle
  let observation ← liftIO (Client.observation client)
  liftIO (ensure "H3S4 idle timeout marks the client closed" observation.closed)
  PeerExt.peerShutdownExt peer
  shutdownQuiet client

private def h3s4ConnectionClose (files : CredentialFiles) (hc : LeanIn.Runtime.HarnessClock)
    (clock : LeanIn.Runtime.Clock) : IOAsync Unit := do
  let holdScript : PeerExtScript := { responseGate := some "conn-never" }
  let peer ← peerStartExt clock files { defaultResponse := holdScript }
  let client ← mustTransport "H3S4 conn-close connect"
    (Client.start (clientConfigFor files clock peer.addr))
  PeerExt.awaitGate peer "server-ready"
  let activeHandle ← mustTransport "H3S4 open conn-close request"
    (Client.openRequest client (requestFor "GET" "/conn-close"))
  PeerExt.awaitRequests peer 1
  let now ← liftIO (LeanIn.Runtime.HarnessClock.now hc)
  PeerExt.closeConnectionApplication peer 0x42 "peer-close"
  let _ ← nextError "H3S4 mid-stream connection close" (fun error =>
    match error with
    | .connectionClosed code _ => code == 0x42
    | _ => false) activeHandle
  let observation ← liftIO (Client.observation client)
  liftIO (ensure "H3S4 mid-stream connection close marks the client closed"
    observation.closed)
  driveClock hc clock (now + 4_000_000_000)
  PeerExt.awaitConnectionClosed peer
  let peerObservation ← liftIO (PeerExt.observation peer)
  liftIO (ensure "H3S4 peer recorded its connection close"
    peerObservation.connectionClosed)
  PeerExt.peerShutdownExt peer
  shutdownQuiet client

/-! ## Check groups -/

/-- H3S1: concurrent handles, interleaved responses, dynamic QPACK blocked response. -/
def h3s1Group : CheckGroup :=
  { name := "H3S1"
    ioCases := [ checkIO "H3S1 concurrent streams and dynamic QPACK blocked response"
      (runScenario "H3S1" h3s1Program) ] }

private def h3s2Program : IOAsync Unit := do
  let files ← liftIO readCredentials
  let hc ← liftIO LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clock hc
  h3s2Deadline files hc clock
  h3s2Cancel files hc clock
  h3s2PeerTerminals files hc clock

private def h3s3Program : IOAsync Unit := do
  let files ← liftIO readCredentials
  let hc ← liftIO LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clock hc
  h3s3Upload files hc clock
  h3s3PausedResponse files hc clock

private def h3s4Program : IOAsync Unit := do
  let files ← liftIO readCredentials
  let hc ← liftIO LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clock hc
  h3s4GoAway files hc clock
  h3s4IdleTimeout files hc clock
  h3s4ConnectionClose files hc clock
  h3s4CloseDrain files hc clock

/-- H3S2: per-request cancel/deadline, reset/STOP_SENDING, sibling completion, peer terminals. -/
def h3s2Group : CheckGroup :=
  { name := "H3S2"
    ioCases :=
      [ checkIO "H3S2 cancel/deadline, reset 0x10c, typed terminal errors, siblings complete"
          (runScenario "H3S2" h3s2Program) ] }

/-- H3S3: paused-consumer flow control/backpressure and constrained-credit incremental upload. -/
def h3s3Group : CheckGroup :=
  { name := "H3S3"
    ioCases :=
      [ checkIO "H3S3 paused response and constrained-credit incremental upload"
          (runScenario "H3S3" h3s3Program) ] }

/-- H3S4: GOAWAY scoping, close/drain, idle timeout, and mid-stream connection close. -/
def h3s4Group : CheckGroup :=
  { name := "H3S4"
    ioCases :=
      [ checkIO "H3S4 GOAWAY, close/drain, idle timeout, connection close"
          (runScenario "H3S4" h3s4Program) ] }

/-- All slice-5 extended groups in `--list-groups` order. -/
def groups : List CheckGroup := [h3s1Group, h3s2Group, h3s3Group, h3s4Group]

end Extended
end Contracts
end TransportQuicCheck
