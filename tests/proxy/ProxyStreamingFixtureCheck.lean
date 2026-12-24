/-
  Proxy streaming fixture behavior check.

  Actor: a loopback raw HTTP/1.1 (`H1Client`) or h2c (`H2Client`) downstream client
  from `tests/proxy/ProxyPeers.lean` driven against `ProxyFixture.startProxyServer` for
  a selected protocol cell, with a scripted `H1OriginPeer` or `H2OriginPeer` upstream
  SSE peer built from `TokenWorkload.loadDefault` / `OriginScript.forWorkload` and
  in-process `Latch` gates released by this check.

  Boundary: the public fixture entry points (`allCells`, `startProxyServer`,
  `ProxyServer.stop`, `ProxyServer.failureTexts`, `OriginScript.forWorkload`,
  `startH1OriginRoutes` / `startH2OriginRoutes`, `Latch.release`, origin peer
  snapshots, downstream client events/frames) over loopback `127.0.0.1` ephemeral
  ports. No wall clock, `IO.sleep`, or elapsed-time assertion is used.

  Rows:
  - PX1 `delayed-token-head-no-lookahead-four-cells`: across all four cells the
    downstream head is committed while every token gate is held, and each gate
    release delivers exactly one token piece in order with no lookahead.
  - PX2 `headers-status-trailers-exact`: status, regular headers (with hop-by-hop
    filtering and a regular-only control), trailers and forwarded request fields are
    exact in order and content.
  - PX3 `more-than-four-concurrent-long-lived-streams`: eight gated long-lived
    streams per cell open and expose heads before any token release, then complete in
    a fixed non-sequential release order with exact per-stream bytes.
  - PX4 `bounded-backpressure-credit-and-ordering`: zero-window downstream credit for
    HTTP/2 cells delivers one token per exact `WINDOW_UPDATE`; every cell observes
    held-gate and held-credit ordering with no lookahead and exact total bodies.
  - PX5 `downstream-cancel-upstream-cancel-four-cells`: downstream close/reset after the
    committed head and token 0 cancels the upstream handle and drops the connection on every
    cell, with upstream early close aborting the downstream stream and a valid control.
  - PX6 `upstream-reset-timeout-goaway-mapping`: scripted upstream reset, close, harness-clock
    timeout and GOAWAY map to a finite 502 before the head or premature termination without
    synthetic trailers or a clean end after the head on every applicable cell, with exact typed
    failure records, no reuse after failure, and a fresh-server valid control.
  - PX7 `request-streaming-h1-limits-h2-bodyful-gap`: H1 fixed and chunked request bodies are
    forwarded write-first with exact origin body bytes and H1 `RequestLimits` refusal beside a
    valid control; H2 bodyful requests under the default mailbox dispatch return the
    deterministic finite 502 gap refusal before any upstream request beside a bodyless control.
    PX7 is the default-dispatch gap/bodyless control.
  - PX8 `connection-reuse-drain-four-cells`: downstream keep-alive and upstream pooled reuse
    share their connections, H1 abandon closes and drops while H2 cancel is stream-scoped, and
    GOAWAY/close drain drops the connection for the next request.
  - PX9 `h2-request-body-live-streaming-duplex-head-pass-through`: H2-to-H1 bodyful requests
    carrying the fixture opt-in header `x-proxy-forward-body: h2` on an `h2OwnerLaneHandler`
    route forward the live body incrementally (the H1 origin observes a piece before downstream
    `END_STREAM`), with exact ordered request bytes and exact response/trailers beside a
    bodyless control; H2-to-H2 `.streaming` rows pass the upstream head/status/headers and a
    token downstream while the request body is still open, with exact both-direction
    bytes/trailers/end and a bodyless control; the default `h2OwnerLaneHandler := false` route
    keeps the finite 502/no-upstream gap for a headed bodyful request; and a downstream
    `RST_STREAM` mid-body cancels only that live upstream stream while a sibling and bodyless
    control complete.

  Run from `tests/proxy`: `lake build proxy-streaming-fixture-check && lake exe
  proxy-streaming-fixture-check`. Every assertion prints a `PASS`/`FAIL` row and the
  executable exits nonzero when any assertion fails.
-/
import ProxyFixture
import ProxyPeers
import Http
import Http.Value
import Http.Wire
import Http.H2
import Http.H2.Codec
import LeanIn.Runtime.Basic
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error

open ProxyFixture
open ProxyPeers
open Http

namespace ProxyStreamingFixtureCheck

instance : Inhabited ProxyPeers.TokenSpec :=
  ⟨{ index := 0, event := "", data := "", sse := "" }⟩

instance : Inhabited ProxyPeers.OriginRequest :=
  ⟨{ connection := 0, method := "", target := "", path := "", headers := #[] }⟩

instance : Inhabited ProxyPeers.DownstreamEvent := ⟨.end⟩

/-! ## Reporting -/

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then pass label
  else fail label "the condition was false"

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then pass label
  else fail label s!"expected {reprStr expected}, got {reprStr actual}"

def checkBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then pass label
  else fail label
    s!"expected {expected.size} octets {reprStr (String.fromUTF8? expected)}, got {actual.size} octets {reprStr (String.fromUTF8? actual)}"

def pairsOfHeaders (headers : Array Header) : Array (String × String) :=
  headers.map fun header => (header.name, header.value)

def checkPairs (label : String) (expected actual : Array (String × String)) : IO Bool :=
  if expected == actual then pass label
  else fail label s!"expected {reprStr expected}, got {reprStr actual}"

/-! ## Downstream event helpers -/

def describeEvent : DownstreamEvent → String
  | .head head =>
      s!"head(status={head.statusCode}, version={head.version.major}, headers={reprStr (pairsOfHeaders head.headers)})"
  | .data bytes => s!"data({bytesToText bytes})"
  | .trailers fields => s!"trailers({reprStr (pairsOfHeaders fields)})"
  | .end => "end"

def describeEvent? : Option DownstreamEvent → String
  | some event => describeEvent event
  | none => "none"

def downstreamFramingHeader : String × String := ("Transfer-Encoding", "chunked")

def expectedDownstreamHeaders (downstream : DownstreamProtocol)
    (applicationHeaders : Array (String × String)) : Array (String × String) :=
  match downstream with
  | .h1 => applicationHeaders.push downstreamFramingHeader
  | .h2 => applicationHeaders

def checkDownstreamFraming (label : String) (downstream : DownstreamProtocol)
    (headers : Array Header) : IO Bool := do
  let transferEncoding := headers.filter fun header =>
    header.name.toLower == "transfer-encoding"
  let contentLength := headers.filter fun header => header.name.toLower == "content-length"
  match downstream with
  | .h1 => do
      let okCount ← checkEq s!"{label}: exactly one route-added Transfer-Encoding framing header"
        1 transferEncoding.size
      let okValue ← match transferEncoding[0]? with
        | some header => checkEq s!"{label}: Transfer-Encoding framing value" "chunked" header.value
        | none => fail s!"{label}: Transfer-Encoding framing value" "no Transfer-Encoding header"
      let okLast ← match headers[headers.size - 1]? with
        | some header =>
            checkTrue s!"{label}: Transfer-Encoding chunked is the appended last head header"
              (header.name.toLower == "transfer-encoding" && header.value == "chunked")
        | none => fail s!"{label}: Transfer-Encoding chunked is the appended last head header" "no head headers"
      let okNoLength ← checkEq s!"{label}: no Content-Length header" 0 contentLength.size
      let otherHopByHop := headers.filter fun header =>
        header.name.toLower != "transfer-encoding" && isHopByHop header.name
      let okNoOtherHop ← checkEq s!"{label}: no other hop-by-hop header" 0 otherHopByHop.size
      pure (okCount && okValue && okLast && okNoLength && okNoOtherHop)
  | .h2 => do
      let okNoTransfer ← checkEq s!"{label}: no Transfer-Encoding header" 0 transferEncoding.size
      let okNoLength ← checkEq s!"{label}: no Content-Length header" 0 contentLength.size
      let hopByHop := headers.filter fun header => isHopByHop header.name
      let okNoHop ← checkEq s!"{label}: no hop-by-hop header" 0 hopByHop.size
      pure (okNoTransfer && okNoLength && okNoHop)

def checkHeadEvent (label : String) (downstream : DownstreamProtocol)
    (event? : Option DownstreamEvent)
    (expectedStatus expectedMajor : Nat)
    (applicationHeaders : Array (String × String)) : IO Bool := do
  match event? with
  | some (.head head) => do
      let okKind ← pass s!"{label}: first event is head"
      let okStatus ← checkEq s!"{label}: head status" expectedStatus head.statusCode
      let okVersion ← checkEq s!"{label}: head version major" expectedMajor head.version.major
      let okHeaders ← checkPairs s!"{label}: head headers exact order/name/value"
        (expectedDownstreamHeaders downstream applicationHeaders)
        (pairsOfHeaders head.headers)
      let okFraming ← checkDownstreamFraming label downstream head.headers
      pure (okKind && okStatus && okVersion && okHeaders && okFraming)
  | other => do
      let _ ← fail s!"{label}: first event is head" s!"got {describeEvent? other}"
      let _ ← fail s!"{label}: head status" "not reached: no head event"
      let _ ← fail s!"{label}: head version major" "not reached: no head event"
      let _ ← fail s!"{label}: head headers exact order/name/value" "not reached: no head event"
      let _ ← fail s!"{label}: downstream framing headers" "not reached: no head event"
      pure false

def checkDataEvent (label : String) (event? : Option DownstreamEvent)
    (expected : ByteArray) : IO Bool := do
  match event? with
  | some (.data bytes) => checkBytes label expected bytes
  | other => fail label s!"expected data {bytesToText expected}, got {describeEvent? other}"

def checkTrailersEvent (label : String) (event? : Option DownstreamEvent)
    (expected : Array (String × String)) : IO Bool := do
  match event? with
  | some (.trailers fields) => checkPairs label expected (pairsOfHeaders fields)
  | other => fail label s!"expected trailers {reprStr expected}, got {describeEvent? other}"

def checkEndEvent (label : String) (event? : Option DownstreamEvent) : IO Bool := do
  match event? with
  | some .end => pass label
  | other => fail label s!"expected end, got {describeEvent? other}"

def checkNoneEvent (label : String) (event? : Option DownstreamEvent) : IO Bool := do
  match event? with
  | none => pass label
  | some event => fail label s!"expected no event, got {describeEvent event}"

/-! ## Origin peer wrapper -/

inductive OriginPeer where
  | h1 (peer : H1OriginPeer)
  | h2 (peer : H2OriginPeer)

def originPeerPort (peer : OriginPeer) : Nat :=
  match peer with
  | .h1 p => p.port
  | .h2 p => p.port

def originPeerSent (peer : OriginPeer) : IO (Array OriginTokenSent) :=
  match peer with
  | .h1 p => p.tokensSentSnapshot
  | .h2 p => p.tokensSentSnapshot

def originPeerRequests (peer : OriginPeer) : IO (Array OriginRequest) :=
  match peer with
  | .h1 p => p.requestsSnapshot
  | .h2 p => p.requestsSnapshot

def originPeerFrames (peer : OriginPeer) : IO (Array OriginFrame) :=
  match peer with
  | .h1 p => p.framesSnapshot
  | .h2 p => p.framesSnapshot

def originPeerAccepts (peer : OriginPeer) : IO Nat :=
  match peer with
  | .h1 p => p.acceptsCount
  | .h2 p => p.acceptsCount

def originPeerFailures (peer : OriginPeer) : IO (Array String) :=
  match peer with
  | .h1 p => p.failuresSnapshot
  | .h2 p => p.failuresSnapshot

def stopOriginPeerSafe (peer : OriginPeer) : IO (Option String) := do
  try
    match peer with
    | .h1 p => p.stop
    | .h2 p => p.stop
    pure none
  catch error => pure (some (toString error))

def startOriginPeer (upstream : UpstreamProtocol) (script : OriginScript)
    (routes : Array OriginRoute := #[]) : IO OriginPeer := do
  match upstream with
  | .h1 => pure (.h1 (← startH1OriginRoutes script routes))
  | .h2 => pure (.h2 (← startH2OriginRoutes script routes))

def stopServerSafe (server : ProxyServer) : IO (Option String) := do
  try
    server.stop
    pure none
  catch error => pure (some (toString error))

def allowedH2DisconnectFailure : String :=
  "HttpServerLeanin.H2Failure.connection \"Http.H2.Server.ServerError.transport (Http.H2.TransportError.closed)\""

def finishScenario (tag : String) (downstream : DownstreamProtocol)
    (maxClosedH2Connections : Nat) (server : ProxyServer) (peer : OriginPeer)
    (preTeardownFailures : Array String) (bodyOk : Bool) : IO Bool := do
  let stopError? ← stopServerSafe server
  let peerStopError? ← stopOriginPeerSafe peer
  let serverFailures ← server.failureTexts
  let originFailures ← originPeerFailures peer
  let okPreEmpty ← checkEq s!"{tag}: pre-teardown proxy server failure texts empty"
    (#[] : Array String) preTeardownFailures
  let okStop ← match stopError? with
    | none => pass s!"{tag}: proxy server stop clean"
    | some detail => fail s!"{tag}: proxy server stop clean" detail
  let okPeerStop ← match peerStopError? with
    | none => pass s!"{tag}: origin peer stop clean"
    | some detail => fail s!"{tag}: origin peer stop clean" detail
  let okServerFail ← match downstream with
    | .h1 => do
        checkEq s!"{tag}: post-teardown proxy server failure texts empty" (#[] : Array String) serverFailures
    | .h2 => do
        let okAllowed ← checkTrue
          s!"{tag}: post-teardown failure texts are only exact disconnect records (count {serverFailures.size}/{maxClosedH2Connections})"
          (serverFailures.toList.all fun text => text == allowedH2DisconnectFailure)
        let okBounded ← checkTrue
          s!"{tag}: post-teardown failure count bounded by closed H2 connections"
          (serverFailures.size <= maxClosedH2Connections)
        pure (okAllowed && okBounded)
  let okOriginFail ← checkEq s!"{tag}: origin peer failure snapshot empty"
    (#[] : Array String) originFailures
  pure (bodyOk && okPreEmpty && okStop && okPeerStop && okServerFail && okOriginFail)

/-! ## Sent-token observations -/

def sentIndicesFor (sent : Array OriginTokenSent) (path : String) : List Nat :=
  (sent.filter fun record => record.path == path).toList.map fun record => record.index

def sentRecords (sent : Array OriginTokenSent) : Array (String × Nat) :=
  sent.map fun record => (record.path, record.index)

partial def awaitOriginSentIndices (peer : OriginPeer) (path : String)
    (expected : List Nat) : LeanIn.Task.EAsync IO.Error Unit := do
  let sent ← ProxyPeers.ioAsync (originPeerSent peer)
  if sentIndicesFor sent path == expected then pure ()
  else awaitOriginSentIndices peer path expected

/-! ## Downstream client wrapper -/

inductive ClientKind where
  | h1 (client : H1Client)
  | h2 (client : H2Client) (streamId : UInt32)

def ClientKind.nextEvent (client : ClientKind) :
    LeanIn.Task.EAsync IO.Error (Option DownstreamEvent) :=
  match client with
  | .h1 c => H1Client.nextEvent? c
  | .h2 c streamId => H2Client.nextEventFor c streamId

def ClientKind.close (client : ClientKind) : LeanIn.Task.EAsync IO.Error Unit :=
  match client with
  | .h1 c => H1Client.close c
  | .h2 c _ => H2Client.close c

def openDownstream (downstream : DownstreamProtocol) (port : Nat) (path : String)
    (headers : Array (String × String) := #[])
    (initialWindowSize : Option Nat := none) : LeanIn.Task.EAsync IO.Error ClientKind := do
  match downstream with
  | .h1 => do
      let client ← H1Client.connect port
      H1Client.sendGet client path headers
      pure (.h1 client)
  | .h2 => do
      let client ← H2Client.connect port (initialWindowSize := initialWindowSize)
      H2Client.sendRequest client 1 path headers
      pure (.h2 client 1)

partial def drainEvents (client : ClientKind) :
    LeanIn.Task.EAsync IO.Error (Array DownstreamEvent) := do
  match ← client.nextEvent with
  | none => pure #[]
  | some event => do
      let rest ← drainEvents client
      pure (#[event] ++ rest)

def concatData (events : Array DownstreamEvent) : ByteArray :=
  events.foldl (fun acc event =>
    match event with
    | .data bytes => acc ++ bytes
    | _ => acc) ByteArray.empty

def concatEventsData (events : Array (Option DownstreamEvent)) : ByteArray :=
  events.foldl (fun acc event? =>
    match event? with
    | some (.data bytes) => acc ++ bytes
    | _ => acc) ByteArray.empty

def releaseGate (gates : Array Latch) (index : Nat) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match gates[index]? with
  | some gate => ProxyPeers.ioAsync (Latch.release gate)
  | none => throw (IO.userError s!"the gate index {index} is out of range")

def runClient {α : Type} (action : LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let result : Except IO.Error α ← try
        pure (← LeanIn.Runtime.runOn loop executor action)
      catch error => pure (.error error)
    try executor.stop catch _ => pure ()
    pure result

def cellLabel (cell : Cell) : String :=
  let downstream := match cell.downstream with | .h1 => "h1" | .h2 => "h2"
  let upstream := match cell.upstream with | .h1 => "h1" | .h2 => "h2"
  s!"{downstream}->{upstream}"

def expectedMajor (downstream : DownstreamProtocol) : Nat :=
  match downstream with
  | .h1 => 1
  | .h2 => 2

def expectedBody (tokens : Array TokenSpec) : ByteArray :=
  tokens.foldl (fun acc token => acc ++ token.sse.toUTF8) ByteArray.empty

def checkEventTail (label : String) (events : Array DownstreamEvent)
    (expectedTrailers : Array (String × String)) : IO Bool := do
  let okSize ← checkTrue s!"{label}: stream emitted trailers and end" (events.size >= 2)
  if events.size < 2 then
    pure okSize
  else do
    let beforeLast := events[events.size - 2]!
    let last := events[events.size - 1]!
    let okTrailers ← match beforeLast with
      | .trailers fields =>
          checkPairs s!"{label}: trailers exact order/name/value"
            expectedTrailers (pairsOfHeaders fields)
      | other =>
          fail s!"{label}: trailers exact order/name/value"
            s!"expected trailers {reprStr expectedTrailers}, got {describeEvent other}"
    let okEnd ← match last with
      | .end => pass s!"{label}: end follows trailers"
      | other => fail s!"{label}: end follows trailers" s!"got {describeEvent other}"
    let prefixData := events.extract 0 (events.size - 2)
    let okMiddle ← checkTrue s!"{label}: only data events precede trailers"
      (prefixData.toList.all fun event =>
        match event with
        | .data _ => true
        | _ => false)
    pure (okSize && okTrailers && okEnd && okMiddle)

/-! ## PX1: delayed-token head and no-lookahead across four cells -/

structure Px1Steps where
  headEvent : Option DownstreamEvent
  sentAtHead : Array OriginTokenSent
  steps : Array (Option DownstreamEvent × Array OriginTokenSent)
  trailersEvent : Option DownstreamEvent
  endEvent : Option DownstreamEvent
  noneEvent : Option DownstreamEvent
  preFailures : Array String

def px1Cell (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX1 [{cellLabel cell}]"
  let g0 ← Latch.new
  let g1 ← Latch.new
  let g2 ← Latch.new
  let g3 ← Latch.new
  let gates : Array Latch := #[g0, g1, g2, g3]
  let gateOpts : Array (Option Latch) := gates.map fun gate => some gate
  let script := OriginScript.forWorkload workload gateOpts
  let peer ← startOriginPeer cell.upstream script
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 1 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error Px1Steps := do
        let client ← openDownstream cell.downstream server.port "/tokens"
        let headEvent ← client.nextEvent
        let sentAtHead ← ProxyPeers.ioAsync (originPeerSent peer)
        let mut steps : Array (Option DownstreamEvent × Array OriginTokenSent) := #[]
        for k in [:workload.tokens.size] do
          releaseGate gates k
          let event ← client.nextEvent
          awaitOriginSentIndices peer "/tokens" (List.range (k + 1))
          let sent ← ProxyPeers.ioAsync (originPeerSent peer)
          steps := steps.push (event, sent)
        let trailersEvent ← client.nextEvent
        let endEvent ← client.nextEvent
        let noneEvent ← client.nextEvent
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← client.close catch _ => pure ())
        pure { headEvent := headEvent, sentAtHead := sentAtHead, steps := steps,
               trailersEvent := trailersEvent, endEvent := endEvent,
               noneEvent := noneEvent, preFailures := preFailures }
      let result ← runClient action
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let mut ok := ← checkHeadEvent tag cell.downstream observation.headEvent 200
              (expectedMajor cell.downstream) workload.headers
            let okAtHead ← checkEq s!"{tag}: no token sent while all gates held"
              (#[] : Array (String × Nat)) (sentRecords observation.sentAtHead)
            ok := okAtHead && ok
            let tokens := workload.tokens
            let mut body := ByteArray.empty
            for k in [:tokens.size] do
              let (event?, sent) := observation.steps[k]!
              let okData ← checkDataEvent s!"{tag}: token {k} data exact"
                event? tokens[k]!.sse.toUTF8
              let okSent ← checkEq s!"{tag}: origin sent tokens 0..{k} in order"
                (List.range (k + 1)) (sentIndicesFor sent "/tokens")
              ok := okData && ok
              ok := okSent && ok
              match event? with
              | some (.data bytes) => body := body ++ bytes
              | _ => pure ()
            let okBody ← checkBytes s!"{tag}: concatenated body bytes exact"
              (expectedBody tokens) body
            let okTrailers ← checkTrailersEvent
              s!"{tag}: trailers exact order/name/value" observation.trailersEvent
              workload.trailers
            let okEnd ← checkEndEvent s!"{tag}: stream ends after trailers"
              observation.endEvent
            let okNone ← checkNoneEvent s!"{tag}: no event after end"
              observation.noneEvent
            pure (ok && okBody && okTrailers && okEnd && okNone, observation.preFailures)
      finishScenario tag cell.downstream 1 server peer teardown.2 teardown.1

def runPx1 (workload : TokenWorkload) : IO Bool := do
  let mut ok := true
  for cell in allCells do
    let cellOk ← px1Cell workload cell
    ok := cellOk && ok
  pure ok

/-! ## PX2: headers, status, trailers and request filtering -/

structure Px2Obs where
  head1 : Option DownstreamEvent
  rest1 : Array DownstreamEvent
  head2 : Option DownstreamEvent
  rest2 : Array DownstreamEvent
  preFailures : Array String

def h2ClientRequestFields (frames : Array OriginFrame) (path : String) :
    Except String (Array (String × String) × Array (String × String)) := do
  let framesForPath := frames.filter fun frame =>
    frame.direction == "client" && frame.kind == "HEADERS" && frame.path? == some path
  match framesForPath[0]? with
  | none => throw s!"no client HEADERS frame was recorded for {path}"
  | some frame =>
      let fields ← decodeHpackFields frame.payload
      let pseudos := fields.filter fun field => field.1.startsWith ":"
      let regular := fields.filter fun field => !field.1.startsWith ":"
      pure (pseudos, regular)

def checkH2RegularRequestFields (tag : String) (label : String)
    (headers : Array (String × String)) (expectedRegular : Array (String × String)) :
    IO Bool := do
  let okRegular ← checkPairs s!"{tag} {label}: forwarded regular headers exact"
    expectedRegular headers
  let okNoHop ← checkTrue s!"{tag} {label}: no host or hop-by-hop request header forwarded"
    (headers.toList.all fun (name, _) => !isRequestHopByHop name)
  pure (okRegular && okNoHop)

def checkH1ForwardedRequest (tag : String) (label : String)
    (headers : Array (String × String)) (expectedApplication : Array (String × String))
    (upstreamPort : Nat) : IO Bool := do
  let hostHeaders := headers.filter fun (name, _) => name.toLower == "host"
  let applicationHeaders := headers.filter fun (name, _) => name.toLower != "host"
  let okApplication ← checkPairs s!"{tag} {label}: forwarded application headers exact order"
    expectedApplication applicationHeaders
  let okHostCount ← checkEq s!"{tag} {label}: exactly one generated Host header"
    1 hostHeaders.size
  let okHostValue ← match hostHeaders[0]? with
    | some (_, value) =>
        checkEq s!"{tag} {label}: generated Host bound to announced upstream port"
          s!"127.0.0.1:{upstreamPort}" value
    | none => fail s!"{tag} {label}: generated Host bound to announced upstream port" "no Host header"
  let okNoExtra ← checkEq s!"{tag} {label}: no extra forwarded request header"
    (expectedApplication.size + 1) headers.size
  let okNoHop ← checkTrue s!"{tag} {label}: no hop-by-hop request field forwarded"
    (headers.toList.all fun (name, _) => name.toLower == "host" || !isRequestHopByHop name)
  pure (okApplication && okHostCount && okHostValue && okNoExtra && okNoHop)

def px2Cell (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX2 [{cellLabel cell}]"
  let trailers : Array (String × String) := #[
    ("x-trailer-one", "first"),
    ("x-trailer-two", "second"),
    ("x-trailer-three", "third")]
  let scriptHeaders : Array (String × String) := #[
    ("connection", "keep-alive"),
    ("content-type", "text/event-stream"),
    ("cache-control", "no-store"),
    ("keep-alive", "timeout=5"),
    ("x-proxy-fixture", "headers"),
    ("x-regular-tail", "present")]
  let expectedHeaders : Array (String × String) := #[
    ("content-type", "text/event-stream"),
    ("cache-control", "no-store"),
    ("x-proxy-fixture", "headers"),
    ("x-regular-tail", "present")]
  let controlHeaders : Array (String × String) := #[
    ("content-type", "text/event-stream"),
    ("cache-control", "no-store"),
    ("x-control", "regular-only")]
  let originTokens : Array OriginToken := workload.tokens.map fun token =>
    { bytes := token.sse.toUTF8, gate := none }
  let script : OriginScript := {
    status := 201, reason := "Created", headers := scriptHeaders,
    trailers := trailers, tokens := originTokens }
  let controlScript : OriginScript := {
    status := 200, reason := "OK", headers := controlHeaders,
    trailers := trailers, tokens := originTokens }
  let routes : Array OriginRoute := #[
    { path := "/tokens", script := script },
    { path := "/control", script := controlScript }]
  let peer ← startOriginPeer cell.upstream script routes
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := trailers
        connections := some 2 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let requestHeaders : Array (String × String) :=
        match cell.downstream with
        | .h1 => #[("connection", "keep-alive"), ("x-request-control", "present")]
        | .h2 => #[("x-request-control", "present")]
      let action : LeanIn.Task.EAsync IO.Error Px2Obs := do
        let client1 ← openDownstream cell.downstream server.port "/tokens" requestHeaders
        let head1 ← client1.nextEvent
        let rest1 ← drainEvents client1
        let client2 ← openDownstream cell.downstream server.port "/control" requestHeaders
        let head2 ← client2.nextEvent
        let rest2 ← drainEvents client2
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← client1.close catch _ => pure ())
        (try let _ ← client2.close catch _ => pure ())
        pure { head1 := head1, rest1 := rest1, head2 := head2, rest2 := rest2,
               preFailures := preFailures }
      let result ← runClient action
      let originRequests ← originPeerRequests peer
      let originFrames ← originPeerFrames peer
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let mut ok := ← checkHeadEvent s!"{tag} /tokens" cell.downstream
              observation.head1 201 (expectedMajor cell.downstream) expectedHeaders
            let okBody1 ← checkBytes s!"{tag} /tokens: body bytes exact"
              (expectedBody workload.tokens) (concatData observation.rest1)
            let okTail1 ← checkEventTail s!"{tag} /tokens" observation.rest1 trailers
            ok := okBody1 && ok
            ok := okTail1 && ok
            let okHead2 ← checkHeadEvent s!"{tag} /control" cell.downstream
              observation.head2 200 (expectedMajor cell.downstream) controlHeaders
            ok := okHead2 && ok
            let okTail2 ← checkEventTail s!"{tag} /control" observation.rest2 trailers
            ok := okTail2 && ok
            let requestPairs := originRequests.map fun request =>
              (request.method, request.path)
            let okRequests ← checkEq s!"{tag}: upstream requests methods and paths exact"
              (#[("GET", "/tokens"), ("GET", "/control")] : Array (String × String)) requestPairs
            ok := okRequests && ok
            let okRequestCount ← checkEq s!"{tag}: upstream request count"
              2 originRequests.size
            ok := okRequestCount && ok
            let expectedRegular : Array (String × String) := #[("x-request-control", "present")]
            let okReq1 ← match cell.upstream with
              | .h1 => do
                  let headers := if originRequests.size > 0 then originRequests[0]!.headers else #[]
                  checkH1ForwardedRequest tag "/tokens request" headers expectedRegular
                    (originPeerPort peer)
              | .h2 =>
                  match h2ClientRequestFields originFrames "/tokens" with
                  | .error detail => fail s!"{tag} /tokens request: h2 request headers decode" detail
                  | .ok (pseudos, regular) => do
                      let methodOk := pseudos.contains (":method", "GET")
                      let pathOk := pseudos.contains (":path", "/tokens")
                      let okPseudo ← checkTrue s!"{tag} /tokens request: h2 pseudo method and path"
                        (methodOk && pathOk)
                      let okRegular ← checkH2RegularRequestFields tag "/tokens request" regular
                        expectedRegular
                      pure (okPseudo && okRegular)
            let okReq2 ← match cell.upstream with
              | .h1 => do
                  let headers := if originRequests.size > 1 then originRequests[1]!.headers else #[]
                  checkH1ForwardedRequest tag "/control request" headers expectedRegular
                    (originPeerPort peer)
              | .h2 =>
                  match h2ClientRequestFields originFrames "/control" with
                  | .error detail => fail s!"{tag} /control request: h2 request headers decode" detail
                  | .ok (pseudos, regular) => do
                      let methodOk := pseudos.contains (":method", "GET")
                      let pathOk := pseudos.contains (":path", "/control")
                      let okPseudo ← checkTrue s!"{tag} /control request: h2 pseudo method and path"
                        (methodOk && pathOk)
                      let okRegular ← checkH2RegularRequestFields tag "/control request" regular
                        expectedRegular
                      pure (okPseudo && okRegular)
            ok := okReq1 && ok
            ok := okReq2 && ok
            pure (ok, observation.preFailures)
      finishScenario tag cell.downstream 2 server peer teardown.2 teardown.1

def runPx2 (workload : TokenWorkload) : IO Bool := do
  let mut ok := true
  for cell in allCells do
    let cellOk ← px2Cell workload cell
    ok := cellOk && ok
  pure ok

/-! ## PX3: more than four concurrent long-lived gated streams -/

structure Px3Obs where
  heads : Array (Option DownstreamEvent)
  initialSent : Array OriginTokenSent
  initialRequests : Array OriginRequest
  initialAccepts : Nat
  permSteps : Array (Array (Option DownstreamEvent × Array OriginTokenSent))
  permTails : Array (Option DownstreamEvent × Option DownstreamEvent × Option DownstreamEvent × Array OriginTokenSent)
  preFailures : Array String

def px3Permutation : Array Nat := #[3, 0, 6, 1, 5, 2, 7, 4]

def closeDownstreamClients (downstream : DownstreamProtocol)
    (clients : Array ClientKind) : LeanIn.Task.EAsync IO.Error Unit := do
  match downstream with
  | .h1 =>
      for client in clients do
        match client with
        | .h1 h1 => (try let _ ← H1Client.close h1 catch _ => pure ())
        | _ => pure ()
  | .h2 =>
      match clients[0]? with
      | some (ClientKind.h2 h2 _) => (try let _ ← H2Client.close h2 catch _ => pure ())
      | _ => pure ()

def px3Cell (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX3 [{cellLabel cell}]"
  let streamCount := 8
  let mut gatesList : Array (Array Latch) := #[]
  for _ in [:streamCount] do
    let g0 ← Latch.new
    let g1 ← Latch.new
    let g2 ← Latch.new
    let g3 ← Latch.new
    gatesList := gatesList.push #[g0, g1, g2, g3]
  let mut routes : Array OriginRoute := #[]
  for i in [:streamCount] do
    let streamGates := gatesList[i]!
    let gateOpts : Array (Option Latch) := streamGates.map fun gate => some gate
    routes := routes.push {
      path := s!"/stream/{i}"
      script := OriginScript.forWorkload workload gateOpts }
  let defaultScript := OriginScript.forWorkload workload #[]
  let peer ← startOriginPeer cell.upstream defaultScript routes
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := match cell.downstream with
          | .h1 => some 8
          | .h2 => some 1 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error Px3Obs := do
        let mut clients : Array ClientKind := #[]
        match cell.downstream with
        | .h1 =>
            for i in [:streamCount] do
              let client ← H1Client.connect server.port
              H1Client.sendGet client s!"/stream/{i}"
              clients := clients.push (.h1 client)
        | .h2 =>
            let h2 ← H2Client.connect server.port
            for i in [:streamCount] do
              let streamId : UInt32 := UInt32.ofNat (1 + 2 * i)
              H2Client.sendRequest h2 streamId s!"/stream/{i}"
              clients := clients.push (.h2 h2 streamId)
        let mut heads : Array (Option DownstreamEvent) := #[]
        for i in [:streamCount] do
          match clients[i]? with
          | none => throw (IO.userError s!"the downstream client {i} was not opened")
          | some client =>
              let event ← client.nextEvent
              heads := heads.push event
        let initialSent ← ProxyPeers.ioAsync (originPeerSent peer)
        let initialRequests ← ProxyPeers.ioAsync (originPeerRequests peer)
        let initialAccepts ← ProxyPeers.ioAsync (originPeerAccepts peer)
        let mut permSteps : Array (Array (Option DownstreamEvent × Array OriginTokenSent)) := #[]
        let mut permTails : Array (Option DownstreamEvent × Option DownstreamEvent × Option DownstreamEvent × Array OriginTokenSent) := #[]
        for i in px3Permutation do
          let streamGates := match gatesList[i]? with
            | some gates => gates
            | none => #[]
          let client ← match clients[i]? with
            | some client => pure client
            | none => throw (IO.userError s!"the downstream client {i} was not opened")
          let mut tokenEvents : Array (Option DownstreamEvent × Array OriginTokenSent) := #[]
          for k in [:workload.tokens.size] do
            releaseGate streamGates k
            let event ← client.nextEvent
            awaitOriginSentIndices peer s!"/stream/{i}" (List.range (k + 1))
            let sent ← ProxyPeers.ioAsync (originPeerSent peer)
            tokenEvents := tokenEvents.push (event, sent)
          let trailersEvent ← client.nextEvent
          let endEvent ← client.nextEvent
          let noneEvent ← client.nextEvent
          let finalSent ← ProxyPeers.ioAsync (originPeerSent peer)
          permSteps := permSteps.push tokenEvents
          permTails := permTails.push (trailersEvent, endEvent, noneEvent, finalSent)
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        closeDownstreamClients cell.downstream clients
        pure { heads := heads, initialSent := initialSent,
               initialRequests := initialRequests, initialAccepts := initialAccepts,
               permSteps := permSteps, permTails := permTails,
               preFailures := preFailures }
      let result ← runClient action
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let mut ok := true
            for i in [:streamCount] do
              let headOk ← checkHeadEvent s!"{tag} stream {i}" cell.downstream
                observation.heads[i]! 200 (expectedMajor cell.downstream) workload.headers
              ok := headOk && ok
            let okInitialSent ← checkEq s!"{tag}: no token sent before any gate release"
              (#[] : Array (String × Nat)) (sentRecords observation.initialSent)
            ok := okInitialSent && ok
            let expectedPaths := (List.range streamCount).map fun i => s!"/stream/{i}"
            let actualPaths := observation.initialRequests.toList.map fun request => request.path
            let okPaths ← checkTrue s!"{tag}: origin recorded all eight upstream request paths"
              (observation.initialRequests.size == streamCount
                && actualPaths.all (fun path => expectedPaths.contains path))
            let okMethods ← checkTrue s!"{tag}: origin recorded GET for all eight requests"
              (observation.initialRequests.toList.all fun request => request.method == "GET")
            let okAccepts ← checkEq s!"{tag}: origin accepted eight upstream connections"
              streamCount observation.initialAccepts
            ok := okPaths && ok
            ok := okMethods && ok
            ok := okAccepts && ok
            let tokens := workload.tokens
            for pos in [:px3Permutation.size] do
              let streamIndex := px3Permutation[pos]!
              let path := s!"/stream/{streamIndex}"
              let steps := observation.permSteps[pos]!
              let (trailersEvent, endEvent, noneEvent, finalSent) := observation.permTails[pos]!
              let mut body := ByteArray.empty
              for k in [:tokens.size] do
                let (event?, sent) := steps[k]!
                let okData ← checkDataEvent s!"{tag} stream {streamIndex}: token {k} data exact"
                  event? tokens[k]!.sse.toUTF8
                let okSent ← checkEq s!"{tag} stream {streamIndex}: origin sent tokens 0..{k} in order"
                  (List.range (k + 1)) (sentIndicesFor sent path)
                let unprocessed := px3Permutation.toList.drop (pos + 1)
                let okHeld ← checkTrue s!"{tag} stream {streamIndex}: unreleased streams have sent no token after token {k}"
                  (unprocessed.all fun other =>
                    sentIndicesFor sent s!"/stream/{other}" == ([] : List Nat))
                ok := okData && ok
                ok := okSent && ok
                ok := okHeld && ok
                match event? with
                | some (.data bytes) => body := body ++ bytes
                | _ => pure ()
              let okBody ← checkBytes s!"{tag} stream {streamIndex}: body bytes exact"
                (expectedBody tokens) body
              let okTrailers ← checkTrailersEvent s!"{tag} stream {streamIndex}: trailers exact order/name/value"
                trailersEvent workload.trailers
              let okEnd ← checkEndEvent s!"{tag} stream {streamIndex}: stream ends after trailers"
                endEvent
              let okNone ← checkNoneEvent s!"{tag} stream {streamIndex}: no event after end"
                noneEvent
              let okFinalSent ← checkEq s!"{tag} stream {streamIndex}: origin sent all four tokens in order"
                ([0, 1, 2, 3] : List Nat) (sentIndicesFor finalSent path)
              let unprocessedFinal := px3Permutation.toList.drop (pos + 1)
              let okFinalHeld ← checkTrue s!"{tag} stream {streamIndex}: unreleased streams remain unsent on completion"
                (unprocessedFinal.all fun other =>
                  sentIndicesFor finalSent s!"/stream/{other}" == ([] : List Nat))
              ok := okBody && ok
              ok := okTrailers && ok
              ok := okEnd && ok
              ok := okNone && ok
              ok := okFinalSent && ok
              ok := okFinalHeld && ok
            pure (ok, observation.preFailures)
      finishScenario tag cell.downstream
        (match cell.downstream with | .h2 => 1 | .h1 => 0)
        server peer teardown.2 teardown.1

def runPx3 (workload : TokenWorkload) : IO Bool := do
  let mut ok := true
  for cell in allCells do
    let cellOk ← px3Cell workload cell
    ok := cellOk && ok
  pure ok

/-! ## PX4: bounded backpressure, credit and ordering -/

def nonEmptyDataFrames (frames : Array Http.H2.Codec.Frame) (streamId : UInt32) :
    Array Http.H2.Codec.Frame :=
  frames.filter fun frame =>
    frame.frameType == .data && frame.streamId == streamId && !frame.payload.isEmpty

def endingFrames (frames : Array Http.H2.Codec.Frame) (streamId : UInt32) :
    Array Http.H2.Codec.Frame :=
  frames.filter fun frame =>
    frame.streamId == streamId
      && (frame.frameType == .data || frame.frameType == .headers)
      && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream

def framePayloads (frames : Array Http.H2.Codec.Frame) : Array ByteArray :=
  frames.map fun frame => frame.payload

def checkFramePayloads (label : String) (expected actual : Array ByteArray) : IO Bool := do
  let okCount ← checkEq s!"{label}: data frame count" expected.size actual.size
  let mut ok := okCount
  for i in [:Nat.min expected.size actual.size] do
    let okPayload ← checkBytes s!"{label}: data payload {i}" expected[i]! actual[i]!
    ok := okPayload && ok
  pure ok

def tokenPayloads (tokens : Array TokenSpec) (count : Nat) : Array ByteArray :=
  ((List.range count).map fun index => tokens[index]!.sse.toUTF8).toArray

structure Px4CreditObs where
  headEvent : Option DownstreamEvent
  framesBefore : Array Http.H2.Codec.Frame
  steps : Array (Option DownstreamEvent × Array Http.H2.Codec.Frame)
  trailersEvent : Option DownstreamEvent
  endEvent : Option DownstreamEvent
  noneEvent : Option DownstreamEvent
  finalSent : Array OriginTokenSent
  preFailures : Array String

def px4CreditCell (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX4 [{cellLabel cell}] credit"
  let script := OriginScript.forWorkload workload #[]
  let peer ← startOriginPeer cell.upstream script
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 1 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error Px4CreditObs := do
        let client ← H2Client.connect server.port (initialWindowSize := some 0)
        H2Client.sendRequest client 1 "/tokens"
        let headEvent ← H2Client.nextEventFor client 1
        H2Client.pingBarrier client
        let framesBefore ← H2Client.framesSnapshot client
        let mut steps : Array (Option DownstreamEvent × Array Http.H2.Codec.Frame) := #[]
        for k in [:workload.tokens.size] do
          let tokenSize := workload.tokens[k]!.sse.toUTF8.size
          H2Client.sendWindowUpdate client 1 tokenSize
          let event ← H2Client.nextEventFor client 1
          H2Client.pingBarrier client
          let frames ← H2Client.framesSnapshot client
          steps := steps.push (event, frames)
        let trailersEvent ← H2Client.nextEventFor client 1
        let endEvent ← H2Client.nextEventFor client 1
        let noneEvent ← H2Client.nextEventFor client 1
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← H2Client.close client catch _ => pure ())
        awaitOriginSentIndices peer "/tokens" [0, 1, 2, 3]
        let finalSent ← ProxyPeers.ioAsync (originPeerSent peer)
        pure { headEvent := headEvent, framesBefore := framesBefore, steps := steps,
               trailersEvent := trailersEvent, endEvent := endEvent,
               noneEvent := noneEvent, finalSent := finalSent,
               preFailures := preFailures }
      let result ← runClient action
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let mut ok := ← checkHeadEvent tag cell.downstream observation.headEvent 200 2
              workload.headers
            let okBeforeData ← checkEq s!"{tag}: no non-empty DATA frame before credit"
              0 (nonEmptyDataFrames observation.framesBefore 1).size
            let okBeforeEnd ← checkEq s!"{tag}: no stream-ending frame before credit"
              0 (endingFrames observation.framesBefore 1).size
            ok := okBeforeData && ok
            ok := okBeforeEnd && ok
            let tokens := workload.tokens
            let mut body := ByteArray.empty
            for k in [:tokens.size] do
              let (event?, frames) := observation.steps[k]!
              let okData ← checkDataEvent s!"{tag}: token {k} delivered on exact credit"
                event? tokens[k]!.sse.toUTF8
              let okPayloads ← checkFramePayloads s!"{tag}: downstream DATA frames after token {k}"
                (tokenPayloads tokens (k + 1)) (framePayloads (nonEmptyDataFrames frames 1))
              ok := okData && ok
              ok := okPayloads && ok
              if k + 1 < tokens.size then do
                let okNoEnd ← checkEq s!"{tag}: no stream-ending frame before final token (after token {k})"
                  0 (endingFrames frames 1).size
                ok := okNoEnd && ok
              match event? with
              | some (.data bytes) => body := body ++ bytes
              | _ => pure ()
            let okBody ← checkBytes s!"{tag}: concatenated body bytes exact"
              (expectedBody tokens) body
            let okTrailers ← checkTrailersEvent s!"{tag}: trailers exact order/name/value"
              observation.trailersEvent workload.trailers
            let okEnd ← checkEndEvent s!"{tag}: stream ends after trailers" observation.endEvent
            let okNone ← checkNoneEvent s!"{tag}: no event after end" observation.noneEvent
            let okSent ← checkEq s!"{tag}: origin sent tokens 0..3 in order without duplicates"
              ([0, 1, 2, 3] : List Nat) (sentIndicesFor observation.finalSent "/tokens")
            pure (ok && okBody && okTrailers && okEnd && okNone && okSent,
              observation.preFailures)
      finishScenario tag cell.downstream 1 server peer teardown.2 teardown.1

structure Px4H1Obs where
  headEvent : Option DownstreamEvent
  sentAtHead : Array OriginTokenSent
  sentAfterGate2 : Array OriginTokenSent
  sentAfterGate0 : Array OriginTokenSent
  token0Event : Option DownstreamEvent
  sentAfterToken0 : Array OriginTokenSent
  sentAfterGate1 : Array OriginTokenSent
  token1Event : Option DownstreamEvent
  token2Event : Option DownstreamEvent
  sentAfterGate3 : Array OriginTokenSent
  token3Event : Option DownstreamEvent
  trailersEvent : Option DownstreamEvent
  endEvent : Option DownstreamEvent
  noneEvent : Option DownstreamEvent
  preFailures : Array String

def px4OrderedH1 (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX4 [{cellLabel cell}] ordered"
  let g0 ← Latch.new
  let g1 ← Latch.new
  let g2 ← Latch.new
  let g3 ← Latch.new
  let gates : Array Latch := #[g0, g1, g2, g3]
  let gateOpts : Array (Option Latch) := gates.map fun gate => some gate
  let script := OriginScript.forWorkload workload gateOpts
  let peer ← startOriginPeer cell.upstream script
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 1 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error Px4H1Obs := do
        let client ← H1Client.connect server.port
        H1Client.sendGet client "/tokens"
        let headEvent ← H1Client.nextEvent? client
        let sentAtHead ← ProxyPeers.ioAsync (originPeerSent peer)
        releaseGate gates 2
        let sentAfterGate2 ← ProxyPeers.ioAsync (originPeerSent peer)
        releaseGate gates 0
        awaitOriginSentIndices peer "/tokens" [0]
        let sentAfterGate0 ← ProxyPeers.ioAsync (originPeerSent peer)
        let token0Event ← H1Client.nextEvent? client
        let sentAfterToken0 ← ProxyPeers.ioAsync (originPeerSent peer)
        releaseGate gates 1
        awaitOriginSentIndices peer "/tokens" [0, 1, 2]
        let sentAfterGate1 ← ProxyPeers.ioAsync (originPeerSent peer)
        let token1Event ← H1Client.nextEvent? client
        let token2Event ← H1Client.nextEvent? client
        releaseGate gates 3
        awaitOriginSentIndices peer "/tokens" [0, 1, 2, 3]
        let sentAfterGate3 ← ProxyPeers.ioAsync (originPeerSent peer)
        let token3Event ← H1Client.nextEvent? client
        let trailersEvent ← H1Client.nextEvent? client
        let endEvent ← H1Client.nextEvent? client
        let noneEvent ← H1Client.nextEvent? client
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← H1Client.close client catch _ => pure ())
        pure { headEvent := headEvent, sentAtHead := sentAtHead,
               sentAfterGate2 := sentAfterGate2, sentAfterGate0 := sentAfterGate0,
               token0Event := token0Event, sentAfterToken0 := sentAfterToken0,
               sentAfterGate1 := sentAfterGate1, token1Event := token1Event,
               token2Event := token2Event, sentAfterGate3 := sentAfterGate3,
               token3Event := token3Event, trailersEvent := trailersEvent,
               endEvent := endEvent, noneEvent := noneEvent,
               preFailures := preFailures }
      let result ← runClient action
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let tokens := workload.tokens
            let mut ok := ← checkHeadEvent tag cell.downstream observation.headEvent 200 1 workload.headers
            let okHeadSent ← checkEq s!"{tag}: no token sent while all gates held"
              (#[] : Array (String × Nat)) (sentRecords observation.sentAtHead)
            let okGate2Sent ← checkEq s!"{tag}: later gate release alone leaves sent tokens empty"
              ([] : List Nat) (sentIndicesFor observation.sentAfterGate2 "/tokens")
            let okGate0Sent ← checkEq s!"{tag}: gate 0 release sends only token 0 while gate 1 is held"
              ([0] : List Nat) (sentIndicesFor observation.sentAfterGate0 "/tokens")
            let okToken0 ← checkDataEvent s!"{tag}: token 0 delivered after gate 0 release"
              observation.token0Event tokens[0]!.sse.toUTF8
            let okToken0Sent ← checkEq s!"{tag}: no later token sent before gate 1 release"
              ([0] : List Nat) (sentIndicesFor observation.sentAfterToken0 "/tokens")
            let okGate1Sent ← checkEq s!"{tag}: gate 1 release sends tokens 1 and 2 in order"
              ([0, 1, 2] : List Nat) (sentIndicesFor observation.sentAfterGate1 "/tokens")
            let okToken1 ← checkDataEvent s!"{tag}: token 1 delivered before token 2"
              observation.token1Event tokens[1]!.sse.toUTF8
            let okToken2 ← checkDataEvent s!"{tag}: token 2 delivered after token 1"
              observation.token2Event tokens[2]!.sse.toUTF8
            let okGate3Sent ← checkEq s!"{tag}: gate 3 release sends token 3 in order"
              ([0, 1, 2, 3] : List Nat) (sentIndicesFor observation.sentAfterGate3 "/tokens")
            let okToken3 ← checkDataEvent s!"{tag}: token 3 delivered after gate 3 release"
              observation.token3Event tokens[3]!.sse.toUTF8
            let okTrailers ← checkTrailersEvent s!"{tag}: trailers exact order/name/value"
              observation.trailersEvent workload.trailers
            let okEnd ← checkEndEvent s!"{tag}: stream ends after trailers" observation.endEvent
            let okNone ← checkNoneEvent s!"{tag}: no event after end" observation.noneEvent
            let body := concatEventsData #[observation.token0Event, observation.token1Event,
              observation.token2Event, observation.token3Event]
            let okBody ← checkBytes s!"{tag}: concatenated body bytes exact"
              (expectedBody tokens) body
            pure (ok && okHeadSent && okGate2Sent && okGate0Sent && okToken0
              && okToken0Sent && okGate1Sent && okToken1 && okToken2 && okGate3Sent
              && okToken3 && okTrailers && okEnd && okNone && okBody,
              observation.preFailures)
      finishScenario tag cell.downstream 0 server peer teardown.2 teardown.1

structure Px4H2Obs where
  headEvent : Option DownstreamEvent
  sentAtHead : Array OriginTokenSent
  framesHead : Array Http.H2.Codec.Frame
  sentAfterGate2 : Array OriginTokenSent
  framesGate2 : Array Http.H2.Codec.Frame
  sentAfterGate0 : Array OriginTokenSent
  framesGate0 : Array Http.H2.Codec.Frame
  token0Event : Option DownstreamEvent
  framesToken0 : Array Http.H2.Codec.Frame
  sentAfterGate1 : Array OriginTokenSent
  framesGate1 : Array Http.H2.Codec.Frame
  token1Event : Option DownstreamEvent
  framesToken1 : Array Http.H2.Codec.Frame
  token2Event : Option DownstreamEvent
  framesToken2 : Array Http.H2.Codec.Frame
  sentAfterGate3 : Array OriginTokenSent
  framesGate3 : Array Http.H2.Codec.Frame
  token3Event : Option DownstreamEvent
  framesToken3 : Array Http.H2.Codec.Frame
  trailersEvent : Option DownstreamEvent
  endEvent : Option DownstreamEvent
  noneEvent : Option DownstreamEvent
  preFailures : Array String

def px4OrderedH2 (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX4 [{cellLabel cell}] ordered"
  let g0 ← Latch.new
  let g1 ← Latch.new
  let g2 ← Latch.new
  let g3 ← Latch.new
  let gates : Array Latch := #[g0, g1, g2, g3]
  let gateOpts : Array (Option Latch) := gates.map fun gate => some gate
  let script := OriginScript.forWorkload workload gateOpts
  let peer ← startOriginPeer cell.upstream script
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 1 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error Px4H2Obs := do
        let client ← H2Client.connect server.port (initialWindowSize := some 0)
        H2Client.sendRequest client 1 "/tokens"
        let headEvent ← H2Client.nextEventFor client 1
        H2Client.pingBarrier client
        let framesHead ← H2Client.framesSnapshot client
        let sentAtHead ← ProxyPeers.ioAsync (originPeerSent peer)
        releaseGate gates 2
        H2Client.pingBarrier client
        let framesGate2 ← H2Client.framesSnapshot client
        let sentAfterGate2 ← ProxyPeers.ioAsync (originPeerSent peer)
        releaseGate gates 0
        awaitOriginSentIndices peer "/tokens" [0]
        H2Client.pingBarrier client
        let framesGate0 ← H2Client.framesSnapshot client
        let sentAfterGate0 ← ProxyPeers.ioAsync (originPeerSent peer)
        H2Client.sendWindowUpdate client 1 workload.tokens[0]!.sse.toUTF8.size
        let token0Event ← H2Client.nextEventFor client 1
        H2Client.pingBarrier client
        let framesToken0 ← H2Client.framesSnapshot client
        releaseGate gates 1
        awaitOriginSentIndices peer "/tokens" [0, 1, 2]
        H2Client.pingBarrier client
        let framesGate1 ← H2Client.framesSnapshot client
        let sentAfterGate1 ← ProxyPeers.ioAsync (originPeerSent peer)
        H2Client.sendWindowUpdate client 1 workload.tokens[1]!.sse.toUTF8.size
        let token1Event ← H2Client.nextEventFor client 1
        H2Client.pingBarrier client
        let framesToken1 ← H2Client.framesSnapshot client
        H2Client.sendWindowUpdate client 1 workload.tokens[2]!.sse.toUTF8.size
        let token2Event ← H2Client.nextEventFor client 1
        H2Client.pingBarrier client
        let framesToken2 ← H2Client.framesSnapshot client
        releaseGate gates 3
        awaitOriginSentIndices peer "/tokens" [0, 1, 2, 3]
        H2Client.pingBarrier client
        let framesGate3 ← H2Client.framesSnapshot client
        let sentAfterGate3 ← ProxyPeers.ioAsync (originPeerSent peer)
        H2Client.sendWindowUpdate client 1 workload.tokens[3]!.sse.toUTF8.size
        let token3Event ← H2Client.nextEventFor client 1
        H2Client.pingBarrier client
        let framesToken3 ← H2Client.framesSnapshot client
        let trailersEvent ← H2Client.nextEventFor client 1
        let endEvent ← H2Client.nextEventFor client 1
        let noneEvent ← H2Client.nextEventFor client 1
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← H2Client.close client catch _ => pure ())
        pure { headEvent := headEvent, sentAtHead := sentAtHead,
               framesHead := framesHead, sentAfterGate2 := sentAfterGate2,
               framesGate2 := framesGate2, sentAfterGate0 := sentAfterGate0,
               framesGate0 := framesGate0, token0Event := token0Event,
               framesToken0 := framesToken0, sentAfterGate1 := sentAfterGate1,
               framesGate1 := framesGate1, token1Event := token1Event,
               framesToken1 := framesToken1, token2Event := token2Event,
               framesToken2 := framesToken2, sentAfterGate3 := sentAfterGate3,
               framesGate3 := framesGate3, token3Event := token3Event,
               framesToken3 := framesToken3, trailersEvent := trailersEvent,
               endEvent := endEvent, noneEvent := noneEvent,
               preFailures := preFailures }
      let result ← runClient action
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let tokens := workload.tokens
            let mut ok := ← checkHeadEvent tag cell.downstream observation.headEvent 200 2 workload.headers
            let okHeadSent ← checkEq s!"{tag}: no token sent while all gates held"
              (#[] : Array (String × Nat)) (sentRecords observation.sentAtHead)
            let okHeadFrames ← checkEq s!"{tag}: no DATA before any gate release"
              0 (nonEmptyDataFrames observation.framesHead 1).size
            let okGate2Sent ← checkEq s!"{tag}: later gate release alone leaves sent tokens empty"
              ([] : List Nat) (sentIndicesFor observation.sentAfterGate2 "/tokens")
            let okGate2Frames ← checkEq s!"{tag}: later gate release alone writes no DATA"
              0 (nonEmptyDataFrames observation.framesGate2 1).size
            let okGate0Sent ← checkEq s!"{tag}: gate 0 release sends token 0 only while gate 1 held"
              ([0] : List Nat) (sentIndicesFor observation.sentAfterGate0 "/tokens")
            let okGate0Frames ← checkEq s!"{tag}: zero window holds token 0 DATA after gate 0 release"
              0 (nonEmptyDataFrames observation.framesGate0 1).size
            let okGate0End ← checkEq s!"{tag}: no trailers or end while token 0 credit is held"
              0 (endingFrames observation.framesGate0 1).size
            let okToken0 ← checkDataEvent s!"{tag}: token 0 delivered on exact credit"
              observation.token0Event tokens[0]!.sse.toUTF8
            let okToken0Frames ← checkFramePayloads s!"{tag}: DATA frames after token 0 credit"
              (tokenPayloads tokens 1) (framePayloads (nonEmptyDataFrames observation.framesToken0 1))
            let okToken0End ← checkEq s!"{tag}: no trailers or end after token 0"
              0 (endingFrames observation.framesToken0 1).size
            let okGate1Sent ← checkEq s!"{tag}: gates 1 and 2 release sends tokens 1 and 2 in order"
              ([0, 1, 2] : List Nat) (sentIndicesFor observation.sentAfterGate1 "/tokens")
            let okGate1Frames ← checkFramePayloads s!"{tag}: held credit blocks token 1 and token 2 after gates 1 and 2"
              (tokenPayloads tokens 1) (framePayloads (nonEmptyDataFrames observation.framesGate1 1))
            let okGate1End ← checkEq s!"{tag}: no trailers or end while token 1 credit is held"
              0 (endingFrames observation.framesGate1 1).size
            let okToken1 ← checkDataEvent s!"{tag}: token 1 delivered before token 2 on exact credit"
              observation.token1Event tokens[1]!.sse.toUTF8
            let okToken1Frames ← checkFramePayloads s!"{tag}: DATA frames after token 1 credit"
              (tokenPayloads tokens 2) (framePayloads (nonEmptyDataFrames observation.framesToken1 1))
            let okToken1End ← checkEq s!"{tag}: no trailers or end after token 1"
              0 (endingFrames observation.framesToken1 1).size
            let okToken2 ← checkDataEvent s!"{tag}: token 2 delivered after token 1 on exact credit"
              observation.token2Event tokens[2]!.sse.toUTF8
            let okToken2Frames ← checkFramePayloads s!"{tag}: DATA frames after token 2 credit"
              (tokenPayloads tokens 3) (framePayloads (nonEmptyDataFrames observation.framesToken2 1))
            let okToken2End ← checkEq s!"{tag}: no trailers or end after token 2"
              0 (endingFrames observation.framesToken2 1).size
            let okGate3Sent ← checkEq s!"{tag}: gate 3 release sends token 3 in order"
              ([0, 1, 2, 3] : List Nat) (sentIndicesFor observation.sentAfterGate3 "/tokens")
            let okGate3Frames ← checkFramePayloads s!"{tag}: held credit blocks token 3 after gate 3 release"
              (tokenPayloads tokens 3) (framePayloads (nonEmptyDataFrames observation.framesGate3 1))
            let okGate3End ← checkEq s!"{tag}: no trailers or end while token 3 credit is held"
              0 (endingFrames observation.framesGate3 1).size
            let okToken3 ← checkDataEvent s!"{tag}: token 3 delivered on exact credit"
              observation.token3Event tokens[3]!.sse.toUTF8
            let okToken3Frames ← checkFramePayloads s!"{tag}: DATA frames after token 3 credit"
              (tokenPayloads tokens 4) (framePayloads (nonEmptyDataFrames observation.framesToken3 1))
            let okTrailers ← checkTrailersEvent s!"{tag}: trailers exact order/name/value"
              observation.trailersEvent workload.trailers
            let okEnd ← checkEndEvent s!"{tag}: stream ends after trailers" observation.endEvent
            let okNone ← checkNoneEvent s!"{tag}: no event after end" observation.noneEvent
            let body := concatEventsData #[observation.token0Event, observation.token1Event,
              observation.token2Event, observation.token3Event]
            let okBody ← checkBytes s!"{tag}: concatenated body bytes exact"
              (expectedBody tokens) body
            pure (ok && okHeadSent && okHeadFrames && okGate2Sent && okGate2Frames
              && okGate0Sent && okGate0Frames && okGate0End && okToken0 && okToken0Frames
              && okToken0End && okGate1Sent && okGate1Frames && okGate1End
              && okToken1 && okToken1Frames && okToken1End && okToken2
              && okToken2Frames && okToken2End && okGate3Sent && okGate3Frames
              && okGate3End && okToken3 && okToken3Frames && okTrailers && okEnd
              && okNone && okBody, observation.preFailures)
      finishScenario tag cell.downstream 1 server peer teardown.2 teardown.1

def px4Cell (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let creditOk ← match cell.downstream with
    | .h1 => pure true
    | .h2 => px4CreditCell workload cell
  let orderedOk ← match cell.downstream with
    | .h1 => px4OrderedH1 workload cell
    | .h2 => px4OrderedH2 workload cell
  pure (creditOk && orderedOk)

def runPx4 (workload : TokenWorkload) : IO Bool := do
  let mut ok := true
  for cell in allCells do
    let cellOk ← px4Cell workload cell
    ok := cellOk && ok
  pure ok

/-! ## Slice 2 shared observations -/

def originPeerCloses (peer : OriginPeer) : IO Nat :=
  match peer with
  | .h1 p => p.closesCount
  | .h2 p => p.closesCount

def originPeerBodies (peer : OriginPeer) : IO (Array OriginBodyPiece) :=
  match peer with
  | .h1 p => p.bodiesSnapshot
  | .h2 p => p.bodiesSnapshot

def describeOriginFailure : OriginFailure → String
  | .reset code => s!"reset({code})"
  | .closeConnection => "closeConnection"
  | .goAway code last? => s!"goAway({code},{reprStr last?})"
  | .withhold => "withhold"

partial def collectAllEvents (client : ClientKind) (acc : Array DownstreamEvent) :
    LeanIn.Task.EAsync IO.Error (Array DownstreamEvent) := do
  match ← client.nextEvent with
  | none => pure acc
  | some event => collectAllEvents client (acc.push event)

def readAllEvents (client : ClientKind) :
    LeanIn.Task.EAsync IO.Error (Array DownstreamEvent) :=
  collectAllEvents client #[]

partial def collectUntilTerminated (client : ClientKind) :
    LeanIn.Task.EAsync IO.Error (Array DownstreamEvent × Option String) := do
  let rec go (acc : Array DownstreamEvent) :
      LeanIn.Task.EAsync IO.Error (Array DownstreamEvent × Option String) := do
    let outcome : Except IO.Error (Option DownstreamEvent) ←
      try pure (.ok (← client.nextEvent)) catch error => pure (.error error)
    match outcome with
    | .error error => pure (acc, some (toString error))
    | .ok none => pure (acc, none)
    | .ok (some event) =>
        match event with
        | .end => pure (acc.push event, none)
        | _ => go (acc.push event)
  go #[]

def finiteHeadStatus (events : Array DownstreamEvent) : Option Nat :=
  match events.toList with
  | (.head head) :: _ => some head.statusCode
  | _ => none

def lastEvent? (events : Array DownstreamEvent) : Option DownstreamEvent :=
  if events.size == 0 then none else some events[events.size - 1]!

def isEndEvent : Option DownstreamEvent → Bool
  | some .end => true
  | _ => false

def checkFiniteStatusEvents (tag : String) (events : Array DownstreamEvent)
    (expectedStatus : Nat) : IO Bool := do
  let okHead ← checkEq s!"{tag}: finite head status"
    (some expectedStatus) (finiteHeadStatus events)
  let okNoTrailers ← checkTrue s!"{tag}: finite response has no trailers"
    (events.toList.all fun event =>
      match event with
      | .trailers _ => false
      | _ => true)
  let okEnd ← checkTrue s!"{tag}: finite response ends"
    (isEndEvent (lastEvent? events))
  let bodyText := bytesToText (concatData events)
  let okNoTokens ← checkTrue s!"{tag}: finite response carries no workload token bytes"
    ((bodyText.splitOn "event: token").length == 1)
  pure (okHead && okNoTrailers && okEnd && okNoTokens)

partial def advanceHarnessFuel (server : ProxyServer) (deadline fuel : Nat) : IO Bool := do
  let now ← server.clockNow
  if now >= deadline then pure true
  else if fuel == 0 then pure false
  else do
    let _ ← server.advanceClock
    advanceHarnessFuel server deadline (fuel - 1)

def advanceHarnessPast (server : ProxyServer) (deadline : Nat) : IO Bool :=
  advanceHarnessFuel server deadline 100000

partial def awaitOriginRequestCount (peer : OriginPeer) (count : Nat) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let requests ← ProxyPeers.ioAsync (originPeerRequests peer)
  if requests.size >= count then pure ()
  else awaitOriginRequestCount peer count

partial def awaitOriginCancelPropagation (peer : OriginPeer)
    (upstream : UpstreamProtocol) : LeanIn.Task.EAsync IO.Error Unit := do
  match upstream with
  | .h1 =>
      let closes ← ProxyPeers.ioAsync (originPeerCloses peer)
      if closes >= 1 then pure ()
      else awaitOriginCancelPropagation peer upstream
  | .h2 =>
      let frames ← ProxyPeers.ioAsync (originPeerFrames peer)
      if frames.any (fun frame =>
          frame.direction == "client" && frame.kind == "RST_STREAM") then
        pure ()
      else awaitOriginCancelPropagation peer upstream

def h2ClientStreamForPath (frames : Array OriginFrame) (path : String) :
    Option UInt32 :=
  match frames.find? (fun frame =>
      frame.direction == "client" && frame.kind == "HEADERS"
        && frame.path? == some path) with
  | some frame => some frame.streamId
  | none => none

def originServerEndingFrames (frames : Array OriginFrame) (streamId : UInt32) :
    Array OriginFrame :=
  frames.filter fun frame =>
    frame.direction == "server" && frame.streamId == streamId && frame.endStream

def originServerFailureFrames (frames : Array OriginFrame) (kind : String)
    (streamId? : Option UInt32 := none) : Array OriginFrame :=
  frames.filter fun frame =>
    frame.direction == "server" && frame.kind == kind
      && match streamId? with
         | some streamId => frame.streamId == streamId
         | none => true

def expectedCancelScript (workload : TokenWorkload) (gates : Array Latch) : OriginScript :=
  { status := workload.status, reason := "OK", headers := workload.headers,
    trailers := workload.trailers,
    tokens := workload.tokens.mapIdx fun index token =>
      { bytes := token.sse.toUTF8,
        gate := if index == 0 then none else gates[index - 1]? } }

def checkControlStream (tag : String) (downstream : DownstreamProtocol)
    (events : Array DownstreamEvent) (workload : TokenWorkload) : IO Bool := do
  let headEvent? : Option DownstreamEvent :=
    if events.size == 0 then none else some events[0]!
  let okHead ← checkHeadEvent s!"{tag} control" downstream headEvent? 200
    (expectedMajor downstream) workload.headers
  let rest := events.extract 1 events.size
  let okBody ← checkBytes s!"{tag} control: body bytes exact"
    (expectedBody workload.tokens) (concatData rest)
  let okTail ← checkEventTail s!"{tag} control" rest workload.trailers
  pure (okHead && okBody && okTail)

/-! ## Post-head upstream failure exact outcomes -/

def expectedPostHeadDetail (upstream : UpstreamProtocol) (failure : OriginFailure) : String :=
  let clientError : TransportLeanin.Client.Error :=
    match upstream, failure with
    | .h1, .reset _ =>
        TransportLeanin.Client.Error.transport
          (TransportLeanin.Error.protocolFailed (Http.Engine.Failure.wire Http.Wire.WireError.chunkIncomplete))
    | .h1, .closeConnection =>
        TransportLeanin.Client.Error.transport
          (TransportLeanin.Error.protocolFailed (Http.Engine.Failure.wire Http.Wire.WireError.chunkIncomplete))
    | .h1, .goAway _ _ =>
        TransportLeanin.Client.Error.transport
          (TransportLeanin.Error.protocolFailed (Http.Engine.Failure.wire Http.Wire.WireError.chunkIncomplete))
    | .h1, .withhold =>
        TransportLeanin.Client.Error.transport
          (TransportLeanin.Error.protocolFailed Http.Engine.Failure.deadlineExpired)
    | .h2, .reset _ =>
        TransportLeanin.Client.Error.transport
          (TransportLeanin.Error.receiveFailed
            "HTTP/2 protocol refusal: Http.H2.ProtocolError.reset 8")
    | .h2, .closeConnection =>
        TransportLeanin.Client.Error.connectionLost "the HTTP/2 peer closed the connection"
    | .h2, .goAway _ _ =>
        TransportLeanin.Client.Error.connectionLost "the HTTP/2 peer closed the connection"
    | .h2, .withhold =>
        TransportLeanin.Client.Error.connectionLost
          "the HTTP/2 connection read reached its deadline"
  reprStr (Http.Session.StreamPolicyFailure.stream
    (Http.Session.StreamFailure.transport clientError))

def expectedH2StreamFailureText (streamId : UInt32) (detail : String) : String :=
  reprStr (HttpServerLeanin.H2Failure.stream streamId
    (reprStr (Http.H2.Server.ServerError.invalidEvent detail)))

def expectedH2ConnectionFailureText (detail : String) : String :=
  reprStr (HttpServerLeanin.H2Failure.connection
    (reprStr (Http.H2.Server.ServerError.invalidEvent detail)))

def finishPostHeadFailure (tag : String) (downstream : DownstreamProtocol)
    (upstream : UpstreamProtocol) (failure : OriginFailure)
    (server : ProxyServer) (peer : OriginPeer)
    (preTeardownFailures : Array String) (bodyOk : Bool) : IO Bool := do
  let detail := expectedPostHeadDetail upstream failure
  let streamId : UInt32 := 1
  let streamFailureText := expectedH2StreamFailureText streamId detail
  let connectionFailureText := expectedH2ConnectionFailureText detail
  let expectedH2Pre := #[streamFailureText, connectionFailureText]
  let expectedH2PostWithDisconnect := expectedH2Pre.push allowedH2DisconnectFailure
  let stopError? ← stopServerSafe server
  let peerStopError? ← stopOriginPeerSafe peer
  let postFailures ← server.failureTexts
  let originFailures ← originPeerFailures peer
  let okPeerStop ← match peerStopError? with
    | none => pass s!"{tag}: origin peer stop clean"
    | some detail => fail s!"{tag}: origin peer stop clean" detail
  let okOriginFail ← checkEq s!"{tag}: origin peer failure snapshot empty"
    (#[] : Array String) originFailures
  let okDownstream ← match downstream with
    | .h1 => do
        let okPre ← checkEq s!"{tag}: pre-teardown proxy server failure texts empty"
          (#[] : Array String) preTeardownFailures
        let expectedStop := s!"the proxy fixture server route failed: {detail}"
        let okStop ← match stopError? with
          | some actual => checkEq s!"{tag}: proxy server stop reports the exact P3 route failure" expectedStop actual
          | none => fail s!"{tag}: proxy server stop reports the exact P3 route failure" "stop returned clean"
        let okPost ← checkEq s!"{tag}: post-teardown proxy server failure texts equal the exact P3 route failure"
          #[detail] postFailures
        pure (okPre && okStop && okPost)
    | .h2 => do
        let okPre ← checkEq s!"{tag}: pre-teardown proxy server failure texts equal exact stream then connection failure literals"
          expectedH2Pre preTeardownFailures
        let okStop ← match stopError? with
          | none => pass s!"{tag}: proxy server stop clean"
          | some detail => fail s!"{tag}: proxy server stop clean" detail
        let okPost ←
          if postFailures == expectedH2Pre then
            pass s!"{tag}: post-teardown failure texts equal exact stream then connection failure literals"
          else if postFailures == expectedH2PostWithDisconnect then
            pass s!"{tag}: post-teardown failure texts equal exact stream then connection failure literals plus the allowed disconnect record"
          else
            fail s!"{tag}: post-teardown failure texts equal exact stream then connection failure literals (optionally plus allowed disconnect)" s!"expected {reprStr expectedH2Pre} or {reprStr expectedH2PostWithDisconnect}, got {reprStr postFailures}"
        pure (okPre && okStop && okPost)
  pure (bodyOk && okPeerStop && okOriginFail && okDownstream)

def px6FreshValidControl (workload : TokenWorkload) (cell : Cell)
    (tag : String) : IO Bool := do
  let script := OriginScript.forWorkload workload #[]
  let peer ← startOriginPeer cell.upstream script
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 1 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"fresh server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error (Array DownstreamEvent × Array String) := do
        let client ← openDownstream cell.downstream server.port "/control"
        let events ← readAllEvents client
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← client.close catch _ => pure ())
        pure (events, preFailures)
      let result ← runClient action
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: fresh control interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let okControl ← checkControlStream s!"{tag}: fresh-server valid control"
              cell.downstream observation.1 workload
            pure (okControl, observation.2)
      finishScenario s!"{tag}: fresh-server valid control" cell.downstream
        (match cell.downstream with | .h2 => 1 | .h1 => 0)
        server peer teardown.2 teardown.1

/-! ## PX5: downstream cancel and upstream early close -/

structure Px5CancelObs where
  headEvent : Option DownstreamEvent
  token0Event : Option DownstreamEvent
  sentAfterCancel : Array OriginTokenSent
  originCloses : Nat
  originFrames : Array OriginFrame
  downstreamFrames : Array Http.H2.Codec.Frame
  controlEvents : Array DownstreamEvent
  preFailures : Array String

def px5DownstreamCancelCell (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX5 [{cellLabel cell}] downstream cancel"
  let g1 ← Latch.new
  let g2 ← Latch.new
  let g3 ← Latch.new
  let gates : Array Latch := #[g1, g2, g3]
  let cancelScript := expectedCancelScript workload gates
  let controlScript := OriginScript.forWorkload workload #[]
  let routes : Array OriginRoute := #[
    { path := "/cancel", script := cancelScript },
    { path := "/control", script := controlScript }]
  let peer ← startOriginPeer cell.upstream controlScript routes
  let connections := match cell.downstream with
    | .h1 => some 2
    | .h2 => some 1
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := connections }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error Px5CancelObs := do
        let client ← openDownstream cell.downstream server.port "/cancel"
        let headEvent ← client.nextEvent
        let token0Event ← client.nextEvent
        match client with
        | .h1 h1 => H1Client.close h1
        | .h2 h2 streamId =>
            H2Client.rstStream h2 streamId 8
            H2Client.pingBarrier h2
        awaitOriginCancelPropagation peer cell.upstream
        releaseGate gates 0
        let sentAfterCancel ← ProxyPeers.ioAsync (originPeerSent peer)
        let originFrames ← ProxyPeers.ioAsync (originPeerFrames peer)
        let originCloses ← ProxyPeers.ioAsync (originPeerCloses peer)
        let downstreamFrames ← match client with
          | .h1 _ => pure #[]
          | .h2 h2 _ => H2Client.framesSnapshot h2
        let controlEvents ← match client with
          | .h1 _ => do
              let control ← H1Client.connect server.port
              H1Client.sendGet control "/control"
              let events ← readAllEvents (.h1 control)
              (try let _ ← H1Client.close control catch _ => pure ())
              pure events
          | .h2 h2 _ => do
              H2Client.sendRequest h2 3 "/control"
              readAllEvents (.h2 h2 3)
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try match client with
          | .h1 h1 => H1Client.close h1
          | .h2 h2 _ => H2Client.close h2
         catch _ => pure ())
        pure { headEvent := headEvent, token0Event := token0Event,
               sentAfterCancel := sentAfterCancel, originCloses := originCloses,
               originFrames := originFrames, downstreamFrames := downstreamFrames,
               controlEvents := controlEvents, preFailures := preFailures }
      let result ← runClient action
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let mut ok := ← checkHeadEvent tag cell.downstream observation.headEvent
              200 (expectedMajor cell.downstream) workload.headers
            let okToken0 ← checkDataEvent s!"{tag}: token 0 delivered before cancel"
              observation.token0Event workload.tokens[0]!.sse.toUTF8
            ok := okToken0 && ok
            let okSent ← checkEq s!"{tag}: origin sent only token 0 after cancel (token 1 gate released)"
              ([0] : List Nat) (sentIndicesFor observation.sentAfterCancel "/cancel")
            ok := okSent && ok
            let okCancelSig ← match cell.upstream with
              | .h1 => do
                  checkTrue s!"{tag}: origin observed upstream connection close on cancel" (observation.originCloses >= 1)
              | .h2 => do
                  let cancelStream? := h2ClientStreamForPath observation.originFrames "/cancel"
                  match cancelStream? with
                    | some streamId => do
                        let cancelRstCount := (observation.originFrames.filter fun frame =>
                            frame.direction == "client" && frame.kind == "RST_STREAM"
                              && frame.streamId == streamId).size
                        let okClientRst ← checkTrue s!"{tag}: origin observed the fixture's RST_STREAM for the cancelled stream"
                          (cancelRstCount >= 1)
                        let okNoEnd ← checkEq s!"{tag}: origin sent no stream-ending frame after cancel"
                          0 (originServerEndingFrames observation.originFrames streamId).size
                        pure (okClientRst && okNoEnd)
                    | none => do
                        fail s!"{tag}: origin observed upstream RST_STREAM for the cancelled stream" "no HEADERS frame was recorded for /cancel"
            ok := okCancelSig && ok
            let okNoTerminal ← match cell.upstream with
              | .h1 => do
                  let terminalCount := (observation.originFrames.filter fun frame =>
                    frame.direction == "server" && frame.kind == "TERMINAL").size
                  checkEq s!"{tag}: origin sent no terminal chunk before or after cancel" 0 terminalCount
              | .h2 => pure true
            ok := okNoTerminal && ok
            let okNoDownstreamEnd ← match cell.downstream with
              | .h1 => pass s!"{tag}: HTTP/1.1 downstream cancelled by socket close"
              | .h2 => do
                  let endFrameCount := (endingFrames observation.downstreamFrames 1).size
                  checkEq s!"{tag}: downstream received no trailers or end after cancel" 0 endFrameCount
            ok := okNoDownstreamEnd && ok
            let okControl ← checkControlStream s!"{tag} /control" cell.downstream
              observation.controlEvents workload
            ok := okControl && ok
            pure (ok, observation.preFailures)
      finishScenario tag cell.downstream
        (match cell.downstream with | .h2 => 1 | .h1 => 0)
        server peer teardown.2 teardown.1

structure Px5AbortObs where
  headEvent : Option DownstreamEvent
  token0Event : Option DownstreamEvent
  terminationEvents : Array DownstreamEvent
  terminationError : Option String
  originFrames : Array OriginFrame
  originCloses : Nat
  preFailures : Array String

def px5UpstreamAbortCell (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX5 [{cellLabel cell}] upstream abort"
  let failure : OriginFailure := match cell.upstream with
    | .h1 => .closeConnection
    | .h2 => .reset 8
  let tokens := workload.tokens.map fun token =>
    { bytes := token.sse.toUTF8, gate := none }
  let earlyScript : OriginScript := {
    status := workload.status, reason := "OK", headers := workload.headers,
    trailers := workload.trailers, tokens := tokens,
    failAfterTokens := some (1, failure) }
  let peer ← startOriginPeer cell.upstream earlyScript
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 1 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error Px5AbortObs := do
        let client ← openDownstream cell.downstream server.port "/early"
        let headEvent ← client.nextEvent
        let token0Event ← client.nextEvent
        let (terminationEvents, terminationError) ← collectUntilTerminated client
        let originFrames ← ProxyPeers.ioAsync (originPeerFrames peer)
        let originCloses ← ProxyPeers.ioAsync (originPeerCloses peer)
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← client.close catch _ => pure ())
        pure { headEvent := headEvent, token0Event := token0Event,
               terminationEvents := terminationEvents,
               terminationError := terminationError,
               originFrames := originFrames, originCloses := originCloses,
               preFailures := preFailures }
      let result ← runClient action
      let teardownOk ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            let _ ← stopServerSafe server
            let _ ← stopOriginPeerSafe peer
            pure false
        | .ok observation => do
            let mut ok := ← checkHeadEvent tag cell.downstream observation.headEvent
              200 (expectedMajor cell.downstream) workload.headers
            let okToken0 ← checkDataEvent s!"{tag}: token 0 delivered before upstream abort"
              observation.token0Event workload.tokens[0]!.sse.toUTF8
            ok := okToken0 && ok
            let okAborted ← checkTrue s!"{tag}: downstream stream aborted with an error"
              observation.terminationError.isSome
            ok := okAborted && ok
            let okNoSynthetic ← checkTrue s!"{tag}: no synthetic trailers or clean end after upstream abort"
              (observation.terminationEvents.toList.all fun event =>
                match event with
                | .trailers _ => false
                | .end => false
                | _ => true)
            ok := okNoSynthetic && ok
            let okNoMoreData ← checkBytes s!"{tag}: no extra token bytes after token 0"
              ByteArray.empty (concatData observation.terminationEvents)
            ok := okNoMoreData && ok
            let okUpstreamSig ← match cell.upstream with
              | .h1 => do
                  checkTrue s!"{tag}: upstream peer closed the connection" (observation.originCloses >= 1)
              | .h2 => do
                  match h2ClientStreamForPath observation.originFrames "/early" with
                    | some streamId => do
                        checkTrue s!"{tag}: upstream peer sent RST_STREAM for the aborted stream" ((originServerFailureFrames observation.originFrames "RST_STREAM" (some streamId)).size >= 1)
                    | none => do
                        fail s!"{tag}: upstream peer sent RST_STREAM for the aborted stream" "no HEADERS frame was recorded for /early"
            ok := okUpstreamSig && ok
            finishPostHeadFailure tag cell.downstream cell.upstream failure
              server peer observation.preFailures ok
      let controlOk ← px6FreshValidControl workload cell tag
      pure (teardownOk && controlOk)

def runPx5 (workload : TokenWorkload) : IO Bool := do
  let mut ok := true
  for cell in allCells do
    let cancelOk ← px5DownstreamCancelCell workload cell
    let abortOk ← px5UpstreamAbortCell workload cell
    ok := cancelOk && abortOk && ok
  pure ok

/-! ## PX6: upstream reset, close, timeout and GOAWAY mapping -/

def firstRequestMatches (requests : Array OriginRequest) (method path : String) : Bool :=
  match requests[0]? with
  | some request => request.method == method && request.path == path
  | none => false

def checkFailureSignature (tag : String) (upstream : UpstreamProtocol)
    (failure : OriginFailure) (frames : Array OriginFrame) (closes : Nat)
    (clockReached : Bool := false) : IO Bool := do
  match failure with
  | .withhold => do
      checkTrue s!"{tag}: harness clock reached the injected deadline" clockReached
  | .reset _ => do
      match upstream with
      | .h2 => do
          checkTrue s!"{tag}: upstream peer sent RST_STREAM for the reset"
            ((originServerFailureFrames frames "RST_STREAM").size >= 1)
      | .h1 => do
          checkTrue s!"{tag}: upstream peer closed the connection on reset" (closes >= 1)
  | .closeConnection => do
      checkTrue s!"{tag}: upstream peer closed the connection" (closes >= 1)
  | .goAway _ _ => do
      match upstream with
      | .h2 => do
          checkTrue s!"{tag}: upstream peer sent GOAWAY"
            ((originServerFailureFrames frames "GOAWAY").size >= 1)
      | .h1 => do
          checkTrue s!"{tag}: upstream peer closed the connection on GOAWAY-equivalent close"
            (closes >= 1)

structure Px6PreHeadObs where
  events : Array DownstreamEvent
  advanced : Bool
  clockNow : Nat
  preFailures : Array String

def px6PreHeadFailure (workload : TokenWorkload) (cell : Cell)
    (failure : OriginFailure) (deadline? : Option Nat := none) : IO Bool := do
  let tag := s!"PX6 [{cellLabel cell}] pre-head {describeOriginFailure failure}"
  let script : OriginScript :=
    { OriginScript.forWorkload workload #[] with failBeforeHead := some failure }
  let peer ← startOriginPeer cell.upstream script
  let connectionCount := some 1
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := connectionCount
        upstreamDeadlineAt := deadline? }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error Px6PreHeadObs := do
        let client ← openDownstream cell.downstream server.port "/tokens"
        let mut advanced := true
        match deadline? with
          | some deadline => do
              awaitOriginRequestCount peer 1
              let result ← ProxyPeers.ioAsync (advanceHarnessPast server deadline)
              advanced := result
          | none => pure ()
        let events ← readAllEvents client
        let clockNow ← ProxyPeers.ioAsync server.clockNow
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← client.close catch _ => pure ())
        pure { events := events, advanced := advanced, clockNow := clockNow,
               preFailures := preFailures }
      let result ← runClient action
      let originRequests ← originPeerRequests peer
      let originFrames ← originPeerFrames peer
      let originCloses ← originPeerCloses peer
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let mut ok := ← checkFiniteStatusEvents tag observation.events 502
            let okAttempted ← checkTrue s!"{tag}: upstream request was attempted before the failure"
              (firstRequestMatches originRequests "GET" "/tokens")
            ok := okAttempted && ok
            let clockReached := match deadline? with
              | some deadline => observation.advanced && observation.clockNow >= deadline
              | none => false
            let okSig ← checkFailureSignature tag cell.upstream failure originFrames
              originCloses clockReached
            ok := okSig && ok
            pure (ok, observation.preFailures)
      finishScenario tag cell.downstream
        (match cell.downstream with | .h2 => 1 | .h1 => 0)
        server peer teardown.2 teardown.1

structure Px6PostHeadObs where
  headEvent : Option DownstreamEvent
  token0Event : Option DownstreamEvent
  terminationEvents : Array DownstreamEvent
  terminationError : Option String
  advanced : Bool
  clockNow : Nat
  preFailures : Array String

def px6PostHeadFailure (workload : TokenWorkload) (cell : Cell)
    (failure : OriginFailure) (deadline? : Option Nat := none) : IO Bool := do
  let tag := s!"PX6 [{cellLabel cell}] post-head {describeOriginFailure failure}"
  let tokens := workload.tokens.map fun token =>
    { bytes := token.sse.toUTF8, gate := none }
  let script : OriginScript := {
    status := workload.status, reason := "OK", headers := workload.headers,
    trailers := workload.trailers, tokens := tokens,
    failAfterTokens := some (1, failure) }
  let peer ← startOriginPeer cell.upstream script
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 1
        upstreamDeadlineAt := deadline? }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error Px6PostHeadObs := do
        let client ← openDownstream cell.downstream server.port "/tokens"
        let headEvent ← client.nextEvent
        let token0Event ← client.nextEvent
        let mut advanced := true
        match deadline? with
          | some deadline => do
              awaitOriginSentIndices peer "/tokens" [0]
              let result ← ProxyPeers.ioAsync (advanceHarnessPast server deadline)
              advanced := result
          | none => pure ()
        let (terminationEvents, terminationError) ← collectUntilTerminated client
        let clockNow ← ProxyPeers.ioAsync server.clockNow
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← client.close catch _ => pure ())
        pure { headEvent := headEvent, token0Event := token0Event,
               terminationEvents := terminationEvents,
               terminationError := terminationError,
               advanced := advanced, clockNow := clockNow,
               preFailures := preFailures }
      let result ← runClient action
      let originFrames ← originPeerFrames peer
      let originCloses ← originPeerCloses peer
      let originRequests ← originPeerRequests peer
      let originAccepts ← originPeerAccepts peer
      let teardownOk ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            let _ ← stopServerSafe server
            let _ ← stopOriginPeerSafe peer
            pure false
        | .ok observation => do
            let mut ok := ← checkHeadEvent tag cell.downstream observation.headEvent
              200 (expectedMajor cell.downstream) workload.headers
            let okToken0 ← checkDataEvent s!"{tag}: token 0 delivered before the failure"
              observation.token0Event workload.tokens[0]!.sse.toUTF8
            ok := okToken0 && ok
            let okAborted ← checkTrue s!"{tag}: downstream stream aborted with an error"
              observation.terminationError.isSome
            ok := okAborted && ok
            let okNoSynthetic ← checkTrue s!"{tag}: no synthetic trailers or clean end after the failure"
              (observation.terminationEvents.toList.all fun event =>
                match event with
                | .trailers _ => false
                | .end => false
                | _ => true)
            ok := okNoSynthetic && ok
            let okNoMoreData ← checkBytes s!"{tag}: no extra token bytes after token 0"
              ByteArray.empty (concatData observation.terminationEvents)
            ok := okNoMoreData && ok
            let clockReached := match deadline? with
              | some deadline => observation.advanced && observation.clockNow >= deadline
              | none => false
            let okSig ← checkFailureSignature tag cell.upstream failure originFrames
              originCloses clockReached
            ok := okSig && ok
            let okSingleRequest ← checkEq s!"{tag}: no reuse action after the terminal failure (single upstream request)"
              1 originRequests.size
            ok := okSingleRequest && ok
            let okSingleAccept ← checkEq s!"{tag}: no reuse action after the terminal failure (single upstream accept)"
              1 originAccepts
            ok := okSingleAccept && ok
            finishPostHeadFailure tag cell.downstream cell.upstream failure
              server peer observation.preFailures ok
      let controlOk ← px6FreshValidControl workload cell tag
      pure (teardownOk && controlOk)

structure Px6ReuseObs where
  failEvents : Array DownstreamEvent
  okEvents : Array DownstreamEvent
  acceptsAfterFail : Nat
  acceptsAfterOk : Nat
  preFailures : Array String

def px6PreHeadReuseDrop (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX6 [{cellLabel cell}] pre-head reuse drop"
  let failScript : OriginScript := {
    OriginScript.forWorkload workload #[] with
      failBeforeHead := some (.reset 8) }
  let okScript := OriginScript.forWorkload workload #[]
  let routes : Array OriginRoute := #[
    { path := "/fail", script := failScript },
    { path := "/ok", script := okScript }]
  let peer ← startOriginPeer cell.upstream okScript routes
  let connections := match cell.downstream with
    | .h1 => some 2
    | .h2 => some 1
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := connections
        upstreamReuse := true
        upstreamMaxConnections := 1 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error Px6ReuseObs := do
        let events ← match cell.downstream with
          | .h1 => do
              let first ← H1Client.connect server.port
              H1Client.sendGet first "/fail"
              let failEvents ← readAllEvents (.h1 first)
              (try let _ ← H1Client.close first catch _ => pure ())
              let acceptsAfterFail ← ProxyPeers.ioAsync (originPeerAccepts peer)
              let second ← H1Client.connect server.port
              H1Client.sendGet second "/ok"
              let okEvents ← readAllEvents (.h1 second)
              let acceptsAfterOk ← ProxyPeers.ioAsync (originPeerAccepts peer)
              let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
              (try let _ ← H1Client.close second catch _ => pure ())
              pure (failEvents, okEvents, acceptsAfterFail, acceptsAfterOk, preFailures)
          | .h2 => do
              let client ← H2Client.connect server.port
              H2Client.sendRequest client 1 "/fail"
              let failEvents ← readAllEvents (.h2 client 1)
              let acceptsAfterFail ← ProxyPeers.ioAsync (originPeerAccepts peer)
              H2Client.sendRequest client 3 "/ok"
              let okEvents ← readAllEvents (.h2 client 3)
              let acceptsAfterOk ← ProxyPeers.ioAsync (originPeerAccepts peer)
              let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
              (try let _ ← H2Client.close client catch _ => pure ())
              pure (failEvents, okEvents, acceptsAfterFail, acceptsAfterOk, preFailures)
        let (failEvents, okEvents, acceptsAfterFail, acceptsAfterOk, preFailures) := events
        pure { failEvents := failEvents, okEvents := okEvents,
               acceptsAfterFail := acceptsAfterFail, acceptsAfterOk := acceptsAfterOk,
               preFailures := preFailures }
      let result ← runClient action
      let originRequests ← originPeerRequests peer
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let mut ok := ← checkFiniteStatusEvents s!"{tag} /fail" observation.failEvents 502
            let okFirstAccept ← checkEq s!"{tag}: first upstream connection accepted once"
              1 observation.acceptsAfterFail
            ok := okFirstAccept && ok
            let okControl ← checkControlStream s!"{tag} /ok" cell.downstream
              observation.okEvents workload
            ok := okControl && ok
            let okSecondAccept ← checkEq s!"{tag}: terminal failure drops the shared client so the next request opens a new connection"
              2 observation.acceptsAfterOk
            ok := okSecondAccept && ok
            let methodsPaths := originRequests.map fun request =>
              (request.method, request.path)
            let okRequests ← checkEq s!"{tag}: upstream requests methods and paths exact"
              (#[("GET", "/fail"), ("GET", "/ok")] : Array (String × String)) methodsPaths
            ok := okRequests && ok
            pure (ok, observation.preFailures)
      finishScenario tag cell.downstream
        (match cell.downstream with | .h2 => 1 | .h1 => 0)
        server peer teardown.2 teardown.1

def runPx6 (workload : TokenWorkload) : IO Bool := do
  let mut ok := true
  let deadline := 1_000_000_000
  let failures : Array OriginFailure := #[
    .reset 8, .closeConnection, .goAway 0 none, .withhold]
  for cell in allCells do
    for failure in failures do
      let deadline? := match failure with
        | .withhold => some deadline
        | _ => none
      let preOk ← px6PreHeadFailure workload cell failure deadline?
      let postOk ← px6PostHeadFailure workload cell failure deadline?
      let reuseOk ← px6PreHeadReuseDrop workload cell
      ok := preOk && postOk && reuseOk && ok
  pure ok

/-! ## PX7: request streaming, H1 limits and H2 bodyful gap -/

def bodyBytesForPath (bodies : Array OriginBodyPiece) (path : String) : ByteArray :=
  (bodies.filter fun piece => piece.path == path).foldl
    (fun acc piece => acc ++ piece.bytes) ByteArray.empty

structure Px7BodyObs where
  postEvents : Array DownstreamEvent
  chunkEvents : Array DownstreamEvent
  controlEvents : Array DownstreamEvent
  preFailures : Array String

def px7RequestBodyCell (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX7 [{cellLabel cell}] request body"
  let script := OriginScript.forWorkload workload #[]
  let peer ← startOriginPeer cell.upstream script
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 3 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let fixedBody : ByteArray := "fixed-request-body-bytes".toUTF8
      let chunkA : ByteArray := "chunk-one|".toUTF8
      let chunkB : ByteArray := "chunk-two|".toUTF8
      let chunkC : ByteArray := "chunk-three".toUTF8
      let expectedChunkBody : ByteArray := chunkA ++ chunkB ++ chunkC
      let action : LeanIn.Task.EAsync IO.Error Px7BodyObs := do
        let postClient ← H1Client.connect server.port
        H1Client.sendPost postClient "/post" fixedBody #[("x-request-body", "post")]
        let postEvents ← readAllEvents (.h1 postClient)
        (try let _ ← H1Client.close postClient catch _ => pure ())
        let chunkClient ← H1Client.connect server.port
        H1Client.sendChunkedHead chunkClient .post "/chunked" #[("x-request-body", "chunked")]
        H1Client.sendChunk chunkClient chunkA
        H1Client.sendChunk chunkClient chunkB
        H1Client.sendChunk chunkClient chunkC
        H1Client.sendChunkedEnd chunkClient
        let chunkEvents ← readAllEvents (.h1 chunkClient)
        (try let _ ← H1Client.close chunkClient catch _ => pure ())
        let controlClient ← H1Client.connect server.port
        H1Client.sendGet controlClient "/control" #[("x-request-body", "control")]
        let controlEvents ← readAllEvents (.h1 controlClient)
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← H1Client.close controlClient catch _ => pure ())
        pure { postEvents := postEvents, chunkEvents := chunkEvents,
               controlEvents := controlEvents, preFailures := preFailures }
      let result ← runClient action
      let originRequests ← originPeerRequests peer
      let originBodies ← originPeerBodies peer
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let postHead? : Option DownstreamEvent :=
              if observation.postEvents.size == 0 then none
              else some observation.postEvents[0]!
            let mut ok := ← checkHeadEvent s!"{tag} POST" cell.downstream
              postHead? 200 (expectedMajor cell.downstream) workload.headers
            let okPostBody ← checkBytes s!"{tag} POST: downstream body exact"
              (expectedBody workload.tokens) (concatData observation.postEvents)
            let okPostTail ← checkEventTail s!"{tag} POST"
              (observation.postEvents.extract 1 observation.postEvents.size) workload.trailers
            ok := okPostBody && ok
            ok := okPostTail && ok
            let chunkHead? : Option DownstreamEvent :=
              if observation.chunkEvents.size == 0 then none
              else some observation.chunkEvents[0]!
            let okChunkHead ← checkHeadEvent s!"{tag} chunked" cell.downstream
              chunkHead? 200 (expectedMajor cell.downstream) workload.headers
            let okChunkBody ← checkBytes s!"{tag} chunked: downstream body exact"
              (expectedBody workload.tokens) (concatData observation.chunkEvents)
            let okChunkTail ← checkEventTail s!"{tag} chunked"
              (observation.chunkEvents.extract 1 observation.chunkEvents.size) workload.trailers
            ok := okChunkHead && ok
            ok := okChunkBody && ok
            ok := okChunkTail && ok
            let okControl ← checkControlStream s!"{tag} /control" cell.downstream
              observation.controlEvents workload
            ok := okControl && ok
            let methodsPaths := originRequests.map fun request =>
              (request.method, request.path)
            let okRequests ← checkEq s!"{tag}: upstream methods and paths exact order"
              (#[("POST", "/post"), ("POST", "/chunked"), ("GET", "/control")]
                : Array (String × String)) methodsPaths
            ok := okRequests && ok
            let okPostBytes ← checkBytes s!"{tag}: origin recorded the exact POST body bytes"
              fixedBody (bodyBytesForPath originBodies "/post")
            ok := okPostBytes && ok
            let okChunkBytes ← checkBytes s!"{tag}: origin recorded the exact chunked request body in order"
              expectedChunkBody (bodyBytesForPath originBodies "/chunked")
            ok := okChunkBytes && ok
            let okControlBytes ← checkBytes s!"{tag}: bodyless control recorded no request body"
              ByteArray.empty (bodyBytesForPath originBodies "/control")
            ok := okControlBytes && ok
            pure (ok, observation.preFailures)
      finishScenario tag cell.downstream 0 server peer teardown.2 teardown.1

def px7RequestLimitsCell (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX7 [{cellLabel cell}] H1 RequestLimits"
  let script := OriginScript.forWorkload workload #[]
  let peer ← startOriginPeer cell.upstream script
  let limits : HttpServerLeanin.RequestLimits := { maxBodyBytes := some 4 }
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 2
        requestLimits := limits }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let overBody : ByteArray := "12345".toUTF8
      let underBody : ByteArray := "1234".toUTF8
      let action : LeanIn.Task.EAsync IO.Error Px7BodyObs := do
        let overClient ← H1Client.connect server.port
        H1Client.sendPost overClient "/over" overBody
        let postEvents ← readAllEvents (.h1 overClient)
        (try let _ ← H1Client.close overClient catch _ => pure ())
        let underClient ← H1Client.connect server.port
        H1Client.sendPost underClient "/under" underBody
        let chunkEvents ← readAllEvents (.h1 underClient)
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← H1Client.close underClient catch _ => pure ())
        pure { postEvents := postEvents, chunkEvents := chunkEvents,
               controlEvents := #[], preFailures := preFailures }
      let result ← runClient action
      let originRequests ← originPeerRequests peer
      let originBodies ← originPeerBodies peer
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let okOver ← checkFiniteStatusEvents s!"{tag} over-cap" observation.postEvents 413
            let okOverEmpty ← checkBytes s!"{tag} over-cap: refusal body empty"
              ByteArray.empty (concatData observation.postEvents)
            let underHead? : Option DownstreamEvent :=
              if observation.chunkEvents.size == 0 then none
              else some observation.chunkEvents[0]!
            let okUnderHead ← checkHeadEvent s!"{tag} under-cap" cell.downstream
              underHead? 200 (expectedMajor cell.downstream) workload.headers
            let okUnderBody ← checkBytes s!"{tag} under-cap: downstream body exact"
              (expectedBody workload.tokens) (concatData observation.chunkEvents)
            let okUnderTail ← checkEventTail s!"{tag} under-cap"
              (observation.chunkEvents.extract 1 observation.chunkEvents.size) workload.trailers
            let methodsPaths := originRequests.map fun request =>
              (request.method, request.path)
            let okRequests ← checkEq s!"{tag}: over-cap request never reached the origin; under-cap did"
              (#[("POST", "/under")] : Array (String × String)) methodsPaths
            let okUnderBytes ← checkBytes s!"{tag}: under-cap exact body bytes forwarded"
              underBody (bodyBytesForPath originBodies "/under")
            let okNoOverBytes ← checkBytes s!"{tag}: over-cap recorded no origin body"
              ByteArray.empty (bodyBytesForPath originBodies "/over")
            pure (okOver && okOverEmpty && okUnderHead && okUnderBody && okUnderTail
              && okRequests && okUnderBytes && okNoOverBytes, observation.preFailures)
      finishScenario tag cell.downstream 0 server peer teardown.2 teardown.1

def px7H2BodyfulCell (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX7 [{cellLabel cell}] H2 bodyful request"
  let script := OriginScript.forWorkload workload #[]
  let peer ← startOriginPeer cell.upstream script
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 1 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let requestBody : ByteArray := "h2-request-body-bytes".toUTF8
      let action : LeanIn.Task.EAsync IO.Error Px7BodyObs := do
        let client ← H2Client.connect server.port
        H2Client.sendRequestWithBody client 1 "POST" "/body" requestBody
        let bodyEvents ← readAllEvents (.h2 client 1)
        H2Client.sendRequest client 3 "/control"
        let controlEvents ← readAllEvents (.h2 client 3)
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← H2Client.close client catch _ => pure ())
        pure { postEvents := bodyEvents, chunkEvents := #[],
               controlEvents := controlEvents, preFailures := preFailures }
      let result ← runClient action
      let originRequests ← originPeerRequests peer
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let okBodyful ← checkFiniteStatusEvents s!"{tag} bodyful" observation.postEvents 502
            let okNoUpstream ← checkEq s!"{tag}: only the bodyless control made an upstream request"
              1 originRequests.size
            let okControl ← checkControlStream s!"{tag} /control" cell.downstream
              observation.controlEvents workload
            let okControlRequest ← checkTrue s!"{tag}: bodyless H2 control reaches the origin"
              (firstRequestMatches originRequests "GET" "/control")
            pure (okBodyful && okNoUpstream && okControl && okControlRequest,
              observation.preFailures)
      finishScenario tag cell.downstream 1 server peer teardown.2 teardown.1

def runPx7 (workload : TokenWorkload) : IO Bool := do
  let mut ok := true
  for cell in allCells do
    match cell.downstream with
    | .h1 => do
        let bodyOk ← px7RequestBodyCell workload cell
        let limitsOk ← px7RequestLimitsCell workload cell
        ok := bodyOk && limitsOk && ok
    | .h2 => do
        let bodyfulOk ← px7H2BodyfulCell workload cell
        ok := bodyfulOk && ok
  pure ok

/-! ## PX8: connection reuse and drain on all four cells -/

structure Px8PairObs where
  firstEvents : Array DownstreamEvent
  secondEvents : Array DownstreamEvent
  preFailures : Array String

def px8DownstreamKeepAlive (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX8 [{cellLabel cell}] downstream keep-alive"
  let script := OriginScript.forWorkload workload #[]
  let peer ← startOriginPeer cell.upstream script
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 1 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error Px8PairObs := do
        let (firstEvents, secondEvents, preFailures) ← match cell.downstream with
          | .h1 => do
              let client ← H1Client.connect server.port
              H1Client.sendGet client "/first"
              let firstEvents ← readAllEvents (.h1 client)
              H1Client.sendGet client "/second"
              let secondEvents ← readAllEvents (.h1 client)
              let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
              (try let _ ← H1Client.close client catch _ => pure ())
              pure (firstEvents, secondEvents, preFailures)
          | .h2 => do
              let client ← H2Client.connect server.port
              H2Client.sendRequest client 1 "/first"
              let firstEvents ← readAllEvents (.h2 client 1)
              H2Client.sendRequest client 3 "/second"
              let secondEvents ← readAllEvents (.h2 client 3)
              let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
              (try let _ ← H2Client.close client catch _ => pure ())
              pure (firstEvents, secondEvents, preFailures)
        pure { firstEvents := firstEvents, secondEvents := secondEvents,
               preFailures := preFailures }
      let result ← runClient action
      let originRequests ← originPeerRequests peer
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let okFirst ← checkControlStream s!"{tag} first" cell.downstream
              observation.firstEvents workload
            let okSecond ← checkControlStream s!"{tag} second" cell.downstream
              observation.secondEvents workload
            let methodsPaths := originRequests.map fun request =>
              (request.method, request.path)
            let okRequests ← checkEq s!"{tag}: two upstream requests in order"
              (#[("GET", "/first"), ("GET", "/second")] : Array (String × String)) methodsPaths
            pure (okFirst && okSecond && okRequests, observation.preFailures)
      finishScenario tag cell.downstream
        (match cell.downstream with | .h2 => 1 | .h1 => 0)
        server peer teardown.2 teardown.1

structure Px8ReuseObs where
  firstEvents : Array DownstreamEvent
  secondEvents : Array DownstreamEvent
  preFailures : Array String

def px8UpstreamReuse (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX8 [{cellLabel cell}] upstream reuse"
  let script := OriginScript.forWorkload workload #[]
  let peer ← startOriginPeer cell.upstream script
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 1
        upstreamReuse := true
        upstreamMaxConnections := 1 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error Px8ReuseObs := do
        let (firstEvents, secondEvents, preFailures) ← match cell.downstream with
          | .h1 => do
              let client ← H1Client.connect server.port
              H1Client.sendGet client "/first"
              let firstEvents ← readAllEvents (.h1 client)
              H1Client.sendGet client "/second"
              let secondEvents ← readAllEvents (.h1 client)
              let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
              (try let _ ← H1Client.close client catch _ => pure ())
              pure (firstEvents, secondEvents, preFailures)
          | .h2 => do
              let client ← H2Client.connect server.port
              H2Client.sendRequest client 1 "/first"
              let firstEvents ← readAllEvents (.h2 client 1)
              H2Client.sendRequest client 3 "/second"
              let secondEvents ← readAllEvents (.h2 client 3)
              let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
              (try let _ ← H2Client.close client catch _ => pure ())
              pure (firstEvents, secondEvents, preFailures)
        pure { firstEvents := firstEvents, secondEvents := secondEvents,
               preFailures := preFailures }
      let result ← runClient action
      let accepts ← originPeerAccepts peer
      let originRequests ← originPeerRequests peer
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let okFirst ← checkControlStream s!"{tag} first" cell.downstream
              observation.firstEvents workload
            let okSecond ← checkControlStream s!"{tag} second" cell.downstream
              observation.secondEvents workload
            let okAccepts ← checkEq s!"{tag}: one upstream connection serves both requests"
              1 accepts
            let methodsPaths := originRequests.map fun request =>
              (request.method, request.path)
            let okRequests ← checkEq s!"{tag}: two upstream requests in order"
              (#[("GET", "/first"), ("GET", "/second")] : Array (String × String)) methodsPaths
            pure (okFirst && okSecond && okAccepts && okRequests, observation.preFailures)
      finishScenario tag cell.downstream
        (match cell.downstream with | .h2 => 1 | .h1 => 0)
        server peer teardown.2 teardown.1

structure Px8CancelReuseObs where
  headEvent : Option DownstreamEvent
  token0Event : Option DownstreamEvent
  tokensAfterCancel : Array OriginTokenSent
  originFrames : Array OriginFrame
  originCloses : Nat
  downstreamFrames : Array Http.H2.Codec.Frame
  nextEvents : Array DownstreamEvent
  acceptsAfterCancel : Nat
  acceptsAfterNext : Nat
  preFailures : Array String

def px8CancelReuse (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX8 [{cellLabel cell}] cancel with upstream reuse"
  let g1 ← Latch.new
  let g2 ← Latch.new
  let g3 ← Latch.new
  let gates : Array Latch := #[g1, g2, g3]
  let cancelScript := expectedCancelScript workload gates
  let nextScript := OriginScript.forWorkload workload #[]
  let routes : Array OriginRoute := #[
    { path := "/cancel", script := cancelScript },
    { path := "/next", script := nextScript }]
  let peer ← startOriginPeer cell.upstream nextScript routes
  let connections := match cell.downstream with
    | .h1 => some 2
    | .h2 => some 1
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := connections
        upstreamReuse := true
        upstreamMaxConnections := 1 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error Px8CancelReuseObs := do
        let client ← openDownstream cell.downstream server.port "/cancel"
        let headEvent ← client.nextEvent
        let token0Event ← client.nextEvent
        match client with
        | .h1 h1 => H1Client.close h1
        | .h2 h2 streamId =>
            H2Client.rstStream h2 streamId 8
            H2Client.pingBarrier h2
        awaitOriginCancelPropagation peer cell.upstream
        releaseGate gates 0
        let tokensAfterCancel ← ProxyPeers.ioAsync (originPeerSent peer)
        let originFrames ← ProxyPeers.ioAsync (originPeerFrames peer)
        let originCloses ← ProxyPeers.ioAsync (originPeerCloses peer)
        let acceptsAfterCancel ← ProxyPeers.ioAsync (originPeerAccepts peer)
        let downstreamFrames ← match client with
          | .h1 _ => pure #[]
          | .h2 h2 _ => H2Client.framesSnapshot h2
        let (nextEvents, acceptsAfterNext) ← match cell.downstream, client with
          | .h1, _ => do
              let nextClient ← H1Client.connect server.port
              H1Client.sendGet nextClient "/next"
              let events ← readAllEvents (.h1 nextClient)
              let accepts ← ProxyPeers.ioAsync (originPeerAccepts peer)
              (try let _ ← H1Client.close nextClient catch _ => pure ())
              pure (events, accepts)
          | .h2, .h2 h2 _ => do
              H2Client.sendRequest h2 3 "/next"
              let events ← readAllEvents (.h2 h2 3)
              let accepts ← ProxyPeers.ioAsync (originPeerAccepts peer)
              pure (events, accepts)
          | .h2, _ => throw (.userError "the downstream client was not HTTP/2")
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try match client with
          | .h1 h1 => H1Client.close h1
          | .h2 h2 _ => H2Client.close h2
         catch _ => pure ())
        pure { headEvent := headEvent, token0Event := token0Event,
               tokensAfterCancel := tokensAfterCancel, originFrames := originFrames,
               originCloses := originCloses, downstreamFrames := downstreamFrames,
               nextEvents := nextEvents, acceptsAfterCancel := acceptsAfterCancel,
               acceptsAfterNext := acceptsAfterNext, preFailures := preFailures }
      let result ← runClient action
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let mut ok := ← checkHeadEvent tag cell.downstream observation.headEvent
              200 (expectedMajor cell.downstream) workload.headers
            let okToken0 ← checkDataEvent s!"{tag}: token 0 delivered before cancel"
              observation.token0Event workload.tokens[0]!.sse.toUTF8
            ok := okToken0 && ok
            let okTokens ← checkEq s!"{tag}: origin sent only token 0 after cancel"
              ([0] : List Nat) (sentIndicesFor observation.tokensAfterCancel "/cancel")
            ok := okTokens && ok
            let okNext ← checkControlStream s!"{tag} /next" cell.downstream
              observation.nextEvents workload
            ok := okNext && ok
            let okCancelSig ← match cell.upstream with
              | .h1 => do
                  let okClose ← checkTrue s!"{tag}: H1 abandon closed the upstream connection"
                    (observation.originCloses >= 1)
                  let okNew ← checkEq s!"{tag}: H1 abandon drops the upstream connection so the next request opens a new one"
                    2 observation.acceptsAfterNext
                  pure (okClose && okNew)
              | .h2 => do
                  let cancelStream? := h2ClientStreamForPath observation.originFrames "/cancel"
                  let okStream ← match cancelStream? with
                    | some streamId => do
                        let rstCount := (observation.originFrames.filter fun frame =>
                            frame.direction == "client" && frame.kind == "RST_STREAM"
                              && frame.streamId == streamId).size
                        let okRst ← checkTrue s!"{tag}: H2 cancel is stream-scoped with RST_STREAM"
                          (rstCount >= 1)
                        let okNoEnd ← checkEq s!"{tag}: origin sent no stream-ending frame for the cancelled stream"
                          0 (originServerEndingFrames observation.originFrames streamId).size
                        pure (okRst && okNoEnd)
                    | none => do
                        fail s!"{tag}: H2 cancel is stream-scoped with RST_STREAM" "no HEADERS frame was recorded for /cancel"
                  let okSame ← checkEq s!"{tag}: H2 cancel retains the upstream connection for the next stream"
                    1 observation.acceptsAfterNext
                  let okAcceptStable ← checkEq s!"{tag}: H2 cancel leaves the upstream accept count unchanged"
                    observation.acceptsAfterCancel observation.acceptsAfterNext
                  pure (okStream && okSame && okAcceptStable)
            ok := okCancelSig && ok
            let okDownstream ← match cell.downstream with
              | .h1 => pass s!"{tag}: HTTP/1.1 downstream abandoned by socket close"
              | .h2 => do
                  let endCount := (endingFrames observation.downstreamFrames 1).size
                  checkEq s!"{tag}: downstream received no trailers or end after cancel" 0 endCount
            ok := okDownstream && ok
            pure (ok, observation.preFailures)
      finishScenario tag cell.downstream
        (match cell.downstream with | .h2 => 1 | .h1 => 0)
        server peer teardown.2 teardown.1

structure Px8DrainObs where
  firstEvents : Array DownstreamEvent
  dropEvents : Array DownstreamEvent
  nextEvents : Array DownstreamEvent
  acceptsAtFirst : Nat
  acceptsAtDrop : Nat
  acceptsAtNext : Nat
  originFrames : Array OriginFrame
  originCloses : Nat
  tokensDrop : Array OriginTokenSent
  preFailures : Array String

def px8GoAwayDrain (workload : TokenWorkload) (cell : Cell) : IO Bool := do
  let tag := s!"PX8 [{cellLabel cell}] GOAWAY/close drain"
  let okScript := OriginScript.forWorkload workload #[]
  let dropScript : OriginScript := {
    OriginScript.forWorkload workload #[] with
      failBeforeHead := some (.goAway 0 none) }
  let nextScript := OriginScript.forWorkload workload #[]
  let routes : Array OriginRoute := #[
    { path := "/drop", script := dropScript },
    { path := "/next", script := nextScript }]
  let peer ← startOriginPeer cell.upstream okScript routes
  let connections := match cell.downstream with
    | .h1 => some 3
    | .h2 => some 1
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := cell.downstream
        upstream := cell.upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := connections
        upstreamReuse := true
        upstreamMaxConnections := 1 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let action : LeanIn.Task.EAsync IO.Error Px8DrainObs := do
        let (firstEvents, dropEvents, nextEvents, a1, a2, a3) ← match cell.downstream with
          | .h1 => do
              let c1 ← H1Client.connect server.port
              H1Client.sendGet c1 "/first"
              let firstEvents ← readAllEvents (.h1 c1)
              (try let _ ← H1Client.close c1 catch _ => pure ())
              let a1 ← ProxyPeers.ioAsync (originPeerAccepts peer)
              let c2 ← H1Client.connect server.port
              H1Client.sendGet c2 "/drop"
              let dropEvents ← readAllEvents (.h1 c2)
              (try let _ ← H1Client.close c2 catch _ => pure ())
              let a2 ← ProxyPeers.ioAsync (originPeerAccepts peer)
              let c3 ← H1Client.connect server.port
              H1Client.sendGet c3 "/next"
              let nextEvents ← readAllEvents (.h1 c3)
              let a3 ← ProxyPeers.ioAsync (originPeerAccepts peer)
              (try let _ ← H1Client.close c3 catch _ => pure ())
              pure (firstEvents, dropEvents, nextEvents, a1, a2, a3)
          | .h2 => do
              let client ← H2Client.connect server.port
              H2Client.sendRequest client 1 "/first"
              let firstEvents ← readAllEvents (.h2 client 1)
              let a1 ← ProxyPeers.ioAsync (originPeerAccepts peer)
              H2Client.sendRequest client 3 "/drop"
              let dropEvents ← readAllEvents (.h2 client 3)
              let a2 ← ProxyPeers.ioAsync (originPeerAccepts peer)
              H2Client.sendRequest client 5 "/next"
              let nextEvents ← readAllEvents (.h2 client 5)
              let a3 ← ProxyPeers.ioAsync (originPeerAccepts peer)
              (try let _ ← H2Client.close client catch _ => pure ())
              pure (firstEvents, dropEvents, nextEvents, a1, a2, a3)
        let originFrames ← ProxyPeers.ioAsync (originPeerFrames peer)
        let originCloses ← ProxyPeers.ioAsync (originPeerCloses peer)
        let tokensDrop ← ProxyPeers.ioAsync (originPeerSent peer)
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        pure { firstEvents := firstEvents, dropEvents := dropEvents,
               nextEvents := nextEvents, acceptsAtFirst := a1, acceptsAtDrop := a2,
               acceptsAtNext := a3, originFrames := originFrames,
               originCloses := originCloses, tokensDrop := tokensDrop,
               preFailures := preFailures }
      let result ← runClient action
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let okFirst ← checkControlStream s!"{tag} /first" cell.downstream
              observation.firstEvents workload
            let okDrop ← checkFiniteStatusEvents s!"{tag} /drop" observation.dropEvents 502
            let okNext ← checkControlStream s!"{tag} /next" cell.downstream
              observation.nextEvents workload
            let okAccepts ← checkEq s!"{tag}: completed stream uses one upstream connection; drop drains it; next opens a second"
              (#[1, 1, 2] : Array Nat)
              #[observation.acceptsAtFirst, observation.acceptsAtDrop, observation.acceptsAtNext]
            let okTokens ← checkEq s!"{tag}: no tokens were sent for the pre-head GOAWAY/close request"
              ([] : List Nat) (sentIndicesFor observation.tokensDrop "/drop")
            let okSig ← checkFailureSignature s!"{tag} /drop" cell.upstream
              (.goAway 0 none) observation.originFrames observation.originCloses
            pure (okFirst && okDrop && okNext && okAccepts && okTokens && okSig,
              observation.preFailures)
      finishScenario tag cell.downstream
        (match cell.downstream with | .h2 => 1 | .h1 => 0)
        server peer teardown.2 teardown.1

def runPx8 (workload : TokenWorkload) : IO Bool := do
  let mut ok := true
  for cell in allCells do
    let keepAliveOk ← px8DownstreamKeepAlive workload cell
    let reuseOk ← px8UpstreamReuse workload cell
    let cancelOk ← px8CancelReuse workload cell
    let drainOk ← px8GoAwayDrain workload cell
    ok := keepAliveOk && reuseOk && cancelOk && drainOk && ok
  pure ok

/-! ## PX9: live H2 request-body streaming, duplex head pass-through and reset scoping -/

def originPeerAwaitFirstBody (peer : OriginPeer) : LeanIn.Task.EAsync IO.Error Unit := do
  let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
  match peer with
  | .h1 p => do
      ProxyPeers.ioAsync (Latch.attachPush p.shared.bodyObserved push)
      Latch.await p.shared.bodyObserved
  | .h2 p => do
      ProxyPeers.ioAsync (Latch.attachPush p.shared.bodyObserved push)
      Latch.await p.shared.bodyObserved

def bodyPiecesForPath (pieces : Array OriginBodyPiece) (path : String) :
    Array OriginBodyPiece :=
  pieces.filter fun piece => piece.path == path

def concatBodyPieces (pieces : Array OriginBodyPiece) : ByteArray :=
  pieces.foldl (fun acc piece => acc ++ piece.bytes) ByteArray.empty

def originConnectionForPath? (requests : Array OriginRequest) (path : String) :
    Option Nat :=
  match requests.find? fun request => request.path == path with
  | some request => some request.connection
  | none => none

def allPiecesOpen (pieces : Array OriginBodyPiece) : Bool :=
  pieces.toList.all fun piece => !piece.endStream

def oneFinalEnd (pieces : Array OriginBodyPiece) : Bool :=
  if pieces.size == 0 then false
  else
    let last := pieces[pieces.size - 1]!
    last.endStream
      && (pieces.extract 0 (pieces.size - 1)).toList.all fun piece => !piece.endStream

def checkBodyPieces (label : String) (expected : ByteArray)
    (pieces : Array OriginBodyPiece) : IO Bool := do
  let okBytes ← checkBytes s!"{label}: ordered body bytes exact"
    expected (concatBodyPieces pieces)
  let okEnd ← checkTrue s!"{label}: exactly one final endStream piece"
    (oneFinalEnd pieces)
  pure (okBytes && okEnd)

structure Px9BodyfulObs where
  prefixPieces : Array OriginBodyPiece
  streamEvents : Array DownstreamEvent
  controlEvents : Array DownstreamEvent
  preFailures : Array String

def px9BodyfulH2ToH1 (workload : TokenWorkload) : IO Bool := do
  let tag := "PX9 [h2->h1] bodyful streaming"
  let script := { OriginScript.forWorkload workload #[] with incrementalRequestBody := true }
  let peer ← startOriginPeer .h1 script
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := .h2
        upstream := .h1
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 1
        h2OwnerLaneHandler := true }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let pieceA : ByteArray := "live-alpha-".toUTF8
      let pieceB : ByteArray := "live-bravo".toUTF8
      let action : LeanIn.Task.EAsync IO.Error Px9BodyfulObs := do
        let client ← H2Client.connect server.port
        H2Client.sendRequestWith client 1 "POST" "/stream"
          #[("x-proxy-forward-body", "h2")] (endStream := false)
        H2Client.sendData client 1 pieceA false
        originPeerAwaitFirstBody peer
        let prefixPieces ← ProxyPeers.ioAsync (originPeerBodies peer)
        H2Client.sendData client 1 pieceB true
        let streamEvents ← readAllEvents (.h2 client 1)
        H2Client.sendRequest client 3 "/control"
        let controlEvents ← readAllEvents (.h2 client 3)
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← H2Client.close client catch _ => pure ())
        pure { prefixPieces := prefixPieces, streamEvents := streamEvents,
               controlEvents := controlEvents, preFailures := preFailures }
      let result ← runClient action
      let originBodies ← originPeerBodies peer
      let originRequests ← originPeerRequests peer
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let mut ok := true
            let prefixStream := bodyPiecesForPath observation.prefixPieces "/stream"
            let okPrefixBytes ← checkBytes s!"{tag}: origin observed piece A before downstream END_STREAM"
              pieceA (concatBodyPieces prefixStream)
            let okPrefixOpen ← checkTrue s!"{tag}: prefix piece is not end of stream"
              (prefixStream.size > 0 && allPiecesOpen prefixStream)
            ok := okPrefixBytes && okPrefixOpen && ok
            let headEvent? : Option DownstreamEvent :=
              if observation.streamEvents.size == 0 then none
              else some observation.streamEvents[0]!
            let okHead ← checkHeadEvent s!"{tag}" .h2 headEvent? 200 2 workload.headers
            let okBody ← checkBytes s!"{tag}: downstream response body exact"
              (expectedBody workload.tokens) (concatData observation.streamEvents)
            let okTail ← checkEventTail s!"{tag}"
              (observation.streamEvents.extract 1 observation.streamEvents.size)
              workload.trailers
            ok := okHead && okBody && okTail && ok
            let finalStream := bodyPiecesForPath originBodies "/stream"
            let okFinal ← checkBodyPieces s!"{tag}: final origin request body" (pieceA ++ pieceB)
              finalStream
            let okTerminalEmpty ← checkTrue
              s!"{tag}: HTTP/1.1 chunked request terminates with an empty endStream piece"
              (finalStream.size > 0 && finalStream[finalStream.size - 1]!.bytes.isEmpty)
            ok := okFinal && okTerminalEmpty && ok
            let okControl ← checkControlStream s!"{tag} bodyless control" .h2
              observation.controlEvents workload
            ok := okControl && ok
            let methodsPaths := originRequests.map fun request =>
              (request.method, request.path)
            let okRequests ← checkEq s!"{tag}: upstream methods and paths exact order"
              (#[("POST", "/stream"), ("GET", "/control")] : Array (String × String)) methodsPaths
            let okControlBody ← checkTrue s!"{tag}: bodyless control forwarded no request body"
              ((bodyPiecesForPath originBodies "/control").isEmpty)
            ok := okRequests && okControlBody && ok
            pure (ok, observation.preFailures)
      finishScenario tag .h2 1 server peer teardown.2 teardown.1

structure Px9DuplexObs where
  prefixPieces : Array OriginBodyPiece
  headEvent : Option DownstreamEvent
  token0Event : Option DownstreamEvent
  piecesWhileOpen : Array OriginBodyPiece
  restEvents : Array DownstreamEvent
  controlEvents : Array DownstreamEvent
  preFailures : Array String

def px9DuplexH2ToH2 (workload : TokenWorkload) : IO Bool := do
  let tag := "PX9 [h2->h2] streaming head pass-through with open request body"
  let gates ← workload.tokens.mapM (fun _ => Latch.new)
  let gateOpts : Array (Option Latch) := gates.map fun gate => some gate
  let duplexScript := {
    OriginScript.forWorkload workload gateOpts with
      endAfterRequestBody := true }
  let controlScript := OriginScript.forWorkload workload #[]
  let routes : Array OriginRoute := #[
    { path := "/control", script := controlScript }]
  let peer ← startOriginPeer .h2 duplexScript routes
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := .h2
        upstream := .h2
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 1
        h2OwnerLaneHandler := true }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let piece1 : ByteArray := "duplex-one-".toUTF8
      let piece2 : ByteArray := "duplex-two".toUTF8
      let action : LeanIn.Task.EAsync IO.Error Px9DuplexObs := do
        let client ← H2Client.connect server.port
        H2Client.sendRequestWith client 1 "POST" "/duplex"
          #[("x-proxy-forward-body", "h2")] (endStream := false)
        H2Client.sendData client 1 piece1 false
        originPeerAwaitFirstBody peer
        let prefixPieces ← ProxyPeers.ioAsync (originPeerBodies peer)
        releaseGate gates 0
        let headEvent ← H2Client.nextEventFor client 1
        let token0Event ← H2Client.nextEventFor client 1
        let piecesWhileOpen ← ProxyPeers.ioAsync (originPeerBodies peer)
        H2Client.sendData client 1 piece2 true
        for index in [1, 2, 3] do
          releaseGate gates index
        let restEvents ← readAllEvents (.h2 client 1)
        H2Client.sendRequest client 3 "/control"
        let controlEvents ← readAllEvents (.h2 client 3)
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← H2Client.close client catch _ => pure ())
        pure { prefixPieces := prefixPieces, headEvent := headEvent, token0Event := token0Event,
               piecesWhileOpen := piecesWhileOpen, restEvents := restEvents,
               controlEvents := controlEvents, preFailures := preFailures }
      let result ← runClient action
      let originBodies ← originPeerBodies peer
      let originRequests ← originPeerRequests peer
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let mut ok := true
            let prefixDuplex := bodyPiecesForPath observation.prefixPieces "/duplex"
            let okPrefix ← checkBytes
              s!"{tag}: origin observed only piece 1 while gated"
              piece1 (concatBodyPieces prefixDuplex)
            let okPrefixOpen ← checkTrue s!"{tag}: prefix piece 1 has no endStream"
              (prefixDuplex.size > 0 && allPiecesOpen prefixDuplex)
            ok := okPrefix && okPrefixOpen && ok
            let okHead ← checkHeadEvent s!"{tag}: upstream head passed through while request open"
              .h2 observation.headEvent 200 2 workload.headers
            let okToken0 ← checkDataEvent
              s!"{tag}: token 0 passed through before downstream END_STREAM"
              observation.token0Event workload.tokens[0]!.sse.toUTF8
            ok := okHead && okToken0 && ok
            let stillOpen := bodyPiecesForPath observation.piecesWhileOpen "/duplex"
            let okStillOnlyPiece1 ← checkBytes
              s!"{tag}: piece 2 not yet forwarded while downstream request is open"
              piece1 (concatBodyPieces stillOpen)
            let okStillOpen ← checkTrue s!"{tag}: request stream still has no endStream before release"
              (stillOpen.size > 0 && allPiecesOpen stillOpen)
            ok := okStillOnlyPiece1 && okStillOpen && ok
            let fullEvents : Array (Option DownstreamEvent) :=
              #[observation.headEvent, observation.token0Event] ++
                observation.restEvents.map (fun event => some event)
            let fullData := fullEvents.foldl (fun acc event? =>
              match event? with
              | some (.data bytes) => acc ++ bytes
              | _ => acc) ByteArray.empty
            let okBody ← checkBytes s!"{tag}: downstream body bytes exact"
              (expectedBody workload.tokens) fullData
            let okTail ← checkEventTail s!"{tag}: remaining events"
              observation.restEvents workload.trailers
            ok := okBody && okTail && ok
            let finalDuplex := bodyPiecesForPath originBodies "/duplex"
            let finalBytes := finalDuplex.map fun piece => piece.bytes
            let okPieces ← checkEq s!"{tag}: origin request body pieces exact order"
              (#[piece1, piece2, ByteArray.empty] : Array ByteArray) finalBytes
            let okEndFlags ← checkEq s!"{tag}: only the final empty request piece ends the stream"
              (#[false, false, true] : Array Bool)
              (finalDuplex.map fun piece => piece.endStream)
            ok := okPieces && okEndFlags && ok
            let okControl ← checkControlStream s!"{tag} bodyless control" .h2
              observation.controlEvents workload
            let okControlBody ← checkTrue s!"{tag}: bodyless control forwarded no request body"
              ((bodyPiecesForPath originBodies "/control").isEmpty)
            let methodsPaths := originRequests.map fun request =>
              (request.method, request.path)
            let okRequests ← checkEq s!"{tag}: upstream methods and paths exact order"
              (#[("POST", "/duplex"), ("GET", "/control")] : Array (String × String)) methodsPaths
            ok := okControl && okControlBody && okRequests && ok
            pure (ok, observation.preFailures)
      finishScenario tag .h2 1 server peer teardown.2 teardown.1

structure Px9GapObs where
  gapEvents : Array DownstreamEvent
  controlEvents : Array DownstreamEvent
  preFailures : Array String

def px9DefaultGap (workload : TokenWorkload) (upstream : UpstreamProtocol) : IO Bool := do
  let upstreamTag := match upstream with | .h1 => "h1" | .h2 => "h2"
  let tag := s!"PX9 [h2->{upstreamTag}] default-gap control"
  let script := OriginScript.forWorkload workload #[]
  let peer ← startOriginPeer upstream script
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := .h2
        upstream := upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 1 }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let body : ByteArray := "default-gap-body".toUTF8
      let action : LeanIn.Task.EAsync IO.Error Px9GapObs := do
        let client ← H2Client.connect server.port
        H2Client.sendRequestWithBody client 1 "POST" "/gap" body
          #[("x-proxy-forward-body", "h2")]
        let gapEvents ← readAllEvents (.h2 client 1)
        H2Client.sendRequest client 3 "/control"
        let controlEvents ← readAllEvents (.h2 client 3)
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← H2Client.close client catch _ => pure ())
        pure { gapEvents := gapEvents, controlEvents := controlEvents,
               preFailures := preFailures }
      let result ← runClient action
      let originRequests ← originPeerRequests peer
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let okGap ← checkFiniteStatusEvents s!"{tag} headed bodyful" observation.gapEvents 502
            let okControl ← checkControlStream s!"{tag} bodyless control" .h2
              observation.controlEvents workload
            let methodsPaths := originRequests.map fun request =>
              (request.method, request.path)
            let okRequests ← checkEq s!"{tag}: only the bodyless control reached the origin"
              (#[("GET", "/control")] : Array (String × String)) methodsPaths
            pure (okGap && okControl && okRequests, observation.preFailures)
      finishScenario tag .h2 1 server peer teardown.2 teardown.1

structure Px9ResetObs where
  resetHead : Option DownstreamEvent
  siblingEvents : Array DownstreamEvent
  controlEvents : Array DownstreamEvent
  resetPiecesBefore : Array OriginBodyPiece
  closesAfterReset : Nat
  downstreamFrames : Array Http.H2.Codec.Frame
  preFailures : Array String

def px9Reset (workload : TokenWorkload) (upstream : UpstreamProtocol) : IO Bool := do
  let upstreamTag := match upstream with | .h1 => "h1" | .h2 => "h2"
  let tag := s!"PX9 [h2->{upstreamTag}] downstream reset mid-body scoping"
  let resetGate ← Latch.new
  let resetScript := {
    OriginScript.forWorkload workload #[some resetGate] with
      incrementalRequestBody := true
      endAfterRequestBody := true }
  let siblingScript := {
    OriginScript.forWorkload workload #[] with
      incrementalRequestBody := true
      endAfterRequestBody := true }
  let controlScript := {
    OriginScript.forWorkload workload #[] with
      incrementalRequestBody := true
      endAfterRequestBody := true }
  let routes : Array OriginRoute := #[
    { path := "/sibling", script := siblingScript },
    { path := "/control", script := controlScript }]
  let peer ← startOriginPeer upstream resetScript routes
  match ← (try
      (Except.ok <$> startProxyServer {
        downstream := .h2
        upstream := upstream
        upstreamPort := originPeerPort peer
        trailers := workload.trailers
        connections := some 1
        h2OwnerLaneHandler := true }) catch error =>
      pure (.error error : Except IO.Error ProxyServer)) with
  | .error error => do
      let _ ← fail tag s!"server start failed: {toString error}"
      let _ ← stopOriginPeerSafe peer
      pure false
  | .ok server => do
      let resetPiece : ByteArray := "reset-body-".toUTF8
      let siblingPiece : ByteArray := "sibling-full-body".toUTF8
      let action : LeanIn.Task.EAsync IO.Error Px9ResetObs := do
        let client ← H2Client.connect server.port
        H2Client.sendRequestWith client 1 "POST" "/reset"
          #[("x-proxy-forward-body", "h2")] (endStream := false)
        H2Client.sendData client 1 resetPiece false
        originPeerAwaitFirstBody peer
        let resetPiecesBefore ← ProxyPeers.ioAsync (originPeerBodies peer)
        let resetHead : Option DownstreamEvent ←
          match upstream with
          | .h1 => pure none
          | .h2 => H2Client.nextEventFor client 1
        H2Client.rstStream client 1 8
        H2Client.pingBarrier client
        awaitOriginCancelPropagation peer upstream
        let closesAfterReset ← ProxyPeers.ioAsync (originPeerCloses peer)
        H2Client.sendRequestWith client 3 "POST" "/sibling"
          #[("x-proxy-forward-body", "h2")] (endStream := false)
        H2Client.sendData client 3 siblingPiece true
        let siblingEvents ← readAllEvents (.h2 client 3)
        H2Client.sendRequest client 5 "/control"
        let controlEvents ← readAllEvents (.h2 client 5)
        let downstreamFrames ← H2Client.framesSnapshot client
        let preFailures ← ProxyPeers.ioAsync (server.failureTexts)
        (try let _ ← H2Client.close client catch _ => pure ())
        pure { resetHead := resetHead, siblingEvents := siblingEvents,
               controlEvents := controlEvents, resetPiecesBefore := resetPiecesBefore,
               closesAfterReset := closesAfterReset,
               downstreamFrames := downstreamFrames, preFailures := preFailures }
      let result ← runClient action
      let originBodies ← originPeerBodies peer
      let originFrames ← originPeerFrames peer
      let originRequests ← originPeerRequests peer
      let teardown ← match result with
        | .error error => do
            let _ ← fail s!"{tag}: scenario interaction"
              s!"the client action failed: {toString error}"
            pure (false, (#[] : Array String))
        | .ok observation => do
            let mut ok := true
            match upstream with
            | .h2 =>
                let okHead ← checkHeadEvent s!"{tag}: committed head before reset" .h2
                  observation.resetHead 200 2 workload.headers
                ok := okHead && ok
            | .h1 =>
                ok := (← checkNoneEvent s!"{tag}: no committed head before write-first reset"
                  observation.resetHead) && ok
            let prefixReset := bodyPiecesForPath observation.resetPiecesBefore "/reset"
            let okPrefix ← checkBytes s!"{tag}: upstream observed only piece 1 before reset"
              resetPiece (concatBodyPieces prefixReset)
            let okPrefixOpen ← checkTrue s!"{tag}: reset stream body was still open"
              (prefixReset.size > 0 && allPiecesOpen prefixReset)
            ok := okPrefix && okPrefixOpen && ok
            let finalReset := bodyPiecesForPath originBodies "/reset"
            let okResetBytes ← checkBytes s!"{tag}: reset stream never forwarded the rest"
              resetPiece (concatBodyPieces finalReset)
            let okResetOpen ← checkTrue s!"{tag}: reset stream final piece has no endStream"
              (finalReset.size > 0 && allPiecesOpen finalReset)
            ok := okResetBytes && okResetOpen && ok
            let siblingPieces := bodyPiecesForPath originBodies "/sibling"
            let okSiblingBody ← checkBodyPieces s!"{tag}: sibling request body exact"
              siblingPiece siblingPieces
            let okSibling ← checkControlStream s!"{tag} sibling" .h2
              observation.siblingEvents workload
            let okControl ← checkControlStream s!"{tag} bodyless control" .h2
              observation.controlEvents workload
            ok := okSiblingBody && okSibling && okControl && ok
            match upstream with
            | .h2 =>
                match originConnectionForPath? originRequests "/reset",
                    originConnectionForPath? originRequests "/sibling" with
                | some resetConn, some siblingConn => do
                    let resetFrames := originFrames.filter fun frame =>
                      frame.connection == resetConn
                    let siblingFrames := originFrames.filter fun frame =>
                      frame.connection == siblingConn
                    let resetStream? := h2ClientStreamForPath resetFrames "/reset"
                    match resetStream? with
                    | some resetStreamId => do
                        let clientRsts := resetFrames.filter fun frame =>
                          frame.direction == "client" && frame.kind == "RST_STREAM"
                        let okRstTarget ← checkTrue
                          s!"{tag}: upstream saw RST_STREAM on the reset stream"
                          (clientRsts.any fun frame => frame.streamId == resetStreamId)
                        let okRstOnly ← checkTrue
                          s!"{tag}: RST_STREAM cancelled only the reset stream"
                          (clientRsts.toList.all fun frame => frame.streamId == resetStreamId)
                        let okNoEnd ← checkEq
                          s!"{tag}: reset stream had no server end frame"
                          0 (originServerEndingFrames resetFrames resetStreamId).size
                        ok := okRstTarget && okRstOnly && okNoEnd && ok
                    | none =>
                        ok := (← fail s!"{tag}: upstream saw RST_STREAM on the reset stream"
                          "no HEADERS frame was recorded for /reset") && ok
                    let siblingStream? := h2ClientStreamForPath siblingFrames "/sibling"
                    let okSiblingEnd ← match siblingStream? with
                      | some siblingStreamId =>
                          checkTrue s!"{tag}: sibling upstream stream completed with its end frame"
                            ((originServerEndingFrames siblingFrames siblingStreamId).size >= 1)
                      | none => fail s!"{tag}: sibling upstream stream completed with its end frame" "no HEADERS frame was recorded for /sibling"
                    ok := okSiblingEnd && ok
                | _, _ =>
                    ok := (← fail s!"{tag}: reset and sibling origin connections recorded"
                      "no origin request was recorded for /reset or /sibling") && ok
            | .h1 =>
                ok := (← checkTrue s!"{tag}: H1 upstream connection cancelled on reset"
                  (observation.closesAfterReset >= 1)) && ok
            let okDownstream ← checkEq
              s!"{tag}: downstream reset stream received no trailers or end"
              0 (endingFrames observation.downstreamFrames 1).size
            ok := okDownstream && ok
            pure (ok, observation.preFailures)
      finishScenario tag .h2 1 server peer teardown.2 teardown.1

def runPx9 (workload : TokenWorkload) : IO Bool := do
  let mut ok := true
  ok := (← px9BodyfulH2ToH1 workload) && ok
  ok := (← px9DuplexH2ToH2 workload) && ok
  ok := (← px9DefaultGap workload .h1) && ok
  ok := (← px9DefaultGap workload .h2) && ok
  ok := (← px9Reset workload .h1) && ok
  ok := (← px9Reset workload .h2) && ok
  pure ok

/-! ## Entry -/

def runSafe (label : String) (action : IO Bool) : IO Bool := do
  try
    action
  catch error => do
    IO.println s!"FAIL {label}: the scenario raised {toString error}"
    pure false

def runAll : IO UInt32 := do
  let workload ← try TokenWorkload.loadDefault
    catch error => do
      IO.println s!"FAIL setup: token workload load: {toString error}"
      pure { contentType := "", status := 0, headers := #[], trailers := #[],
             tokens := #[] : TokenWorkload }
  if workload.tokens.isEmpty then
    pure 1
  else do
    let px1 ← runSafe "PX1 delayed-token-head-no-lookahead-four-cells" (runPx1 workload)
    let px2 ← runSafe "PX2 headers-status-trailers-exact" (runPx2 workload)
    let px3 ← runSafe "PX3 more-than-four-concurrent-long-lived-streams" (runPx3 workload)
    let px4 ← runSafe "PX4 bounded-backpressure-credit-and-ordering" (runPx4 workload)
    let px5 ← runSafe "PX5 downstream-cancel-upstream-cancel-four-cells" (runPx5 workload)
    let px6 ← runSafe "PX6 upstream-reset-timeout-goaway-mapping" (runPx6 workload)
    let px7 ← runSafe "PX7 request-streaming-h1-limits-h2-bodyful-gap" (runPx7 workload)
    let px8 ← runSafe "PX8 connection-reuse-drain-four-cells" (runPx8 workload)
    let px9 ← runSafe "PX9 h2-request-body-live-streaming-duplex-head-pass-through" (runPx9 workload)
    if px1 && px2 && px3 && px4 && px5 && px6 && px7 && px8 && px9 then do
      IO.println "Proxy streaming fixture check: all rows passed"
      pure 0
    else do
      IO.println "Proxy streaming fixture check: at least one assertion failed"
      pure 1

end ProxyStreamingFixtureCheck

def main : IO UInt32 := ProxyStreamingFixtureCheck.runAll
