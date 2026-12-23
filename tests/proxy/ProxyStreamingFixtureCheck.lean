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
    if px1 && px2 && px3 && px4 then do
      IO.println "Proxy streaming fixture check: all rows passed"
      pure 0
    else do
      IO.println "Proxy streaming fixture check: at least one assertion failed"
      pure 1

end ProxyStreamingFixtureCheck

def main : IO UInt32 := ProxyStreamingFixtureCheck.runAll
