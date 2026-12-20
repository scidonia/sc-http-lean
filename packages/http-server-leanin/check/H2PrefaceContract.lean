/-
  H2C1: the HTTP/2 route answers the preface and frames two requests on distinct streams.

  Actor: a loopback peer that writes the 24-octet HTTP/2 connection preface and its SETTINGS.

  Boundary: the public `HttpServerLeanin.serveH2CarrierGroupPinnedStreaming` route bound on `127.0.0.1`.

  Given: the check starts `serveH2CarrierGroupPinnedStreaming` on its own executor with the default options and a scripted
  handler that records each request it receives in a check-owned register; the expected server
  SETTINGS are derived from the route's options and the expected request heads and responses from
  the frames the check constructed. No external network, model, clock, or file is used.

  When: the check-owned loopback client writes the public connection preface and its initial
  SETTINGS, sends two requests as HEADERS blocks with END_STREAM on streams 1 and 3, and then sends
  a third request on the same connection after both responses arrive.

  Then: the server's SETTINGS frame decodes with exactly the advertised settings and is followed by
  the ACK of the client's SETTINGS; the handler-side register holds exactly two starts for the two
  streams with distinct identifiers and exact per-request method/scheme/authority/path and regular
  fields in wire order; both responses carry the scripted status and body built from the request
  path; and the third request completes on the still-serving connection.

  Why: a peer speaking HTTP/2 must be answered at the preface and have its framed requests handed
  to the handler with their stream identity and parsed head intact.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-preface-contract && lake exe http-server-leanin-h2-preface-contract'
-/
import Http.H2
import Http.Server
import HttpServerLeanin
import H2Peer

open Http
open HttpServerLeanin
open H2Peer

namespace H2PrefaceContract

/-! ## Check-owned handler register -/

structure StartRecord where
  streamId : UInt32
  methodText : String
  scheme : String
  authority : String
  path : String
  headers : Array (String × String)

structure RegisterState where
  starts : Array StartRecord := #[]

def recordStart (register : Std.Mutex RegisterState)
    (request : HttpServerLeanin.H2Request) : IO Unit :=
  register.atomically do
    let before ← get
    set { before with
      starts := before.starts.push
        { streamId := request.streamId
          methodText := request.head.method.toString
          scheme := request.head.scheme
          authority := request.head.authority
          path := request.head.path
          headers := request.head.headers.map fun (header : Http.Header) => (header.name, header.value) } }

def snapshotRegister (register : Std.Mutex RegisterState) : IO RegisterState :=
  register.atomically do pure (← get)

/-! ## Constructed requests and scripted response -/

def request1 : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "alpha.example",
    path := "/alpha", regular := #[("x-trace", "one"), ("x-order", "first")] }

def request3 : RequestSpec :=
  { streamId := 3, method := "POST", scheme := "http", authority := "beta.example:8443",
    path := "/beta?x=1", regular := #[("x-mode", "two"), ("x-tail", "second")] }

def requestThird : RequestSpec :=
  { streamId := 5, method := "PUT", scheme := "http", authority := "gamma.example",
    path := "/third", regular := #[("x-third", "yes")] }

/-- The scripted response body for a request path; the handler and the wire assertion both derive
from this rule and the path each request carried. -/
def bodyForPath (path : String) : ByteArray :=
  ("response-for:" ++ path).toUTF8

def handler (register : Std.Mutex RegisterState) : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    eio (recordStart register request)
    pure (responseOf 200 (bodyForPath request.head.path))

/-! ## Loopback client -/

structure Observations where
  firstFrame : Frame
  secondFrame : Frame
  responses : Array WireResponse
  thirdResponse : WireResponse
  registerAfterTwo : RegisterState
  frames : Array Frame

def client (register : Std.Mutex RegisterState) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[request1.frame true, request3.frame true]
  let responses ← readResponses peer #[request1.streamId, request3.streamId]
  let registerAfterTwo ← eio (snapshotRegister register)
  peer.sendFrames #[requestThird.frame true]
  let thirdResponse ← readResponse peer requestThird.streamId
  let frames ← eio peer.log.get
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame, responses := responses,
      thirdResponse := thirdResponse, registerAfterTwo := registerAfterTwo, frames := frames }

/-! ## Assertions -/

def checkStart (label : String) (spec : RequestSpec) (state : RegisterState) : IO Bool := do
  match state.starts.findSome? (fun start =>
      if start.streamId == spec.streamId then some start else none) with
  | none => do
      reportFailure label
        s!"no handler start was recorded for stream {spec.streamId}; register holds {reprStr (state.starts.map (fun s => s.streamId))}"
      pure false
  | some start => do
      let methodOk ← checkEq s!"{label}: :method" spec.method start.methodText
      let schemeOk ← checkEq s!"{label}: :scheme" spec.scheme start.scheme
      let authorityOk ← checkEq s!"{label}: :authority" spec.authority start.authority
      let pathOk ← checkEq s!"{label}: :path" spec.path start.path
      let headersOk ← checkEq s!"{label}: regular fields in wire order"
        spec.regular start.headers
      pure (methodOk && schemeOk && authorityOk && pathOk && headersOk)

def run : IO Bool := do
  let options : HttpServerLeanin.H2Options := {}
  let register ← Std.Mutex.new ({} : RegisterState)
  match ← withH2Route 1 (handler register) options (client register) with
  | .error error => do
      reportFailure "H2C1: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        "H2C1: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        "H2C1: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      let starts := observed.registerAfterTwo.starts
      ok := (← checkEq
        "H2C1: the handler register holds exactly two starts for the two requests"
        2 starts.size) && ok
      let ids := starts.map fun start => start.streamId
      ok := (← checkTrue
        "H2C1: the two handler starts carry distinct stream identifiers 1 and 3"
        (ids.size == 2 && ids.any (· == request1.streamId)
          && ids.any (· == request3.streamId))) && ok
      ok := (← checkStart "H2C1: stream 1 request head" request1 observed.registerAfterTwo) && ok
      ok := (← checkStart "H2C1: stream 3 request head" request3 observed.registerAfterTwo) && ok
      -- The two responses carry the scripted status and the body derived from each request path.
      let response1 := observed.responses[0]!
      let response3 := observed.responses[1]!
      ok := (← checkStatus "H2C1: stream 1 response status" 200 response1) && ok
      ok := (← checkBody "H2C1: stream 1 response carries the scripted body" (bodyForPath request1.path) response1) && ok
      ok := (← checkStatus "H2C1: stream 3 response status" 200 response3) && ok
      ok := (← checkBody "H2C1: stream 3 response carries the scripted body" (bodyForPath request3.path) response3) && ok
      ok := (← checkTrue "H2C1: both responses reached the peer"
        (observed.responses.size == 2)) && ok
      ok := (← checkStatus "H2C1: the third request's response status" 200 observed.thirdResponse) && ok
      ok := (← checkBody "H2C1: the connection keeps serving after both responses"
        (bodyForPath requestThird.path) observed.thirdResponse) && ok
      ok := (← checkTrue "H2C1: no frame was written for a stream other than the requests"
        ((observed.frames.filter fun frame => frame.streamId != 0).all fun frame =>
          frame.streamId == request1.streamId || frame.streamId == request3.streamId
            || frame.streamId == requestThird.streamId)) && ok
      pure ok

end H2PrefaceContract

open H2PrefaceContract

def main : IO UInt32 := do
  let passed ← run
  if passed then do
    IO.println "H2C1 preface contract: all assertions passed"
    pure 0
  else do
    IO.println "H2C1 preface contract: at least one assertion failed"
    pure 1
