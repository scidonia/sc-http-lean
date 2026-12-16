/-
  Behavior contracts for the outbound HTTP/2 redirect-following route.

  Actor: a Lean caller of `TransportLeanin.H2.Outbound.connectRedirecting` on the carrier loop's
  owning thread inside `Runtime.withCarrierLoop`.

  Boundary: the public `Outbound.connectRedirecting` route (config, controls, resolved address,
  `Limits`, initial `Request`, and a recording `onTrace`), observed only through the route's
  returned outcome, the recorded `RedirectTrace` values, and the package-local loopback peer's own
  records (accept count and per-connection request paths). No assertion reaches package internals,
  and every trace assertion is structural matching rather than a `Repr` or `BEq` comparison.

  Scenarios:

  * `redirect-same-authority-chain`: against the loopback redirect peer in mode `redirect-chain`
    (`/hop/1` 302 to `/hop/2`, `/hop/2` 302 to `/hop/3`, `/hop/3` 200 body `chain-final`), the
    route returns status 200 with body byte-equal to `chain-final`, the peer records exactly one
    accept and the three requests `/hop/1`, `/hop/2`, `/hop/3` on that connection, and the trace
    records, in order, `attempt(number 1)`, `redirect(.resolved /hop/2)`, `attempt(number 1)`,
    `redirect(.resolved /hop/3)`, `attempt(number 1)`, with every resolved destination equal to
    the next attempt's request URL. The near-miss control against mode `redirect-control` returns
    `.ok` and the peer records exactly one request.
  * `redirect-hop-cap`: against mode `redirect-cap` (`/a` 302 to `/b`, `/b` 302 to `/c`, `/c` 302
    to `/d`, `/d` 200 body `cap-final`), `Limits.maxRedirects := 2` returns `/c`'s 302 as-is with
    exactly three peer-recorded requests, and the in-run control with `Limits.maxRedirects := 3`
    returns `/d`'s 200 with four peer-recorded requests.
  * `redirect-as-is`: against mode `redirect-asis` (`/not-modified` 304 with a `Location`,
    `/missing` 404 with a `Location`), each response is returned as-is with its bound status and
    body, each route records exactly one peer request, and each trace records a single
    `attempt(number 1)` with no redirect event.
  * `redirect-missing-location`: against mode `redirect-asis` at `/no-location` (a followable 302
    with no `Location` field and body `no-location`), the route returns the 302 as-is with its
    bound status and body, the peer records exactly one request, and the trace records a single
    `attempt(number 1)` with no redirect event.
  * `redirect-unrepresentable-location`: against mode `redirect-unrepresentable` (a 302 whose raw
    `Location` is `http://`, which the shared `Url` model refuses), the route returns
    `.error (.unsupportedLocation "http://")` with the error reference bound to the raw value, the
    trace records `redirect(… .unsupported)`, and the peer records exactly one request.
  * `redirect-control-plain-200`: against mode `redirect-control` (200 body `ok`), the route
    returns the response as-is, the peer records exactly one request, and the trace records a
    single `attempt(number 1)`.
  * `early-response-await`: a Lean caller of `Outbound.connect` → `Outbound.Session.openStream` →
    `Outbound.StreamHandle.await` on the carrier loop's owning thread posts a streamed gated body
    source against mode `early-response-single` (200 body `early-final` immediately at request
    HEADERS). `await` returns 200/`early-final` while the source latch is still closed and the
    source `openReader` was called once; after the latch is released the peer records zero
    nonempty DATA frames after the response. The in-run control against mode
    `early-response-full` (request read to END_STREAM, then 200 body `full-final`) returns
    200/`full-final`, the peer records the full body, and its DATA counter sees the request DATA
    frames.
  * `redirect-early-response-route`: a Lean caller of `Outbound.connectRedirecting` on the
    carrier loop's owning thread posts a streamed gated body source to a peer in mode
    `redirect-early-response` whose first request HEADERS are answered immediately with 302
    `Location: /early-final` before any DATA and whose second request is a bodiless GET of
    `/early-final` read to END_STREAM. The route returns 200/`early-final` while the source latch
    is still closed and `openReader` was called once; after the latch is released the peer
    records hop 1's HEAD (POST, no REQ) with zero nonempty DATA frames after the 302, hop 2's
    bodiless GET `/early-final` REQ with no `content-length`, and a trace of `attempt(1)`,
    `redirect(.resolved /early-final)`, `attempt(1)`.

  The check executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. From the
  repository root (the artifact directory and compiled peer live outside the repository and are
  removed on exit; the peer needs no TLS library, only `-pthread`):

    nix develop "path:$PWD" -c bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-connect-redirect-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-redirect.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/H2OutboundRedirectPeer.c &&
      TRANSPORT_LEANIN_PEER="$artifacts/peer" timeout --kill-after=1s 60s lake exe transport-leanin-connect-redirect-contract'
-/
import TransportLeanin
import TransportLeanin.H2.Outbound
import Http.Value
import Http.Policy.Redirect
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Net.Resolver
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex

open Http
open TransportLeanin
open TransportLeanin.H2.Outbound

namespace TransportLeaninH2OutboundRedirectContract

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

/-- Report one boolean assertion with a caller-supplied failure detail. -/
def checkThat (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label detail
    pure false

/-- A readable rendering of bytes for failure messages. `ByteArray` carries no `Repr` instance, so
byte comparisons report their content through this function. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

/-- Compare the bytes by content, so a body assertion binds the exact octets rather than a
rendering or a length. -/
def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-! ## The loopback peer and its record -/

structure PeerRecord where
  connection : Nat
  accepts : Nat
  paths : Array String

structure Peer where
  port : Nat
  /-- Read the next connection's record line from the peer's stdout. -/
  nextRecord : IO PeerRecord
  /-- Release the peer: kill it and reap the process; idempotent. -/
  stop : IO Unit

/-- Read one line from a pipe one byte at a time. The runtime's `read` may fill its requested count
before returning, so a one-byte request is what makes an unflushed-looking pipe safe. -/
def readLineFrom (handle : IO.FS.Handle) (limit : Nat) : IO String := do
  let mut bytes : Array UInt8 := #[]
  let mut go := true
  while go && bytes.size < limit do
    let chunk ← handle.read 1
    if chunk.size == 0 then
      go := false
    else if chunk.get! 0 == 10 then
      go := false
    else
      bytes := bytes.push (chunk.get! 0)
  pure (String.fromUTF8? (ByteArray.mk bytes) |>.getD "")

def parsePeerRecord (line : String) : Except String PeerRecord := do
  let tokens := (line.trimAscii.toString.splitOn " ").filter (fun token => !token.isEmpty)
  match tokens with
  | "DONE" :: connectionText :: acceptsText :: countText :: paths =>
      match connectionText.toNat?, acceptsText.toNat?, countText.toNat? with
      | some connection, some accepts, some count =>
          if paths.length == count then
            pure { connection := connection, accepts := accepts, paths := paths.toArray }
          else
            throw s!"the peer record's path count {count} disagrees with its {paths.length} listed paths"
      | _, _, _ =>
          throw s!"the peer record's numeric fields are not decimal: {reprStr line}"
  | _ => throw s!"the peer did not print a DONE record line: {reprStr line}"

def readPeerRecord (handle : IO.FS.Handle) : IO PeerRecord := do
  let line ← readLineFrom handle 512
  if line.isEmpty then
    throw (IO.userError
      "the loopback redirect peer closed stdout before printing a DONE record")
  match parsePeerRecord line with
  | .ok record => pure record
  | .error detail => throw (IO.userError detail)

/-- Start the package-local redirect peer in `mode` and read the `PORT <n>` line it prints after
binding an ephemeral port on `127.0.0.1`. Any other readiness line, or a port outside 1..65535,
is a named setup failure. The peer is reaped on failure. -/
def startPeer (executable mode : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[mode]
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let reap : IO Unit := do
    try child.kill catch _ => pure ()
    try
      let _ ← child.wait
      pure ()
    catch _ => pure ()
  try
    let line ← readLineFrom child.stdout 128
    let text := line.trimAscii.toString
    let port? : Option Nat :=
      if text.startsWith "PORT " then
        (text.drop 5).toString.toNat?
      else
        none
    match port? with
    | some port =>
        if port == 0 || port > 65535 then
          reap
          throw (IO.userError
            s!"the loopback redirect peer reported port {port}, not a nonzero port in 1..65535")
        else do
          let stopped ← Std.Mutex.new false
          let stop : IO Unit := do
            let first ← stopped.atomically do
              let already ← get
              if already then
                return false
              else do
                set true
                return true
            if first then reap
          pure { port := port, nextRecord := readPeerRecord child.stdout, stop := stop }
    | none =>
        reap
        throw (IO.userError
          s!"the loopback redirect peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

/-- Run one scenario against a peer the check starts and stops, so a failed scenario still reaps
it. -/
def withPeer (executable mode label : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable mode))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback redirect peer in mode {mode} failed: {error}"
      pure none
  match peer? with
  | none => pure false
  | some peer => do
    let result ←
      try body peer
      catch error => do
        reportFailure label s!"the scenario threw: {error}"
        pure false
    peer.stop
    pure result

/-! ## Route call and assertion helpers -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def freshControls (executor : CheckExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
  Controls.withoutStop hooks clock

def peerAddress (port : Nat) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat port }

def routeUrl (port : Nat) (path : String) : Url :=
  { scheme := "http", host := "127.0.0.1", port := some port, path := path }

def routeRequest (port : Nat) (path : String) : Request :=
  { method := .get, url := routeUrl port path }

/-- Call the public redirect route once on the owner thread and return its outcome alongside the
trace events its `onTrace` callback recorded. -/
def redirectRoute (lp : LeanIn.Runtime.Io.CarrierLoop) (executor : CheckExecutor)
    (port : Nat) (limits : Http.Policy.Redirect.Limits) (request : Request) :
    IO (Array RedirectTrace × Except RedirectFailure Response) := do
  let traceRef ← IO.mkRef (#[] : Array RedirectTrace)
  let controls ← freshControls executor
  let config : Config := { clientKind := .pinned }
  let outcome ← TransportLeanin.H2.Outbound.connectRedirecting config executor lp
    (pure controls) (peerAddress port) limits request
    (fun event => traceRef.modify fun events => events.push event)
  let trace ← traceRef.get
  pure (trace, outcome)

def describeTraceResult : RedirectTraceResult → String
  | .resolved destination _ => s!"resolved({destination.render})"
  | .unsupported => "unsupported"
  | .blocked destination => s!"blocked({destination.render})"

def describeTraceEvent : RedirectTrace → String
  | .attempt request number outcome =>
      let outcomeText :=
        match outcome with
        | .ok response => s!"ok(status {response.status.code})"
        | .error failure => s!"error({reprStr failure})"
      s!"attempt(number {number}, path {reprStr request.url.path}, outcome {outcomeText})"
  | .redirect request response location result =>
      s!"redirect(request {reprStr request.url.path}, status {response.status.code}, location {reprStr location}, result {describeTraceResult result})"

def describeTrace (trace : Array RedirectTrace) : String :=
  "[" ++ String.intercalate ", " (trace.toList.map describeTraceEvent) ++ "]"

def describeRedirectOutcome : Except RedirectFailure Response → String
  | .ok response =>
      s!"ok(status {response.status.code}, body {describeBytes response.body})"
  | .error failure => s!"error {reprStr failure}"

def checkRouteResponse (label : String) (expectedStatus : Nat) (expectedBody : ByteArray)
    (outcome : Except RedirectFailure Response) : IO Bool :=
  match outcome with
  | .error failure => do
      reportFailure label
        s!"expected the route to return the peer response, got {describeRedirectOutcome (.error failure)}"
      pure false
  | .ok response => do
      let statusOk ← checkEq s!"{label}: the route response status is {expectedStatus}"
        expectedStatus response.status.code
      let bodyOk ← checkEqBytes
        s!"{label}: the route response body is exactly {describeBytes expectedBody}"
        expectedBody response.body
      pure (statusOk && bodyOk)

def checkStreamResponse (label : String) (expectedStatus : Nat) (expectedBody : ByteArray)
    (outcome : Except StreamFailure Response) : IO Bool :=
  match outcome with
  | .error failure => do
      reportFailure label
        s!"expected the stream handle to return a response, got StreamFailure {reprStr failure}"
      pure false
  | .ok response => do
      let statusOk ← checkEq s!"{label}: the await response status is {expectedStatus}"
        expectedStatus response.status.code
      let bodyOk ← checkEqBytes
        s!"{label}: the await response body is exactly {describeBytes expectedBody}"
        expectedBody response.body
      pure (statusOk && bodyOk)

def checkUnsupportedLocationError (label : String) (rawReference : String)
    (outcome : Except RedirectFailure Response) : IO Bool :=
  match outcome with
  | .error (.unsupportedLocation reference) =>
      checkEq
        s!"{label}: the route reports RedirectFailure.unsupportedLocation carrying the raw peer Location"
        rawReference reference
  | other => do
      reportFailure label
        s!"expected RedirectFailure.unsupportedLocation {reprStr rawReference}, got {describeRedirectOutcome other}"
      pure false

def checkPeerRecord (label : String) (record : PeerRecord)
    (expectedConnection expectedAccepts : Nat) (expectedPaths : Array String) : IO Bool := do
  let connectionOk ← checkEq
    s!"{label}: the peer recorded connection ordinal {expectedConnection}"
    expectedConnection record.connection
  let acceptsOk ← checkEq
    s!"{label}: the peer recorded {expectedAccepts} accepted connection(s)"
    expectedAccepts record.accepts
  let pathsOk ← checkEq
    s!"{label}: the peer recorded requests {reprStr expectedPaths.toList}"
    expectedPaths record.paths
  pure (connectionOk && acceptsOk && pathsOk)

def checkAttemptEvent (label : String) (request : Request) (number : Nat)
    (expectedUrl : Url) : IO Bool := do
  let requestOk ← checkEq
    s!"{label}: the attempt request URL is {expectedUrl.render}"
    expectedUrl request.url
  let numberOk ← checkEq s!"{label}: the attempt number is 1" 1 number
  pure (requestOk && numberOk)

def checkResolvedRedirect (label : String) (redirectRequest : Request)
    (response : Response) (location : String) (destination : Url)
    (expectedRequestUrl : Url) (expectedLocation : String)
    (nextRequestUrl : Url) : IO Bool := do
  let requestOk ← checkEq
    s!"{label}: the redirect event's request URL is {expectedRequestUrl.render}"
    expectedRequestUrl redirectRequest.url
  let statusOk ← checkEq s!"{label}: the redirect response status is 302" 302 response.status.code
  let locationOk ← checkEq
    s!"{label}: the redirect event's Location is {reprStr expectedLocation}"
    expectedLocation location
  let destinationOk ← checkEq
    s!"{label}: the resolved destination equals the next attempt's request URL"
    nextRequestUrl destination
  pure (requestOk && statusOk && locationOk && destinationOk)

def checkChainTrace (label : String) (initialUrl : Url) (trace : Array RedirectTrace) :
    IO Bool := do
  match trace.toList with
  | [.attempt req1 n1 _,
     .redirect rreq1 rresp1 loc1 (.resolved dest1 (.follow _)),
     .attempt req2 n2 _,
     .redirect rreq2 rresp2 loc2 (.resolved dest2 (.follow _)),
     .attempt req3 n3 _] => do
      let u1 := initialUrl
      let u2 := { initialUrl with path := "/hop/2" }
      let u3 := { initialUrl with path := "/hop/3" }
      let e1 ← checkAttemptEvent (label ++ ": trace event 1") req1 n1 u1
      let e2 ← checkResolvedRedirect (label ++ ": trace event 2") rreq1 rresp1 loc1 dest1
        u1 "/hop/2" u2
      let e3 ← checkAttemptEvent (label ++ ": trace event 3") req2 n2 u2
      let e4 ← checkResolvedRedirect (label ++ ": trace event 4") rreq2 rresp2 loc2 dest2
        u2 "/hop/3" u3
      let e5 ← checkAttemptEvent (label ++ ": trace event 5") req3 n3 u3
      pure (e1 && e2 && e3 && e4 && e5)
  | _ => do
      reportFailure label
        s!"expected exactly attempt(number 1), redirect(.resolved /hop/2), attempt(number 1), redirect(.resolved /hop/3), attempt(number 1); got {describeTrace trace}"
      pure false

def checkSingleAttemptTrace (label : String) (expectedUrl : Url) (expectedStatus : Nat)
    (expectedBody : ByteArray) (trace : Array RedirectTrace) : IO Bool := do
  match trace.toList with
  | [.attempt request number outcome] => do
      let requestOk ← checkEq
        s!"{label}: the attempt request URL is {expectedUrl.render}"
        expectedUrl request.url
      let numberOk ← checkEq s!"{label}: the attempt number is 1" 1 number
      let outcomeOk ←
        match outcome with
        | .ok response => do
            let statusOk ← checkEq
              s!"{label}: the attempt outcome status is {expectedStatus}"
              expectedStatus response.status.code
            let bodyOk ← checkEqBytes
              s!"{label}: the attempt outcome body is exactly {describeBytes expectedBody}"
              expectedBody response.body
            pure (statusOk && bodyOk)
        | .error failure => do
            reportFailure label
              s!"expected the attempt outcome to be .ok response, got StreamFailure {reprStr failure}"
            pure false
      pure (requestOk && numberOk && outcomeOk)
  | _ => do
      reportFailure label
        s!"expected a single attempt(number 1) event with no redirect, got {describeTrace trace}"
      pure false

def checkUnsupportedTrace (label : String) (expectedUrl : Url) (rawReference : String)
    (trace : Array RedirectTrace) : IO Bool := do
  match trace.toList with
  | [.attempt req1 n1 (.ok attemptResponse),
     .redirect rreq rresp loc .unsupported] => do
      let attemptRequestOk ← checkEq
        s!"{label}: trace event 1's attempt request URL is {expectedUrl.render}"
        expectedUrl req1.url
      let attemptNumberOk ← checkEq s!"{label}: trace event 1's attempt number is 1" 1 n1
      let attemptStatusOk ← checkEq
        s!"{label}: trace event 1's attempt response status is 302"
        302 attemptResponse.status.code
      let redirectRequestOk ← checkEq
        s!"{label}: trace event 2's redirect request URL is {expectedUrl.render}"
        expectedUrl rreq.url
      let redirectStatusOk ← checkEq
        s!"{label}: trace event 2's redirect response status is 302"
        302 rresp.status.code
      let locationOk ← checkEq
        s!"{label}: trace event 2's raw Location is the peer-sent value {reprStr rawReference}"
        rawReference loc
      let responseLocationOk ← checkEq
        s!"{label}: the redirected response carries the peer-sent Location header"
        (some rawReference) (Http.Response.header? rresp "Location")
      pure (attemptRequestOk && attemptNumberOk && attemptStatusOk && redirectRequestOk
        && redirectStatusOk && locationOk && responseLocationOk)
  | _ => do
      reportFailure label
        s!"expected attempt(number 1), redirect(.unsupported) in order, got {describeTrace trace}"
      pure false

/-! ## The scenarios -/

/-- Row `redirect-same-authority-chain`: a same-authority chain follows `/hop/1` → `/hop/2` →
`/hop/3` on one accepted connection and returns the final 200/`chain-final`, with the near-miss
plain-200 control returning `.ok` and one recorded request. -/
def checkSameAuthorityChainRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := "redirect-same-authority-chain"
  let chainOk ← withPeer executable "redirect-chain" label fun peer => do
    let initialUrl := routeUrl peer.port "/hop/1"
    let request : Request := { method := .get, url := initialUrl }
    let (trace, outcome) ← redirectRoute lp executor peer.port {} request
    let responseOk ← checkRouteResponse label 200 "chain-final".toUTF8 outcome
    let record ← peer.nextRecord
    let recordOk ← checkPeerRecord s!"{label}: peer" record 1 1
      #["/hop/1", "/hop/2", "/hop/3"]
    let traceOk ← checkChainTrace label initialUrl trace
    pure (responseOk && recordOk && traceOk)
  let controlLabel := "redirect-same-authority-chain near-miss control"
  let controlOk ← withPeer executable "redirect-control" controlLabel fun peer => do
    let request := routeRequest peer.port "/near-miss"
    let (_, outcome) ← redirectRoute lp executor peer.port {} request
    let responseOk ← checkRouteResponse controlLabel 200 "ok".toUTF8 outcome
    let record ← peer.nextRecord
    let recordOk ← checkPeerRecord s!"{controlLabel}: peer" record 1 1 #["/near-miss"]
    pure (responseOk && recordOk)
  pure (chainOk && controlOk)

/-- Row `redirect-hop-cap`: the cap of 2 returns `/c`'s 302 as-is after three requests, while the
in-run control with cap 3 reaches `/d`'s 200 after four requests on a second connection. -/
def checkHopCapRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := "redirect-hop-cap"
  withPeer executable "redirect-cap" label fun peer => do
    let request := routeRequest peer.port "/a"
    let (_, outcapped) ← redirectRoute lp executor peer.port { maxRedirects := 2 } request
    let cappedOk ← checkRouteResponse (label ++ " maxRedirects=2") 302 "cap-c".toUTF8 outcapped
    let cappedLocationOk ←
      match outcapped with
      | .ok response =>
          checkEq
            s!"{label} maxRedirects=2: the capped 302 carries the peer Location header /d"
            (some "/d") (Http.Response.header? response "Location")
      | .error failure => do
          reportFailure (label ++ " maxRedirects=2: Location header")
            s!"expected a response carrying Location \"/d\", got {describeRedirectOutcome (.error failure)}"
          pure false
    let recordCapped ← peer.nextRecord
    let cappedRecordOk ← checkPeerRecord (label ++ " maxRedirects=2: peer") recordCapped 1 1
      #["/a", "/b", "/c"]
    let (_, outControl) ← redirectRoute lp executor peer.port { maxRedirects := 3 } request
    let controlOk ← checkRouteResponse (label ++ " maxRedirects=3") 200 "cap-final".toUTF8
      outControl
    let recordControl ← peer.nextRecord
    let controlRecordOk ← checkPeerRecord (label ++ " maxRedirects=3: peer") recordControl 2 2
      #["/a", "/b", "/c", "/d"]
    pure (cappedOk && cappedLocationOk && cappedRecordOk && controlOk && controlRecordOk)

/-- Row `redirect-as-is`: 304 and 404 responses carrying a `Location` are returned as-is with
their bound status and body, one recorded peer request each, and a single attempt event each. -/
def checkAsIsRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := "redirect-as-is"
  withPeer executable "redirect-asis" label fun peer => do
    let notModifiedUrl := routeUrl peer.port "/not-modified"
    let notModifiedRequest : Request := { method := .get, url := notModifiedUrl }
    let (trace1, outcome1) ← redirectRoute lp executor peer.port {} notModifiedRequest
    let response1Ok ← checkRouteResponse (label ++ " 304") 304 ByteArray.empty outcome1
    let record1 ← peer.nextRecord
    let record1Ok ← checkPeerRecord (label ++ " 304: peer") record1 1 1 #["/not-modified"]
    let trace1Ok ← checkSingleAttemptTrace (label ++ " 304 trace") notModifiedUrl 304
      ByteArray.empty trace1
    let missingUrl := routeUrl peer.port "/missing"
    let missingRequest : Request := { method := .get, url := missingUrl }
    let (trace2, outcome2) ← redirectRoute lp executor peer.port {} missingRequest
    let response2Ok ← checkRouteResponse (label ++ " 404") 404 "missing".toUTF8 outcome2
    let record2 ← peer.nextRecord
    let record2Ok ← checkPeerRecord (label ++ " 404: peer") record2 2 2 #["/missing"]
    let trace2Ok ← checkSingleAttemptTrace (label ++ " 404 trace") missingUrl 404
      "missing".toUTF8 trace2
    pure (response1Ok && record1Ok && trace1Ok && response2Ok && record2Ok && trace2Ok)

/-- Row `redirect-missing-location`: a followable 302 response carrying no `Location` field is
returned as-is with its bound status and body, one peer request is recorded, and the trace is a
single attempt event with no redirect. -/
def checkMissingLocationRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := "redirect-missing-location"
  withPeer executable "redirect-asis" label fun peer => do
    let url := routeUrl peer.port "/no-location"
    let request : Request := { method := .get, url := url }
    let (trace, outcome) ← redirectRoute lp executor peer.port {} request
    let responseOk ← checkRouteResponse label 302 "no-location".toUTF8 outcome
    let record ← peer.nextRecord
    let recordOk ← checkPeerRecord s!"{label}: peer" record 1 1 #["/no-location"]
    let traceOk ← checkSingleAttemptTrace label url 302 "no-location".toUTF8 trace
    pure (responseOk && recordOk && traceOk)

/-- Row `redirect-unrepresentable-location`: a followable 302 whose Location `http://` the shared
`Url` model refuses returns `.error (.unsupportedLocation "http://")`, traces a redirect with the
`unsupported` result carrying that raw value, and records one peer request. -/
def checkUnrepresentableLocationRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := "redirect-unrepresentable-location"
  let rawReference := "http://"
  withPeer executable "redirect-unrepresentable" label fun peer => do
    let fixtureOk ← checkThat
      s!"{label}: the pinned Location reference is refused by the shared Url model"
      s!"Url.parse? {reprStr rawReference} returned {reprStr (Http.Url.parse? rawReference)}"
      ((Http.Url.parse? rawReference).isNone)
    let url := routeUrl peer.port "/bad"
    let request : Request := { method := .get, url := url }
    let (trace, outcome) ← redirectRoute lp executor peer.port {} request
    let errorOk ← checkUnsupportedLocationError label rawReference outcome
    let record ← peer.nextRecord
    let recordOk ← checkPeerRecord s!"{label}: peer" record 1 1 #["/bad"]
    let traceOk ← checkUnsupportedTrace label url rawReference trace
    pure (fixtureOk && errorOk && recordOk && traceOk)

/-- Row `redirect-control-plain-200`: a plain 200 body `ok` is returned as-is, one peer request is
recorded, and the trace is a single attempt event with no redirect. -/
def checkControlPlain200Row (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := "redirect-control-plain-200"
  withPeer executable "redirect-control" label fun peer => do
    let url := routeUrl peer.port "/control"
    let request : Request := { method := .get, url := url }
    let (trace, outcome) ← redirectRoute lp executor peer.port {} request
    let responseOk ← checkRouteResponse label 200 "ok".toUTF8 outcome
    let record ← peer.nextRecord
    let recordOk ← checkPeerRecord s!"{label}: peer" record 1 1 #["/control"]
    let traceOk ← checkSingleAttemptTrace label url 200 "ok".toUTF8 trace
    pure (responseOk && recordOk && traceOk)

/-! ## Recording peer, resolver record, and cross-authority rows -/

inductive PeerEvent where
  | accept (ordinal : Nat)
  | done (record : PeerRecord)

def describePeerEvent : PeerEvent → String
  | .accept ordinal => s!"ACCEPT {ordinal}"
  | .done record =>
      s!"DONE {record.connection} {record.accepts} {record.paths.size}"
        ++ (if record.paths.isEmpty then "" else " " ++ String.intercalate " " record.paths.toList)

structure RecordingPeer where
  ports : Array Nat
  nextEvent : IO PeerEvent
  stop : IO Unit

def parsePortToken (text : String) : Option Nat :=
  match text.toNat? with
  | some port => if port == 0 || port > 65535 then none else some port
  | none => none

/-- Start the loopback redirect peer in a recording mode and read its readiness line (`PORT <n>`
for a single listener or `PORT <p1> <p2>` for a two-listener mode). -/
def startRecordingPeer (executable mode : String) (expectedPorts : Nat) : IO RecordingPeer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[mode]
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let reap : IO Unit := do
    try child.kill catch _ => pure ()
    try
      let _ ← child.wait
      pure ()
    catch _ => pure ()
  try
    let line ← readLineFrom child.stdout 128
    let text := line.trimAscii.toString
    let tokens := (text.splitOn " ").filter fun token => !token.isEmpty
    let ports? : Option (Array Nat) :=
      match tokens with
      | ["PORT", p1] =>
          match parsePortToken p1 with
          | some port => some #[port]
          | none => none
      | ["PORT", p1, p2] =>
          match parsePortToken p1, parsePortToken p2 with
          | some first, some second => some #[first, second]
          | _, _ => none
      | _ => none
    match ports? with
    | some ports =>
        if ports.size != expectedPorts then do
          reap
          throw (IO.userError
            s!"the loopback redirect peer printed {reprStr text}, which reported {ports.size} port(s) instead of {expectedPorts}")
        else do
          let stopped ← Std.Mutex.new false
          let stop : IO Unit := do
            let first ← stopped.atomically do
              let already ← get
              if already then
                return false
              else do
                set true
                return true
            if first then reap
          let nextEvent : IO PeerEvent := do
            let eventLine ← readLineFrom child.stdout 512
            if eventLine.isEmpty then
              throw (IO.userError
                "the loopback redirect peer closed stdout before printing its next record line")
            let trimmed := eventLine.trimAscii.toString
            if trimmed.startsWith "ACCEPT " then
              match (trimmed.drop 7).toString.toNat? with
              | some ordinal => pure (.accept ordinal)
              | none => throw (IO.userError s!"the peer printed a malformed ACCEPT line: {reprStr trimmed}")
            else
              match parsePeerRecord trimmed with
              | .ok record => pure (.done record)
              | .error detail => throw (IO.userError detail)
          pure { ports := ports, nextEvent := nextEvent, stop := stop }
    | none =>
        reap
        throw (IO.userError
          s!"the loopback redirect peer printed {reprStr text} instead of a `PORT ...` readiness line")
  catch error =>
    reap
    throw error

/-- Run one scenario against a recording peer the check starts and stops. -/
def withRecordingPeer (executable mode label : String) (portCount : Nat)
    (body : RecordingPeer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startRecordingPeer executable mode portCount))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback redirect peer in mode {mode} failed: {error}"
      pure none
  match peer? with
  | none => pure false
  | some peer => do
    let result ←
      try body peer
      catch error => do
        reportFailure label s!"the scenario threw: {error}"
        pure false
    peer.stop
    pure result

/-- The controlled resolver's own record: how many lookups started, the host text each lookup was
started for, and the exact address arrays each lookup served. -/
structure ResolverLog where
  started : Nat := 0
  hosts : Array String := #[]
  served : Array (Array LeanIn.Net.Resolved) := #[]

def describeAddress : Std.Net.SocketAddress → String
  | .v4 a =>
    let octets := a.addr.octets.toList.map (fun b => toString b.toNat)
    s!"{String.intercalate "." octets}:{a.port.toNat}"
  | .v6 a => s!"v6:{a.port.toNat}"

def describeResolved (record : LeanIn.Net.Resolved) : String :=
  describeAddress record.address

def describeResolvedArray (records : Array LeanIn.Net.Resolved) : String :=
  "[" ++ String.intercalate ", " (records.toList.map describeResolved) ++ "]"

def resolvedEq (a b : LeanIn.Net.Resolved) : Bool := decide (a = b)

def resolvedArrayEq (a b : Array LeanIn.Net.Resolved) : Bool :=
  a.size == b.size &&
    (a.toList.zip b.toList).all (fun pair => resolvedEq pair.1 pair.2)

/-- The resolver that records each lookup's host text and serves the configured array in order. -/
def servingResolver (log : IO.Ref ResolverLog)
    (records : Array LeanIn.Net.Resolved) : LeanIn.Net.Resolver :=
  { resolve := fun host _port => do
      let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
        log.modify fun s => { s with
          started := s.started + 1
          hosts := s.hosts.push host })
      let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
        log.modify fun s => { s with served := s.served.push records })
      pure records }

def checkResolverZero (label : String) (state : ResolverLog) : IO Bool := do
  let startedOk ← checkEq s!"{label}: resolver recorded zero started lookups" 0 state.started
  let hostsOk ← checkEq s!"{label}: resolver recorded zero host texts" (#[] : Array String)
    state.hosts
  let servedOk ← checkThat s!"{label}: resolver recorded zero served arrays"
    s!"served {state.served.size} array(s)" state.served.isEmpty
  pure (startedOk && hostsOk && servedOk)

def checkResolverLookup (label : String) (state : ResolverLog) (expectedHost : String)
    (expectedRecords : Array LeanIn.Net.Resolved) : IO Bool := do
  let startedOk ← checkEq s!"{label}: resolver recorded exactly one started lookup" 1
    state.started
  let hostsOk ← checkEq
    s!"{label}: resolver recorded the lookup host text {reprStr expectedHost}"
    #[expectedHost] state.hosts
  let servedOk ← match state.served.toList with
    | [only] =>
        checkThat
          s!"{label}: resolver served exactly {describeResolvedArray expectedRecords}"
          s!"expected {describeResolvedArray expectedRecords}, got {describeResolvedArray only}"
          (resolvedArrayEq only expectedRecords)
    | other => do
        reportFailure s!"{label}: resolver served exactly one address array"
          s!"got {other.length} served array(s)"
        pure false
  pure (startedOk && hostsOk && servedOk)

/-- Call the public redirect route once with a caller-supplied config and return its outcome
alongside the trace events its `onTrace` callback recorded. -/
def redirectRouteWithConfig (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (config : Config) (port : Nat)
    (limits : Http.Policy.Redirect.Limits) (request : Request) :
    IO (Array RedirectTrace × Except RedirectFailure Response) := do
  let traceRef ← IO.mkRef (#[] : Array RedirectTrace)
  let controls ← freshControls executor
  let outcome ← TransportLeanin.H2.Outbound.connectRedirecting config executor lp
    (pure controls) (peerAddress port) limits request
    (fun event => traceRef.modify fun events => events.push event)
  let trace ← traceRef.get
  pure (trace, outcome)

def checkAcceptEvent (label : String) (expected : Nat) (event : PeerEvent) : IO Bool :=
  match event with
  | .accept ordinal =>
      checkEq s!"{label}: peer recorded ACCEPT {expected}" expected ordinal
  | .done record => do
      reportFailure label
        s!"expected peer ACCEPT {expected}, got {describePeerEvent (.done record)}"
      pure false

def checkDoneEvent (label : String) (expectedConnection expectedAccepts : Nat)
    (expectedPaths : Array String) (event : PeerEvent) : IO Bool :=
  match event with
  | .accept ordinal => do
      reportFailure label
        s!"expected peer DONE for connection {expectedConnection}, got ACCEPT {ordinal}"
      pure false
  | .done record => checkPeerRecord label record expectedConnection expectedAccepts expectedPaths

/-- Bind a two-hop trace to its operands: the first attempt's request URL is the initial URL, the
redirect event's raw Location and resolved destination are the peer's Location and its derived
URL, the policy's next request targets that destination, and the second attempt's request URL is
that same destination, with matching statuses and the final response body. -/
def checkHopRedirectTrace (label : String) (initialUrl : Url) (initialStatus : Nat)
    (expectedLocation : String) (expectedDestination : Url) (finalStatus : Nat)
    (finalBody : ByteArray) (trace : Array RedirectTrace) : IO Bool := do
  match trace.toList with
  | [.attempt req1 n1 (.ok resp1),
     .redirect rreq1 rresp1 loc1 (.resolved dest1 (.follow next)),
     .attempt req2 n2 (.ok resp2)] => do
      let u1Ok ← checkEq s!"{label}: trace event 1 request URL is {initialUrl.render}"
        initialUrl req1.url
      let n1Ok ← checkEq s!"{label}: trace event 1 attempt number is 1" 1 n1
      let s1Ok ← checkEq s!"{label}: trace event 1 attempt status is {initialStatus}"
        initialStatus resp1.status.code
      let r1Ok ← checkEq s!"{label}: trace event 2 redirect request URL is {initialUrl.render}"
        initialUrl rreq1.url
      let rsOk ← checkEq s!"{label}: trace event 2 redirect status is {initialStatus}"
        initialStatus rresp1.status.code
      let locOk ← checkEq s!"{label}: trace event 2 raw Location is {reprStr expectedLocation}"
        expectedLocation loc1
      let destOk ← checkEq
        s!"{label}: trace event 2 resolved destination equals the Location-derived URL"
        expectedDestination dest1
      let nextOk ← checkEq
        s!"{label}: trace event 2 follow request URL equals the resolved destination"
        expectedDestination next.request.url
      let u2Ok ← checkEq
        s!"{label}: trace event 3 attempt request URL equals the resolved destination"
        expectedDestination req2.url
      let n2Ok ← checkEq s!"{label}: trace event 3 attempt number is 1" 1 n2
      let s2Ok ← checkEq s!"{label}: trace event 3 attempt status is {finalStatus}"
        finalStatus resp2.status.code
      let b2Ok ← checkEqBytes
        s!"{label}: trace event 3 attempt body is exactly {describeBytes finalBody}"
        finalBody resp2.body
      pure (u1Ok && n1Ok && s1Ok && r1Ok && rsOk && locOk && destOk && nextOk
        && u2Ok && n2Ok && s2Ok && b2Ok)
  | _ => do
      reportFailure label
        s!"expected attempt(1), redirect(.resolved ... .follow next), attempt(1); got {describeTrace trace}"
      pure false

/-- Row `redirect-cross-authority`: a redirect from listener 1 to a cross-authority destination on
listener 2 closes the first session, resolves `dest.test` through `Config.resolver`, opens a new
session on listener 2, and returns that authority's 200/`cross-final`, with the peer's accept/end
records interleaved close-before-open. -/
def checkCrossAuthorityRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := "redirect-cross-authority"
  let crossOk ← withRecordingPeer executable "redirect-cross-authority" label 2 fun peer => do
    let p1 := peer.ports.toList.headD 0
    let p2 := (peer.ports.toList.drop 1).headD 0
    let log ← IO.mkRef ({} : ResolverLog)
    let expectedRecords := #[LeanIn.Net.Resolved.ofAddress (peerAddress p2)]
    let resolver := servingResolver log expectedRecords
    let config : Config := { clientKind := .pinned, resolver := resolver }
    let initialUrl := routeUrl p1 "/cross"
    let request : Request := { method := .get, url := initialUrl }
    let (trace, outcome) ← redirectRouteWithConfig lp executor config p1 {} request
    let responseOk ← checkRouteResponse label 200 "cross-final".toUTF8 outcome
    let accept1Ok ← checkAcceptEvent s!"{label}: peer event 1" 1 (← peer.nextEvent)
    let done1Ok ← checkDoneEvent s!"{label}: peer event 2" 1 1 #["/cross"] (← peer.nextEvent)
    let accept2Ok ← checkAcceptEvent s!"{label}: peer event 3" 2 (← peer.nextEvent)
    let done2Ok ← checkDoneEvent s!"{label}: peer event 4" 2 2 #["/final"] (← peer.nextEvent)
    let expectedLocation := s!"http://dest.test:{p2}/final"
    let expectedDestination : Url :=
      { scheme := "http", host := "dest.test", port := some p2, path := "/final" }
    let traceOk ← checkHopRedirectTrace s!"{label}: trace" initialUrl 302 expectedLocation
      expectedDestination 200 "cross-final".toUTF8 trace
    let logState ← log.get
    let resolverOk ← checkResolverLookup s!"{label}: resolver" logState "dest.test"
      expectedRecords
    pure (responseOk && accept1Ok && done1Ok && accept2Ok && done2Ok && traceOk && resolverOk)
  let controlLabel := "redirect-cross-authority near-miss control"
  let controlOk ← withPeer executable "redirect-control" controlLabel fun peer => do
    let request := routeRequest peer.port "/near-miss"
    let (_, outcome) ← redirectRoute lp executor peer.port {} request
    let responseOk ← checkRouteResponse controlLabel 200 "ok".toUTF8 outcome
    let record ← peer.nextRecord
    let recordOk ← checkPeerRecord s!"{controlLabel}: peer" record 1 1 #["/near-miss"]
    pure (responseOk && recordOk)
  pure (crossOk && controlOk)

/-- Row `redirect-origin-rules`: one peer process and one resolver instance across two phases.
Phase 1 shifts only scheme and host case in `Location` and stays on one accepted connection with
zero resolver lookups. Phase 2 changes the port, so the old session ends before the resolved
second connection opens and the resolver records exactly one lookup for `localhost`. -/
def checkOriginRulesRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := "redirect-origin-rules"
  withRecordingPeer executable "redirect-origin-rules" label 2 fun peer => do
    let p1 := peer.ports.toList.headD 0
    let p2 := (peer.ports.toList.drop 1).headD 0
    let log ← IO.mkRef ({} : ResolverLog)
    let expectedRecords := #[LeanIn.Net.Resolved.ofAddress (peerAddress p2)]
    let resolver := servingResolver log expectedRecords
    let config : Config := { clientKind := .pinned, resolver := resolver }
    -- Phase 1: case-shifted scheme and host on the same port stay same-origin.
    let phase1Url : Url :=
      { scheme := "http", host := "localhost", port := some p1, path := "/same" }
    let (trace1, outcome1) ← redirectRouteWithConfig lp executor config p1 {}
      { method := .get, url := phase1Url }
    let response1Ok ← checkRouteResponse (label ++ " phase 1") 200 "same-final".toUTF8 outcome1
    let accept1Ok ← checkAcceptEvent s!"{label}: phase 1 event 1" 1 (← peer.nextEvent)
    let done1Ok ← checkDoneEvent s!"{label}: phase 1 event 2" 1 1
      #["/same", "/next-same"] (← peer.nextEvent)
    let phase1Location := s!"HTTP://LOCALHOST:{p1}/next-same"
    let phase1Destination : Url :=
      { scheme := "HTTP", host := "LOCALHOST", port := some p1, path := "/next-same" }
    let trace1Ok ← checkHopRedirectTrace (label ++ " phase 1 trace") phase1Url 302
      phase1Location phase1Destination 200 "same-final".toUTF8 trace1
    let logAfterPhase1 ← log.get
    let phase1ResolverOk ← checkResolverZero (label ++ " phase 1 resolver") logAfterPhase1
    -- Phase 2: a port change crosses origins through the same resolver instance.
    let phase2Url : Url :=
      { scheme := "http", host := "localhost", port := some p1, path := "/port" }
    let (trace2, outcome2) ← redirectRouteWithConfig lp executor config p1 {}
      { method := .get, url := phase2Url }
    let response2Ok ← checkRouteResponse (label ++ " phase 2") 200 "port-final".toUTF8 outcome2
    let accept2Ok ← checkAcceptEvent s!"{label}: phase 2 event 1" 2 (← peer.nextEvent)
    let done2Ok ← checkDoneEvent s!"{label}: phase 2 event 2" 2 2 #["/port"] (← peer.nextEvent)
    let accept3Ok ← checkAcceptEvent s!"{label}: phase 2 event 3" 3 (← peer.nextEvent)
    let done3Ok ← checkDoneEvent s!"{label}: phase 2 event 4" 3 3 #["/next-port"]
      (← peer.nextEvent)
    let phase2Location := s!"http://localhost:{p2}/next-port"
    let phase2Destination : Url :=
      { scheme := "http", host := "localhost", port := some p2, path := "/next-port" }
    let trace2Ok ← checkHopRedirectTrace (label ++ " phase 2 trace") phase2Url 302
      phase2Location phase2Destination 200 "port-final".toUTF8 trace2
    let logAfterPhase2 ← log.get
    let phase2ResolverOk ← checkResolverLookup (label ++ " phase 2 resolver") logAfterPhase2
      "localhost" expectedRecords
    pure (response1Ok && accept1Ok && done1Ok && trace1Ok && phase1ResolverOk
      && response2Ok && accept2Ok && done2Ok && accept3Ok && done3Ok && trace2Ok
      && phase2ResolverOk)

/-- Row `redirect-scheme-unsupported`: an `https` destination is refused as the typed
`.stream (.transport (.connectFailed ...))` naming the scheme, with one peer request and zero
resolver lookups; the in-run cross-authority lookup is the affirmative control. -/
def checkSchemeUnsupportedRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) (affirmativeControl : Bool) :
    IO Bool := do
  let label := "redirect-scheme-unsupported"
  withRecordingPeer executable "redirect-scheme-unsupported" label 1 fun peer => do
    let p1 := peer.ports.toList.headD 0
    let log ← IO.mkRef ({} : ResolverLog)
    let resolver := servingResolver log #[LeanIn.Net.Resolved.ofAddress (peerAddress p1)]
    let config : Config := { clientKind := .pinned, resolver := resolver }
    let request := routeRequest p1 "/secure"
    let (_trace, outcome) ← redirectRouteWithConfig lp executor config p1 {} request
    let errorOk ← match outcome with
      | .error (.stream (.transport (.connectFailed detail))) => do
          IO.println
            s!"PASS {label}: the route returns RedirectFailure.stream (.transport (.connectFailed ...))"
          checkThat
            s!"{label}: the refusal detail names the unsupported scheme"
            s!"the detail was {reprStr detail}"
            (detail.contains "scheme" && detail.contains "https")
      | other => do
          reportFailure label
            s!"expected RedirectFailure.stream (.transport (.connectFailed ...)) naming the scheme, got {describeRedirectOutcome other}"
          pure false
    let acceptOk ← checkAcceptEvent s!"{label}: peer event 1" 1 (← peer.nextEvent)
    let doneOk ← checkDoneEvent s!"{label}: peer event 2" 1 1 #["/secure"] (← peer.nextEvent)
    let logState ← log.get
    let zeroOk ← checkResolverZero s!"{label}: resolver" logState
    let controlOk ← checkThat
      s!"{label}: affirmative control records a resolver lookup in the same run"
      "the in-run redirect-cross-authority row did not report a passing resolver lookup"
      affirmativeControl
    pure (errorOk && acceptOk && doneOk && zeroOk && controlOk)

/-- Row `redirect-off-owner-refused`: a plain OS thread that is not the carrier loop's owner calls
the route and receives the typed owner-thread refusal, recording no connection on the peer; the
owner thread then calls the route against the same peer and its DONE record arrives. -/
def checkOffOwnerRefusedRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := "redirect-off-owner-refused"
  withPeer executable "redirect-control" label fun peer => do
    let config : Config := { clientKind := .pinned }
    let offOwnerTask ← IO.asTask (do
        let (_, outcome) ← redirectRouteWithConfig lp executor config peer.port {}
          (routeRequest peer.port "/off-owner")
        pure outcome) _root_.Task.Priority.dedicated
    let joined ← IO.wait offOwnerTask
    let offOwnerOk ← match joined with
      | .error error => do
          reportFailure s!"{label}: the off-owner call" s!"the off-owner route call threw: {error}"
          pure false
      | .ok (.error (.stream (.transport (.connectFailed detail)))) => do
          IO.println
            s!"PASS {label}: the off-owner route returns RedirectFailure.stream (.transport (.connectFailed ...))"
          checkThat
            s!"{label}: the refusal detail names the carrier-loop owner-thread precondition"
            s!"the detail was {reprStr detail}"
            (detail.contains "carrier loop" && detail.contains "owning thread"
              && detail.contains "withCarrierLoop")
      | .ok other => do
          reportFailure label
            s!"expected RedirectFailure.stream (.transport (.connectFailed ...)) naming the owner-thread precondition, got {describeRedirectOutcome other}"
          pure false
    let (_, ownerOutcome) ← redirectRouteWithConfig lp executor config peer.port {}
      (routeRequest peer.port "/owner-control")
    let ownerOk ← checkRouteResponse (label ++ " owner control") 200 "ok".toUTF8 ownerOutcome
    let record ← peer.nextRecord
    let recordOk ← checkPeerRecord s!"{label}: owner control peer" record 1 1 #["/owner-control"]
    pure (offOwnerOk && ownerOk && recordOk)

/-! ## Tracked peer request rows, resolver chains, and streamed-body sources -/

/-- One HEAD event the peer printed on receiving an HTTP/2 request HEADERS frame. -/
structure RequestHead where
  connection : Nat
  ordinal : Nat
  method : String
  path : String

/-- One completed request the peer printed when the request side reached END_STREAM: the request
line fields, the accumulated body octets, and the six watched fields (`none` when absent). -/
structure RequestRecord where
  connection : Nat
  ordinal : Nat
  method : String
  path : String
  octets : Nat
  body : ByteArray
  authority : Option String
  contentLength : Option String
  transferEncoding : Option String
  authorization : Option String
  cookie : Option String
  proxyAuthorization : Option String

/-- One early-response DATA count the peer printed before its `DONE` line: nonempty DATA frames
received on the request's stream before the response and after the response until connection end. -/
structure EarlyData where
  connection : Nat
  ordinal : Nat
  requestDataFrames : Nat
  postResponseDataFrames : Nat

inductive TrackedEvent where
  | accept (ordinal : Nat)
  | done (record : PeerRecord)
  | head (head : RequestHead)
  | request (record : RequestRecord)
  | earlyData (record : EarlyData)

structure TrackedPeer where
  ports : Array Nat
  nextLine : IO String
  stop : IO Unit

def parseTrackedNat (label what text : String) : Except String Nat :=
  match text.toNat? with
  | some value => pure value
  | none => throw s!"{label}: the peer printed a non-decimal {what} {reprStr text}"

def splitPair (label marker text : String) : Except String (String × String) :=
  match text.splitOn marker with
  | [left, right] => pure (left, right)
  | _ => throw s!"{label}: expected exactly one {reprStr marker} separator in {reprStr text}"

def hexNibble (c : Char) : Option Nat :=
  let n := c.toNat
  if 48 ≤ n && n ≤ 57 then some (n - 48)
  else if 97 ≤ n && n ≤ 102 then some (n - 87)
  else if 65 ≤ n && n ≤ 70 then some (n - 55)
  else none

def decodeHexBody (label hex : String) : Except String ByteArray := do
  if hex == "-" then pure ByteArray.empty
  else
    let chars := hex.toList
    if chars.length % 2 != 0 then
      throw s!"{label}: the peer printed an odd-length body hex {reprStr hex}"
    let rec decode (remaining : List Char) (acc : Array UInt8) :
        Except String (Array UInt8) :=
      match remaining with
      | [] => pure acc
      | high :: low :: rest =>
          match hexNibble high, hexNibble low with
          | some h, some l => decode rest (acc.push (UInt8.ofNat (h * 16 + l)))
          | _, _ => throw s!"{label}: the peer printed an invalid hex body {reprStr hex}"
      | _ => throw s!"{label}: the peer printed an odd-length body hex {reprStr hex}"
    let bytes ← decode chars #[]
    pure (ByteArray.mk bytes)

def watchedValue (text : String) : Option String :=
  if text == "-" then none else some text

def parseHeadLine (label line : String) : Except String RequestHead := do
  match (line.splitOn " ").filter (fun token => !token.isEmpty) with
  | ["HEAD", connectionText, ordinalText, method, path] =>
      let connection ← parseTrackedNat label "connection ordinal" connectionText
      let ordinal ← parseTrackedNat label "request ordinal" ordinalText
      pure { connection := connection, ordinal := ordinal, method := method, path := path }
  | _ => throw s!"{label}: the peer printed a malformed HEAD line {reprStr line}"

def parseRequestLine (label line : String) : Except String RequestRecord := do
  let (beforeAuthority, afterAuthority) ← splitPair label " :authority=" line
  let tokens := (beforeAuthority.splitOn " ").filter (fun token => !token.isEmpty)
  match tokens with
  | ["REQ", connectionText, ordinalText, method, path, octetsText, hexText] =>
      let connection ← parseTrackedNat label "connection ordinal" connectionText
      let ordinal ← parseTrackedNat label "request ordinal" ordinalText
      let octets ← parseTrackedNat label "request body octets" octetsText
      let body ← decodeHexBody label hexText
      let (authorityText, rest1) ← splitPair label " content-length=" afterAuthority
      let (contentLengthText, rest2) ← splitPair label " transfer-encoding=" rest1
      let (transferEncodingText, rest3) ← splitPair label " authorization=" rest2
      let (authorizationText, rest4) ← splitPair label " cookie=" rest3
      let (cookieText, proxyAuthorizationText) ←
        splitPair label " proxy-authorization=" rest4
      pure {
        connection := connection
        ordinal := ordinal
        method := method
        path := path
        octets := octets
        body := body
        authority := watchedValue authorityText
        contentLength := watchedValue contentLengthText
        transferEncoding := watchedValue transferEncodingText
        authorization := watchedValue authorizationText
        cookie := watchedValue cookieText
        proxyAuthorization := watchedValue proxyAuthorizationText }
  | _ => throw s!"{label}: the peer printed a malformed REQ line {reprStr line}"

def parseEarlyLine (label line : String) : Except String EarlyData := do
  match (line.splitOn " ").filter (fun token => !token.isEmpty) with
  | ["EARLY", connectionText, ordinalText, requestText, postText] =>
      let connection ← parseTrackedNat label "connection ordinal" connectionText
      let ordinal ← parseTrackedNat label "request ordinal" ordinalText
      let requestDataFrames ← parseTrackedNat label "request DATA frame count" requestText
      let postResponseDataFrames ←
        parseTrackedNat label "post-response DATA frame count" postText
      pure {
        connection := connection
        ordinal := ordinal
        requestDataFrames := requestDataFrames
        postResponseDataFrames := postResponseDataFrames }
  | _ => throw s!"{label}: the peer printed a malformed EARLY line {reprStr line}"

def parseTrackedEvent (label line : String) : Except String TrackedEvent :=
  let text := line.trimAscii.toString
  if text.startsWith "HEAD " then
    match parseHeadLine label text with
    | .ok head => pure (.head head)
    | .error detail => throw detail
  else if text.startsWith "REQ " then
    match parseRequestLine label text with
    | .ok record => pure (.request record)
    | .error detail => throw detail
  else if text.startsWith "ACCEPT " then
    match (text.drop 7).toString.toNat? with
    | some ordinal => pure (.accept ordinal)
    | none => throw s!"{label}: the peer printed a malformed ACCEPT line {reprStr text}"
  else if text.startsWith "EARLY " then
    match parseEarlyLine label text with
    | .ok record => pure (.earlyData record)
    | .error detail => throw detail
  else
    match parsePeerRecord text with
    | .ok record => pure (.done record)
    | .error detail => throw s!"{label}: unrecognized peer line {reprStr text}: {detail}"

def parsePortLine (text : String) : Option (Array Nat) :=
  let tokens := ((text.splitOn " ").filter fun token => !token.isEmpty)
  match tokens with
  | ["PORT", p1] =>
      match parsePortToken p1 with
      | some port => some #[port]
      | none => none
  | ["PORT", p1, p2] =>
      match parsePortToken p1, parsePortToken p2 with
      | some first, some second => some #[first, second]
      | _, _ => none
  | _ => none

/-- Start a peer in a tracked request-recording mode, reading its `PORT ...` readiness line and
exposing its raw event lines. The peer is reaped on failure and on `stop`. -/
def startTrackedPeer (executable mode : String) (expectedPorts : Nat) : IO TrackedPeer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[mode]
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let reap : IO Unit := do
    try child.kill catch _ => pure ()
    try
      let _ ← child.wait
      pure ()
    catch _ => pure ()
  try
    let line ← readLineFrom child.stdout 128
    let text := line.trimAscii.toString
    match parsePortLine text with
    | some ports =>
        if ports.size != expectedPorts then do
          reap
          throw (IO.userError
            s!"the loopback redirect peer printed {reprStr text}, which reported {ports.size} port(s) instead of {expectedPorts}")
        else do
          let stopped ← Std.Mutex.new false
          let stop : IO Unit := do
            let first ← stopped.atomically do
              let already ← get
              if already then
                return false
              else do
                set true
                return true
            if first then reap
          pure { ports := ports, nextLine := readLineFrom child.stdout 4096, stop := stop }
    | none =>
        reap
        throw (IO.userError
          s!"the loopback redirect peer printed {reprStr text} instead of a `PORT ...` readiness line")
  catch error =>
    reap
    throw error

def withTrackedPeer (executable mode label : String) (portCount : Nat)
    (body : TrackedPeer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startTrackedPeer executable mode portCount))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback redirect peer in mode {mode} failed: {error}"
      pure none
  match peer? with
  | none => pure false
  | some peer => do
    let result ←
      try body peer
      catch error => do
        reportFailure label s!"the scenario threw: {error}"
        pure false
    peer.stop
    pure result

partial def readEventsUntilDoneAux (label : String) (peer : TrackedPeer)
    (events : Array TrackedEvent) (doneCount expectedDone : Nat) :
    IO (Array TrackedEvent) := do
  if doneCount >= expectedDone then pure events
  else do
    let line ← peer.nextLine
    if line.isEmpty then
      throw (IO.userError
        s!"{label}: the peer closed stdout after {doneCount} DONE record(s), before {expectedDone}")
    let event ← match parseTrackedEvent label line with
      | .ok event => pure event
      | .error detail => throw (IO.userError detail)
    let nextDone ← match event with
      | .done _ => pure (doneCount + 1)
      | _ => pure doneCount
    readEventsUntilDoneAux label peer (events.push event) nextDone expectedDone

def readEventsUntilDone (label : String) (peer : TrackedPeer) (expectedDone : Nat) :
    IO (Array TrackedEvent) :=
  readEventsUntilDoneAux label peer #[] 0 expectedDone

def requestEvents (events : Array TrackedEvent) : Array RequestRecord :=
  events.filterMap (fun event =>
    match event with
    | .request record => some record
    | _ => none)

def headEvents (events : Array TrackedEvent) : Array RequestHead :=
  events.filterMap (fun event =>
    match event with
    | .head head => some head
    | _ => none)

def earlyDataEvents (events : Array TrackedEvent) : Array EarlyData :=
  events.filterMap (fun event =>
    match event with
    | .earlyData record => some record
    | _ => none)

def describeRequestRecord (record : RequestRecord) : String :=
  s!"REQ {record.connection} {record.ordinal} {record.method} {record.path} octets={record.octets}"

def describeRequestRecords (records : List RequestRecord) : String :=
  "[" ++ String.intercalate ", " (records.map describeRequestRecord) ++ "]"

/-- The expected request-record fields for one peer `REQ` line; an outer `none` skips a field and
`some none` asserts the watched field was absent. -/
structure RequestExpectation where
  label : String
  connection : Nat
  ordinal : Nat
  method : String
  path : String
  octets : Option Nat := none
  body : Option ByteArray := none
  authority : Option (Option String) := none
  contentLength : Option (Option String) := none
  transferEncoding : Option (Option String) := none
  authorization : Option (Option String) := none
  cookie : Option (Option String) := none
  proxyAuthorization : Option (Option String) := none

def checkOptionalWatched (label name : String) (expected : Option (Option String))
    (actual : Option String) : IO Bool :=
  match expected with
  | none => pure true
  | some none =>
      checkThat s!"{label}: watched {name} is absent"
        s!"expected absent, got {reprStr actual}" actual.isNone
  | some (some value) =>
      checkEq s!"{label}: watched {name} is {reprStr value}" (some value) actual

def checkRequestExpectation (events : Array TrackedEvent)
    (expectation : RequestExpectation) : IO Bool := do
  let label := expectation.label
  let requests := requestEvents events
  let matching := requests.filter fun record =>
    record.connection == expectation.connection && record.ordinal == expectation.ordinal
      && record.method == expectation.method && record.path == expectation.path
  match matching.toList with
  | [record] => do
      let mut ok := true
      match expectation.octets with
      | some expected =>
          ok := (← checkEq s!"{label}: REQ body octets is {expected}"
            expected record.octets) && ok
      | none => pure ()
      match expectation.body with
      | some expectedBody =>
          ok := (← checkEqBytes s!"{label}: REQ body bytes are exactly the expected octets"
            expectedBody record.body) && ok
      | none => pure ()
      ok := (← checkOptionalWatched label ":authority" expectation.authority
        record.authority) && ok
      ok := (← checkOptionalWatched label "content-length" expectation.contentLength
        record.contentLength) && ok
      ok := (← checkOptionalWatched label "transfer-encoding" expectation.transferEncoding
        record.transferEncoding) && ok
      ok := (← checkOptionalWatched label "authorization" expectation.authorization
        record.authorization) && ok
      ok := (← checkOptionalWatched label "cookie" expectation.cookie record.cookie) && ok
      ok := (← checkOptionalWatched label "proxy-authorization"
        expectation.proxyAuthorization record.proxyAuthorization) && ok
      pure ok
  | other => do
      reportFailure label
        s!"expected exactly one REQ line for connection {expectation.connection} request {expectation.ordinal} {expectation.method} {reprStr expectation.path}; got {other.length} matching among {describeRequestRecords requests.toList}"
      pure false

def requestHeaders (label : String) (pairs : List (String × String)) : IO (Array Header) := do
  let mut headers : Array Header := #[]
  for pair in pairs do
    match Header.of? pair.1 pair.2 with
    | .ok header => headers := headers.push header
    | .error error =>
        throw (IO.userError
          s!"{label}: header {reprStr pair.1} is not constructible: {reprStr error}")
  pure headers

/-- A one-shot gate the contract's own body source waits on, released by the peer event reader. -/
structure SourceGate where
  decided : Std.Mutex Bool
  cv : Std.Condvar

def SourceGate.new : IO SourceGate := do
  pure { decided := ← Std.Mutex.new false, cv := ← Std.Condvar.new }

def SourceGate.release (gate : SourceGate) : IO Unit :=
  gate.decided.atomically do
    set true
    gate.cv.notifyAll

def SourceGate.wait (gate : SourceGate) : IO Unit :=
  gate.decided.atomicallyOnce gate.cv
    (pred := do pure (← get))
    (k := pure ())

def SourceGate.isClosed (gate : SourceGate) : IO Bool :=
  gate.decided.atomically do pure (!(← get))

structure SourceCounters where
  openReaderCount : IO.Ref Nat

/-- A contract-owned body source over `pieces`, declaring their exact total length, whose
`openReader` calls are counted. When `gate?` is present, each cursor's first pull waits on the
gate until released. -/
def countedBodySource (gate? : Option SourceGate) (pieces : Array ByteArray) :
    IO (Http.BodySource × SourceCounters) := do
  let openReaderCount ← IO.mkRef (0 : Nat)
  let total := pieces.foldl (fun acc piece => acc + piece.size) 0
  let source : Http.BodySource :=
    { length := some total
      openReader := do
        openReaderCount.modify (· + 1)
        let cursor ← IO.mkRef (0 : Nat)
        pure {
          next := do
            let index ← cursor.get
            cursor.set (index + 1)
            match pieces[index]? with
            | some piece => do
                match gate? with
                | some gate => if index == 0 then gate.wait
                | none => pure ()
                pure (.piece piece)
            | none => pure .end } }
  pure (source, { openReaderCount := openReaderCount })

structure PeerLogState where
  lines : Array String := #[]
  headCount : Nat := 0
  doneCount : Nat := 0

structure PeerLog where
  state : Std.Mutex PeerLogState
  cv : Std.Condvar

def PeerLog.new : IO PeerLog := do
  pure { state := ← Std.Mutex.new ({} : PeerLogState), cv := ← Std.Condvar.new }

def PeerLog.recordLine (log : PeerLog) (line : String) : IO Nat :=
  log.state.atomically do
    let st ← get
    let headCount := if line.startsWith "HEAD " then st.headCount + 1 else st.headCount
    let doneCount := if line.startsWith "DONE " then st.doneCount + 1 else st.doneCount
    set { st with
      lines := st.lines.push line
      headCount := headCount
      doneCount := doneCount }
    log.cv.notifyAll
    pure headCount

def PeerLog.waitDone (log : PeerLog) (expected : Nat) : IO Unit := do
  let _ ← log.state.atomicallyOnce log.cv
    (pred := do pure ((← get).doneCount >= expected))
    (k := do pure ())
  pure ()

def PeerLog.lines (log : PeerLog) : IO (Array String) :=
  log.state.atomically do pure (← get).lines

/-- Read the peer's event stream until one `DONE` line, recording each line in `log` and
releasing `gate` when the second `HEAD` line arrives. No clock participates. -/
partial def peerLogReaderLoop (peer : TrackedPeer) (gate : SourceGate) (log : PeerLog) :
    IO Unit := do
  let line ← peer.nextLine
  if line.isEmpty then pure ()
  else do
    let trimmed := line.trimAscii.toString
    let headCount ← log.recordLine trimmed
    if trimmed.startsWith "HEAD " && headCount == 2 then
      gate.release
    if trimmed.startsWith "DONE " then pure ()
    else peerLogReaderLoop peer gate log

def parseTrackedEvents (label : String) (lines : Array String) : IO (Array TrackedEvent) := do
  let mut events : Array TrackedEvent := #[]
  for line in lines do
    match parseTrackedEvent label line with
    | .ok event => events := events.push event
    | .error detail => throw (IO.userError detail)
  pure events

def checkBlockedTrace (label : String) (initialUrl : Url) (rawReference : String)
    (destination : Url) (trace : Array RedirectTrace) : IO Bool := do
  match trace.toList with
  | [.attempt req1 n1 (.ok resp1), .redirect rreq rresp loc (.blocked dest)] => do
      let attemptUrlOk ← checkEq s!"{label}: trace event 1 attempt URL is {initialUrl.render}"
        initialUrl req1.url
      let attemptNumberOk ← checkEq s!"{label}: trace event 1 attempt number is 1" 1 n1
      let attemptStatusOk ← checkEq s!"{label}: trace event 1 attempt status is 307"
        307 resp1.status.code
      let redirectUrlOk ← checkEq s!"{label}: trace event 2 request URL is {initialUrl.render}"
        initialUrl rreq.url
      let redirectStatusOk ← checkEq s!"{label}: trace event 2 response status is 307"
        307 rresp.status.code
      let locationOk ← checkEq s!"{label}: trace event 2 raw Location is {reprStr rawReference}"
        rawReference loc
      let destinationOk ← checkEq
        s!"{label}: trace event 2 blocked destination equals the resolved target URL"
        destination dest
      pure (attemptUrlOk && attemptNumberOk && attemptStatusOk && redirectUrlOk
        && redirectStatusOk && locationOk && destinationOk)
  | _ => do
      reportFailure label
        s!"expected exactly attempt(number 1), redirect(.blocked {reprStr rawReference}) with no second attempt; got {describeTrace trace}"
      pure false

/-- Row `redirect-credentials`: a same-origin hop then a cross-authority hop through the
controlled resolver carries all three credential fields on hop 2 and none on hop 3, with each
hop's `:authority` derived from its destination URL. -/
def checkCredentialRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := "redirect-credentials"
  let authorizationValue := "Bearer tok-1"
  let cookieValue := "k=v"
  let proxyAuthorizationValue := "Basic p"
  let hostValue := "original.test"
  withTrackedPeer executable "redirect-credential-chain" label 2 fun peer => do
    let p1 := peer.ports.toList.headD 0
    let p2 := (peer.ports.toList.drop 1).headD 0
    let log ← IO.mkRef ({} : ResolverLog)
    let expectedRecords := #[LeanIn.Net.Resolved.ofAddress (peerAddress p2)]
    let resolver := servingResolver log expectedRecords
    let config : Config := { clientKind := .pinned, resolver := resolver }
    let headers ← requestHeaders label [
      ("Authorization", authorizationValue),
      ("Cookie", cookieValue),
      ("Proxy-Authorization", proxyAuthorizationValue),
      ("Host", hostValue) ]
    let initialUrl := routeUrl p1 "/cred"
    let request : Request := { method := .get, url := initialUrl, headers := headers }
    let (trace, outcome) ← redirectRouteWithConfig lp executor config p1 {} request
    let responseOk ← checkRouteResponse label 200 "cred-final".toUTF8 outcome
    let events ← readEventsUntilDone label peer 2
    let midUrl := routeUrl p1 "/cred-mid"
    let finalUrl : Url :=
      { scheme := "http", host := "dest.test", port := some p2, path := "/cred-final" }
    let midLocation := "/cred-mid"
    let finalLocation := s!"http://dest.test:{p2}/cred-final"
    let hop2Ok ← checkRequestExpectation events {
      label := label ++ " hop 2"
      connection := 1
      ordinal := 2
      method := "GET"
      path := "/cred-mid"
      authority := some (some s!"127.0.0.1:{p1}")
      authorization := some (some authorizationValue)
      cookie := some (some cookieValue)
      proxyAuthorization := some (some proxyAuthorizationValue) }
    let hop3Ok ← checkRequestExpectation events {
      label := label ++ " hop 3"
      connection := 2
      ordinal := 1
      method := "GET"
      path := "/cred-final"
      authority := some (some s!"dest.test:{p2}")
      authorization := some none
      cookie := some none
      proxyAuthorization := some none }
    let traceOk ← match trace.toList with
      | [.attempt req1 n1 (.ok resp1),
         .redirect rreq1 rresp1 loc1 (.resolved dest1 (.follow next1)),
         .attempt req2 n2 (.ok resp2),
         .redirect rreq2 rresp2 loc2 (.resolved dest2 (.follow next2)),
         .attempt req3 n3 (.ok resp3)] => do
          let e1 ← checkAttemptEvent s!"{label}: trace event 1" req1 n1 initialUrl
          let s1 ← checkEq s!"{label}: trace event 1 response status is 302"
            302 resp1.status.code
          let r1 ← checkResolvedRedirect s!"{label}: trace event 2" rreq1 rresp1 loc1 dest1
            initialUrl midLocation midUrl
          let next1Ok ← checkEq s!"{label}: trace event 2 follow request URL is {midUrl.render}"
            midUrl next1.request.url
          let e2 ← checkAttemptEvent s!"{label}: trace event 3" req2 n2 midUrl
          let s2 ← checkEq s!"{label}: trace event 3 response status is 302"
            302 resp2.status.code
          let r2 ← checkResolvedRedirect s!"{label}: trace event 4" rreq2 rresp2 loc2 dest2
            midUrl finalLocation finalUrl
          let next2Ok ← checkEq
            s!"{label}: trace event 4 follow request URL is {finalUrl.render}"
            finalUrl next2.request.url
          let e3 ← checkAttemptEvent s!"{label}: trace event 5" req3 n3 finalUrl
          let s3 ← checkEq s!"{label}: trace event 5 response status is 200"
            200 resp3.status.code
          let b3 ← checkEqBytes s!"{label}: trace event 5 response body is cred-final"
            "cred-final".toUTF8 resp3.body
          pure (e1 && s1 && r1 && next1Ok && e2 && s2 && r2 && next2Ok && e3 && s3 && b3)
      | _ => do
          reportFailure label
            s!"expected attempt(1), redirect(.resolved /cred-mid), attempt(1), redirect(.resolved dest.test), attempt(1); got {describeTrace trace}"
          pure false
    let logState ← log.get
    let resolverOk ← checkResolverLookup s!"{label}: resolver" logState "dest.test"
      expectedRecords
    pure (responseOk && hop2Ok && hop3Ok && traceOk && resolverOk)

/-- Run one buffered-body redirect chain against `peer`: one route call, the expected final
response, one connection's DONE line, and the expected per-hop request records. -/
def runBufferedRedirectChain (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (peer : TrackedPeer) (port : Nat) (label : String)
    (request : Request) (expectedStatus : Nat) (expectedBody : ByteArray)
    (expectations : Array RequestExpectation) : IO Bool := do
  let (_, outcome) ← redirectRoute lp executor port {} request
  let responseOk ← checkRouteResponse label expectedStatus expectedBody outcome
  let events ← readEventsUntilDone label peer 1
  let mut expectationsOk := true
  for expectation in expectations do
    let ok ← checkRequestExpectation events expectation
    expectationsOk := ok && expectationsOk
  pure (responseOk && expectationsOk)

/-- Row `redirect-replay-buffered`: five buffered-body chains in one peer process. 302 and 303
drop the POST body and framing fields, 303 keeps HEAD, and 307 and 308 preserve method, body and
explicit content-length. -/
def checkReplayBufferedRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := "redirect-replay-buffered"
  let postBody : ByteArray := "post-body".toUTF8
  let contentLength := toString postBody.size
  withTrackedPeer executable "redirect-replay-buffered" label 1 fun peer => do
    let port := peer.ports.toList.headD 0
    let postHeaders ← requestHeaders label [("Content-Length", contentLength)]
    let authorityValue := s!"127.0.0.1:{port}"
    let post302Request : Request := {
      method := .post, url := routeUrl port "/post302", headers := postHeaders, body := postBody }
    let post302Ok ← runBufferedRedirectChain lp executor peer port
      (label ++ " /post302") post302Request 200 "final-302".toUTF8 #[
        { label := label ++ " /post302 hop 1", connection := 1, ordinal := 1,
          method := "POST", path := "/post302", octets := some postBody.size,
          body := some postBody, contentLength := some (some contentLength),
          authority := some (some authorityValue) },
        { label := label ++ " /post302 hop 2", connection := 1, ordinal := 2,
          method := "GET", path := "/post302-final", octets := some 0,
          body := some ByteArray.empty, contentLength := some none,
          transferEncoding := some none } ]
    let post303Request : Request := {
      method := .post, url := routeUrl port "/post303", headers := postHeaders, body := postBody }
    let post303Ok ← runBufferedRedirectChain lp executor peer port
      (label ++ " /post303") post303Request 200 "final-303".toUTF8 #[
        { label := label ++ " /post303 hop 1", connection := 2, ordinal := 1,
          method := "POST", path := "/post303", octets := some postBody.size,
          body := some postBody, contentLength := some (some contentLength) },
        { label := label ++ " /post303 hop 2", connection := 2, ordinal := 2,
          method := "GET", path := "/post303-final", octets := some 0,
          body := some ByteArray.empty, contentLength := some none,
          transferEncoding := some none } ]
    let head303Request : Request := {
      method := .head, url := routeUrl port "/head303" }
    let head303Ok ← runBufferedRedirectChain lp executor peer port
      (label ++ " /head303") head303Request 200 ByteArray.empty #[
        { label := label ++ " /head303 hop 2", connection := 3, ordinal := 2,
          method := "HEAD", path := "/head303-final", octets := some 0 } ]
    let post307Request : Request := {
      method := .post, url := routeUrl port "/post307", headers := postHeaders, body := postBody }
    let post307Ok ← runBufferedRedirectChain lp executor peer port
      (label ++ " /post307") post307Request 200 "final-307".toUTF8 #[
        { label := label ++ " /post307 hop 1", connection := 4, ordinal := 1,
          method := "POST", path := "/post307", octets := some postBody.size,
          body := some postBody, contentLength := some (some contentLength) },
        { label := label ++ " /post307 hop 2", connection := 4, ordinal := 2,
          method := "POST", path := "/post307-final", octets := some postBody.size,
          body := some postBody, contentLength := some (some contentLength) } ]
    let post308Request : Request := {
      method := .post, url := routeUrl port "/post308", headers := postHeaders, body := postBody }
    let post308Ok ← runBufferedRedirectChain lp executor peer port
      (label ++ " /post308") post308Request 200 "final-308".toUTF8 #[
        { label := label ++ " /post308 hop 1", connection := 5, ordinal := 1,
          method := "POST", path := "/post308", octets := some postBody.size,
          body := some postBody, contentLength := some (some contentLength) },
        { label := label ++ " /post308 hop 2", connection := 5, ordinal := 2,
          method := "POST", path := "/post308-final", octets := some postBody.size,
          body := some postBody, contentLength := some (some contentLength) } ]
    pure (post302Ok && post303Ok && head303Ok && post307Ok && post308Ok)

/-- Row `redirect-source-replay`: a source-preserving 307 before any body pull follows and
replays the fresh cursor's pieces on hop 2, while the peer's early-response shape shows only
`HEAD 1 1` with no `REQ 1 1`. -/
def checkSourceReplayRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := "redirect-source-replay"
  let pieces : Array ByteArray :=
    #["first-replay-piece".toUTF8, "second-replay-piece".toUTF8]
  let expectedBody := pieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty
  withTrackedPeer executable "redirect-source-replay" label 1 fun peer => do
    let port := peer.ports.toList.headD 0
    let gate ← SourceGate.new
    let (source, _counters) ← countedBodySource (some gate) pieces
    let log ← PeerLog.new
    let readerTask ← IO.asTask (peerLogReaderLoop peer gate log)
      _root_.Task.Priority.dedicated
    let initialUrl := routeUrl port "/source"
    let request : Request := {
      method := .post, url := initialUrl, bodySource := some source }
    let (_, outcome) ← redirectRoute lp executor port {} request
    log.waitDone 1
    let joined ← IO.wait readerTask
    let lines ← log.lines
    let events ← match joined with
      | .ok () => parseTrackedEvents label lines
      | .error error => do
          reportFailure label s!"the peer log reader threw: {error}"
          pure #[]
    let responseOk ← checkRouteResponse label 200 "replay-final".toUTF8 outcome
    let hop2Ok ← checkRequestExpectation events {
      label := label ++ " hop 2"
      connection := 1
      ordinal := 2
      method := "POST"
      path := "/replayed"
      octets := some expectedBody.size
      body := some expectedBody
      contentLength := some (some (toString expectedBody.size))
      authority := some (some s!"127.0.0.1:{port}") }
    let heads := headEvents events
    let head11 := heads.filter fun head =>
      head.connection == 1 && head.ordinal == 1 && head.method == "POST"
        && head.path == "/source"
    let head11Ok ← checkEq s!"{label}: peer printed HEAD 1 1 POST /source"
      1 head11.size
    let requests := requestEvents events
    let req11 := requests.filter fun record =>
      record.connection == 1 && record.ordinal == 1
    let req11Ok ← checkEq s!"{label}: peer printed no REQ 1 1 (early-response shape)"
      0 req11.size
    pure (responseOk && hop2Ok && head11Ok && req11Ok)

/-- Row `redirect-source-blocked`: a started body source's 307 is returned as-is with the blocked
trace event, one peer request, and one `openReader`; the row's observed status is recorded so the
dropped row can bind the in-run status divergence. -/
def checkSourceBlockedRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String)
    (observedBlockedStatus : IO.Ref (Option Nat)) : IO Bool := do
  let label := "redirect-source-blocked"
  let targetPath := "/blocked-target"
  let pieces : Array ByteArray :=
    #["first-blocked-piece".toUTF8, "second-blocked-piece".toUTF8]
  withTrackedPeer executable "redirect-source-blocked" label 1 fun peer => do
    let port := peer.ports.toList.headD 0
    let (source, counters) ← countedBodySource none pieces
    let initialUrl := routeUrl port "/blocked-source"
    let request : Request := {
      method := .post, url := initialUrl, bodySource := some source }
    let (trace, outcome) ← redirectRoute lp executor port {} request
    match outcome with
    | .ok response => observedBlockedStatus.set (some response.status.code)
    | .error _ => observedBlockedStatus.set none
    let events ← readEventsUntilDone label peer 1
    let responseOk ← checkRouteResponse label 307 ByteArray.empty outcome
    let locationOk ← match outcome with
      | .ok response =>
          checkEq s!"{label}: the returned 307 carries the peer Location header"
            (some targetPath) (Http.Response.header? response "Location")
      | .error failure => do
          reportFailure s!"{label}: the returned redirect carries its Location header"
            s!"got {describeRedirectOutcome (.error failure)}"
          pure false
    let destination := routeUrl port targetPath
    let traceOk ← checkBlockedTrace label initialUrl targetPath destination trace
    let heads := headEvents events
    let headOk ← match heads.toList with
      | [head] => do
          let connectionOk ← checkEq
            s!"{label}: peer recorded one HEAD on connection 1" 1 head.connection
          let ordinalOk ← checkEq
            s!"{label}: one HEAD with request ordinal 1" 1 head.ordinal
          let methodOk ← checkEq
            s!"{label}: the single request method is POST" "POST" head.method
          let pathOk ← checkEq
            s!"{label}: the single request path is /blocked-source" "/blocked-source"
            head.path
          pure (connectionOk && ordinalOk && methodOk && pathOk)
      | other => do
          reportFailure s!"{label}: peer recorded exactly one request HEAD"
            s!"got {other.length} HEAD line(s)"
          pure false
    let requests := requestEvents events
    let stray := requests.filter fun record =>
      !(record.connection == 1 && record.ordinal == 1 && record.method == "POST"
        && record.path == "/blocked-source")
    let strayOk ← checkThat s!"{label}: peer recorded no request beyond the single first request"
      s!"got stray request records {describeRequestRecords stray.toList}" stray.isEmpty
    let openCount ← counters.openReaderCount.get
    let sourceOk ← checkEq
      s!"{label}: the contract body source openReader was called exactly once" 1 openCount
    pure (responseOk && locationOk && traceOk && headOk && strayOk && sourceOk)

/-- Row `redirect-source-dropped`: a body-dropping 302 after a body pull is followed as a
bodiless GET without reopening the dropped source; the blocked row's 307 status is the in-run
control that the two outcomes diverge by status. -/
def checkSourceDroppedRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String)
    (blockedStatus : IO.Ref (Option Nat)) : IO Bool := do
  let label := "redirect-source-dropped"
  let targetPath := "/dropped-target"
  let pieces : Array ByteArray :=
    #["first-dropped-piece".toUTF8, "second-dropped-piece".toUTF8]
  withTrackedPeer executable "redirect-source-dropped" label 1 fun peer => do
    let port := peer.ports.toList.headD 0
    let (source, counters) ← countedBodySource none pieces
    let request : Request := {
      method := .post, url := routeUrl port "/dropped-source", bodySource := some source }
    let (_, outcome) ← redirectRoute lp executor port {} request
    let events ← readEventsUntilDone label peer 1
    let responseOk ← checkRouteResponse label 200 "dropped-final".toUTF8 outcome
    let hop2Ok ← checkRequestExpectation events {
      label := label ++ " hop 2"
      connection := 1
      ordinal := 2
      method := "GET"
      path := targetPath
      octets := some 0
      body := some ByteArray.empty
      contentLength := some none }
    let openCount ← counters.openReaderCount.get
    let sourceOk ← checkEq
      s!"{label}: the contract body source openReader was called exactly once" 1 openCount
    let observedBlocked ← blockedStatus.get
    let controlOk ← checkEq
      s!"{label}: in-run control — the blocked row returned status 307 while this row returned 200"
      (some 307) observedBlocked
    pure (responseOk && hop2Ok && sourceOk && controlOk)

/-- Row `early-response-await`: a streamed gated body source posts to the peer in mode
`early-response-single`, whose response arrives at request HEADERS before any request DATA; the
owner-thread `StreamHandle.await` returns the 200/`early-final` response while the source latch
is still closed and the source was opened once, and the peer records zero nonempty DATA frames
after the response once the latch is released. The in-run control in mode `early-response-full`
reads the request to END_STREAM and answers 200/`full-final`, binding the full request body and the
peer's DATA counter to the pieces the source delivered. -/
def checkEarlyResponseAwaitRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := "early-response-await"
  let pieces : Array ByteArray :=
    #["first-early-piece".toUTF8, "second-early-piece".toUTF8]
  let expectedFullBody := pieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty
  let config : Config := { clientKind := .pinned }
  let singleOk ← withTrackedPeer executable "early-response-single" (label ++ " single") 1
      fun peer => do
    let port := peer.ports.toList.headD 0
    let gate ← SourceGate.new
    let (source, counters) ← countedBodySource (some gate) pieces
    let request : Request := {
      method := .post, url := routeUrl port "/early", bodySource := some source }
    let controls ← freshControls executor
    match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
        (peerAddress port) with
    | .error error => do
        reportFailure (label ++ " single") s!"Outbound.connect returned {reprStr error}"
        pure false
    | .ok session => do
        match ← TransportLeanin.H2.Outbound.Session.openStream session request with
        | .error failure => do
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            reportFailure (label ++ " single")
              s!"Session.openStream returned {reprStr failure}"
            pure false
        | .ok handle => do
            let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await handle
            let responseOk ← checkStreamResponse (label ++ " single") 200
              "early-final".toUTF8 outcome
            let latchClosed ← gate.isClosed
            let latchOk ← checkThat
              s!"{label} single: the source latch is still closed when await returns"
              "the latch was already released when await returned" latchClosed
            let openCount ← counters.openReaderCount.get
            let openOk ← checkEq
              s!"{label} single: the contract source openReader was called once when await returned"
              1 openCount
            gate.release
            let note ← TransportLeanin.H2.Outbound.Session.close session
            let closeOk ← checkThat s!"{label} single: Session.close returns none"
              (match note with
               | none => "the condition was false"
               | some error => s!"expected none, got some {reprStr error}")
              note.isNone
            let events ← readEventsUntilDone (label ++ " single") peer 1
            let early := earlyDataEvents events
            let hop1 := early.filter fun record =>
              record.connection == 1 && record.ordinal == 1
            let dataOk ← match hop1.toList with
              | [record] => do
                  checkEq
                    s!"{label} single: the peer recorded zero nonempty DATA frames after the response"
                    0 record.postResponseDataFrames
              | other => do
                  reportFailure (label ++ " single: early DATA record")
                    s!"expected exactly one EARLY record for connection 1 request 1; got {other.length}"
                  pure false
            pure (responseOk && latchOk && openOk && closeOk && dataOk)
  let controlOk ← withTrackedPeer executable "early-response-full" (label ++ " control") 1
      fun peer => do
    let port := peer.ports.toList.headD 0
    let (source, _counters) ← countedBodySource none pieces
    let request : Request := {
      method := .post, url := routeUrl port "/early-full", bodySource := some source }
    let controls ← freshControls executor
    match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
        (peerAddress port) with
    | .error error => do
        reportFailure (label ++ " control") s!"Outbound.connect returned {reprStr error}"
        pure false
    | .ok session => do
        match ← TransportLeanin.H2.Outbound.Session.openStream session request with
        | .error failure => do
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            reportFailure (label ++ " control")
              s!"Session.openStream returned {reprStr failure}"
            pure false
        | .ok handle => do
            let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await handle
            let responseOk ← checkStreamResponse (label ++ " control") 200
              "full-final".toUTF8 outcome
            let note ← TransportLeanin.H2.Outbound.Session.close session
            let closeOk ← checkThat s!"{label} control: Session.close returns none"
              (match note with
               | none => "the condition was false"
               | some error => s!"expected none, got some {reprStr error}")
              note.isNone
            let events ← readEventsUntilDone (label ++ " control") peer 1
            let requestOk ← checkRequestExpectation events {
              label := label ++ " control hop 1"
              connection := 1
              ordinal := 1
              method := "POST"
              path := "/early-full"
              octets := some expectedFullBody.size
              body := some expectedFullBody
              contentLength := some (some (toString expectedFullBody.size)) }
            let early := earlyDataEvents events
            let hop1 := early.filter fun record =>
              record.connection == 1 && record.ordinal == 1
            let dataOk ← match hop1.toList with
              | [record] => do
                  let seenOk ← checkEq
                    s!"{label} control: the peer's DATA counter recorded the request body DATA frames"
                    pieces.size record.requestDataFrames
                  let postOk ← checkEq
                    s!"{label} control: the peer recorded zero nonempty DATA frames after the response"
                    0 record.postResponseDataFrames
                  pure (seenOk && postOk)
              | other => do
                  reportFailure (label ++ " control: early DATA record")
                    s!"expected exactly one EARLY record for connection 1 request 1; got {other.length}"
                  pure false
            pure (responseOk && closeOk && requestOk && dataOk)
  pure (singleOk && controlOk)

/-- Row `redirect-early-response-route`: a streamed gated body source posts through
`connectRedirecting` to a peer whose first request HEADERS receive an immediate 302 `Location:
/early-final` before any DATA and whose second request is a bodiless GET of `/early-final` read to
END_STREAM. The route returns 200/`early-final` while the source latch is still closed and the
source was opened once; after release the peer records hop 1's HEAD (POST, no REQ) with zero
nonempty DATA frames after the 302, hop 2's bodiless GET REQ without `content-length`, and the trace
records `attempt(1)`, `redirect(.resolved /early-final)`, `attempt(1)` bound to their request URLs
and responses. -/
def checkRedirectEarlyResponseRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := "redirect-early-response-route"
  let pieces : Array ByteArray :=
    #["first-early-piece".toUTF8, "second-early-piece".toUTF8]
  withTrackedPeer executable "redirect-early-response" label 1 fun peer => do
    let port := peer.ports.toList.headD 0
    let gate ← SourceGate.new
    let (source, counters) ← countedBodySource (some gate) pieces
    let initialUrl := routeUrl port "/early-source"
    let finalUrl := routeUrl port "/early-final"
    let request : Request := {
      method := .post, url := initialUrl, bodySource := some source }
    let (trace, outcome) ← redirectRoute lp executor port {} request
    let responseOk ← checkRouteResponse label 200 "early-final".toUTF8 outcome
    let latchClosed ← gate.isClosed
    let latchOk ← checkThat
      s!"{label}: the source latch is still closed when the route returns"
      "the latch was already released when the route returned" latchClosed
    let openCount ← counters.openReaderCount.get
    let openOk ← checkEq
      s!"{label}: the contract source openReader was called once by the time the route returns"
      1 openCount
    gate.release
    let events ← readEventsUntilDone label peer 1
    let heads := headEvents events
    let head11 := heads.filter fun head =>
      head.connection == 1 && head.ordinal == 1 && head.method == "POST"
        && head.path == "/early-source"
    let headOk ← checkEq s!"{label}: peer printed HEAD 1 1 POST /early-source"
      1 head11.size
    let requests := requestEvents events
    let req11 := requests.filter fun record =>
      record.connection == 1 && record.ordinal == 1
    let req11Ok ← checkEq s!"{label}: peer printed no REQ 1 1 (early-response shape)"
      0 req11.size
    let hop2Ok ← checkRequestExpectation events {
      label := label ++ " hop 2"
      connection := 1
      ordinal := 2
      method := "GET"
      path := "/early-final"
      octets := some 0
      body := some ByteArray.empty
      contentLength := some none }
    let early := earlyDataEvents events
    let hop1Early := early.filter fun record =>
      record.connection == 1 && record.ordinal == 1
    let dataOk ← match hop1Early.toList with
      | [record] => do
          checkEq
            s!"{label}: the peer recorded zero nonempty DATA frames after the 302 on hop 1"
            0 record.postResponseDataFrames
      | other => do
          reportFailure (label ++ ": early DATA record")
            s!"expected exactly one EARLY record for connection 1 request 1; got {other.length}"
          pure false
    let traceOk ← match trace.toList with
      | [.attempt req1 n1 (.ok resp1),
         .redirect rreq rresp loc (.resolved dest (.follow next)),
         .attempt req2 n2 (.ok resp2)] => do
          let e1 ← checkAttemptEvent s!"{label}: trace event 1" req1 n1 initialUrl
          let s1 ← checkEq s!"{label}: trace event 1 response status is 302"
            302 resp1.status.code
          let r1 ← checkResolvedRedirect s!"{label}: trace event 2" rreq rresp loc dest
            initialUrl "/early-final" finalUrl
          let nextOk ← checkEq
            s!"{label}: trace event 2 follow request URL is {finalUrl.render}"
            finalUrl next.request.url
          let e2 ← checkAttemptEvent s!"{label}: trace event 3" req2 n2 finalUrl
          let s2 ← checkEq s!"{label}: trace event 3 response status is 200"
            200 resp2.status.code
          let b2 ← checkEqBytes s!"{label}: trace event 3 response body is early-final"
            "early-final".toUTF8 resp2.body
          pure (e1 && s1 && r1 && nextOk && e2 && s2 && b2)
      | _ => do
          reportFailure label
            s!"expected attempt(1), redirect(.resolved /early-final), attempt(1); got {describeTrace trace}"
          pure false
    pure (responseOk && latchOk && openOk && headOk && req11Ok && hop2Ok && dataOk && traceOk)

def run (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  match executable? with
  | none => do
      IO.println
        "FAIL setup: pass the compiled loopback redirect peer executable as the argument or set TRANSPORT_LEANIN_PEER"
      pure 1
  | some executable => do
      if !(← System.FilePath.pathExists executable) then do
        IO.println
          s!"FAIL setup: the loopback redirect peer executable is missing at {executable}"
        pure 1
      else do
        let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let chainOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkSameAuthorityChainRow lp e executable
        let capOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkHopCapRow lp e executable
        let asIsOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkAsIsRow lp e executable
        let missingLocationOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkMissingLocationRow lp e executable
        let unrepresentableOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkUnrepresentableLocationRow lp e executable
        let controlOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkControlPlain200Row lp e executable
        let crossOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkCrossAuthorityRow lp e executable
        let originOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkOriginRulesRow lp e executable
        let schemeOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkSchemeUnsupportedRow lp e executable crossOk
        let offOwnerOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkOffOwnerRefusedRow lp e executable
        let credentialsOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkCredentialRow lp e executable
        let replayBufferedOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkReplayBufferedRow lp e executable
        let sourceReplayOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkSourceReplayRow lp e executable
        let blockedStatus ← IO.mkRef (none : Option Nat)
        let sourceBlockedOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkSourceBlockedRow lp e executable blockedStatus
        let sourceDroppedOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkSourceDroppedRow lp e executable blockedStatus
        let earlyAwaitOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkEarlyResponseAwaitRow lp e executable
        let redirectEarlyOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkRedirectEarlyResponseRow lp e executable
        let ok := chainOk && capOk && asIsOk && missingLocationOk && unrepresentableOk
          && controlOk && crossOk && originOk && schemeOk && offOwnerOk
          && credentialsOk && replayBufferedOk && sourceReplayOk && sourceBlockedOk
          && sourceDroppedOk && earlyAwaitOk && redirectEarlyOk
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-connect-redirect-contract: all cases passed"
        else
          "FAIL transport-leanin-connect-redirect-contract: one or more cases failed")
        pure (if ok then 0 else 1)

end TransportLeaninH2OutboundRedirectContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2OutboundRedirectContract.run args
