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
  * `redirect-unrepresentable-location`: against mode `redirect-unrepresentable` (a 302 whose raw
    `Location` is `http://`, which the shared `Url` model refuses), the route returns
    `.error (.unsupportedLocation "http://")` with the error reference bound to the raw value, the
    trace records `redirect(… .unsupported)`, and the peer records exactly one request.
  * `redirect-control-plain-200`: against mode `redirect-control` (200 body `ok`), the route
    returns the response as-is, the peer records exactly one request, and the trace records a
    single `attempt(number 1)`.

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
        let ok := chainOk && capOk && asIsOk && unrepresentableOk && controlOk
          && crossOk && originOk && schemeOk && offOwnerOk
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-connect-redirect-contract: all cases passed"
        else
          "FAIL transport-leanin-connect-redirect-contract: one or more cases failed")
        pure (if ok then 0 else 1)

end TransportLeaninH2OutboundRedirectContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2OutboundRedirectContract.run args
