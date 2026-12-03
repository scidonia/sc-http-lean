/-
  The pooled-transport contract cases.

  Each network case names an HTTP client and acts at the public `Http.Session.Session.run`
  boundary over a pooled `Http.Session.Transport` supplied by one native adapter. The transport
  factories are supplied by the suite entry point. This module also imports `Http.Session.Pool`
  directly for the W3 no-reuse case, which builds a deterministic fake carrier inline and drives
  it through `Pool.toTransport`; the adapter cases keep their factories so their bodies stay
  independent of any one adapter's carrier type. Requests, scripted responses, and peer observations
  are joined by the request target and the peer's accept ID and ordinal; assertions parse the
  peer's records rather than counting tokens in assembled text.

  `POOL2k` also drives the generic pool over a deterministic fake carrier and asserts that the
  adapter's post-drain answer is a veto only. `POOL2l` is the close-diagnostic case:
  the failing carrier is closed on the `maxIdlePerOrigin = 0` path and the configured sink must
  receive the canonical origin and the chosen error while the completed response is preserved.
  `POOL2m` is the probe-error case: the carrier's `reusable?` reports the chosen error
  after a completed response, and the sink must receive the request's canonical origin and that
  exact error while the carrier is closed and the response preserved. `POOL2n` is the
  exception-path case: a throwing `exchange`, a throwing `reusable?` after a complete reusable
  response, and a throwing release-time clock must each close the carrier exactly once and leave
  the caller with the exact original exception, with the probe's close diagnostic still reaching
  the sink. The POOL2/POOL4 fake carriers are constructed by the suite entry point; the W3
  101 no-reuse carrier is built inline here. This module owns the assertions over every record.
-/
import Http.Session
import Http.Session.Pool
import Http.Wire.Types
import PoolPeer
import SuiteReport

namespace SuitePool

open Http
open Http.Session
open SuiteReport

/-! ## Records owned by the fake-carrier lanes -/

/-- The error the fake carrier reports on close. -/
inductive FakeError where
  | chosen
deriving Repr, BEq

/-- The canonical origin a close diagnostic names, in the fields the pool keys by. -/
structure FakeOrigin where
  scheme : String
  host : String
  port : Nat
deriving Repr, BEq

/-- One captured close diagnostic. -/
structure FakeClose where
  origin : FakeOrigin
  error : FakeError
deriving Repr, BEq

/-- The fake carrier's acquisition and close records. -/
structure CarrierTrace where
  carriers : Array Nat
  closed : Array Nat
deriving Repr, BEq

/-- A transport over the generic pool and the fake carrier, plus its record reader. -/
structure FakeLane where
  transport : Http.Session.Transport FakeError
  trace : IO CarrierTrace

/-- A transport over the generic pool and a carrier whose close always reports `FakeError.chosen`,
plus the captured diagnostics. -/
structure CloseLane where
  transport : Http.Session.Transport FakeError
  captures : IO (Array FakeClose)

/-- A transport over the generic pool and a carrier whose `reusable?` reports the selected probe
error after a completed response, plus the captured close diagnostics and closed carrier IDs. -/
structure ProbeLane where
  transport : Http.Session.Transport FakeError
  captures : IO (Array FakeClose)
  closed : IO (Array Nat)

/-- A transport over the generic pool and a carrier whose `exchange` throws, plus the error the
caller must observe unchanged and the closed carrier IDs. -/
structure ExchangeThrowLane where
  transport : Http.Session.Transport FakeError
  expected : IO.Error
  closed : IO (Array Nat)

/-- A transport over the generic pool and a carrier whose `reusable?` throws after a complete
generically reusable response, plus the error the caller must observe unchanged, the closed
carrier IDs, and the captured close diagnostics. -/
structure ProbeThrowLane where
  transport : Http.Session.Transport FakeError
  expected : IO.Error
  closed : IO (Array Nat)
  captures : IO (Array FakeClose)

/-- A transport over the generic pool and a carrier whose release-time clock read throws, plus
the error the caller must observe unchanged, the closed carrier IDs, and the number of clock
readings the pool made. -/
structure ReleaseClockLane where
  transport : Http.Session.Transport FakeError
  expected : IO.Error
  closed : IO (Array Nat)
  clockReads : IO Nat

/-- One native adapter route: its row label, a factory for a fresh pooled transport, and a
declared capability gap for the concurrency case when the adapter's public surface cannot
observe it. -/
structure Routes (Error : Type) where
  label : String
  make : IO (Http.Session.Transport Error)
  /-- Project an adapter error to the typed wire failure it carries. A route supplies this only
  for `protocolFailed (wire error)`, so a caller inspects the decoder's refusal instead of a
  rendered message. -/
  wireFailure? : Error → Option Http.Wire.WireError := fun _ => none
  /-- When present, `POOL5` reports this as a declared `GAP` instead of driving two concurrent
  session calls; used when the adapter's per-operation IO entry has no supported off-carrier
  per-call submit-and-await bridge for independent callers. The sequential cases and `POOL5`'s
  eligible control stay asserted. -/
  concurrentGap : Option String := none

/-- One adapter's `POOL2k` lanes: the fake-veto transport and the native eligible control. -/
structure VetoRoutes (Error : Type) where
  label : String
  makeFake : IO FakeLane
  makeNative : IO (Http.Session.Transport Error)

/-! ## Peer-record projections -/

def acceptRecords (events : Array PoolPeer.Event) : Array Nat :=
  events.filterMap fun event =>
    match event with
    | .accept acceptId => some acceptId
    | _ => none

def requestRecords (events : Array PoolPeer.Event) : Array (Nat × Nat × String) :=
  events.filterMap fun event =>
    match event with
    | .request acceptId ordinal target => some (acceptId, ordinal, target)
    | _ => none

def closeRecords (events : Array PoolPeer.Event) : Array Nat :=
  events.filterMap fun event =>
    match event with
    | .close acceptId => some acceptId
    | _ => none

/-! ## Session calls and response assertions -/

/-- A session that sends each request once: every transport failure is permanent, no response
status is listed as retryable, and no redirect is produced by these scripted responses. -/
def runSession {Error : Type} (transport : Transport Error) (request : Request) :
    IO (Except (Failure Error) Response) :=
  Session.run { config := { classify := fun _ => .permanent }, transport } request

def requestFor (port : Nat) (path : String) (method : Method := .get) : Request :=
  { method, url := { scheme := "http", host := "127.0.0.1", port := some port, path } }

/-- Send one request at the public transport seam and capture either its typed outcome or the
`IO.Error` exception it threw. -/
def sendCapturing (transport : Transport FakeError) (request : Request) :
    IO (Except IO.Error (Except FakeError Response)) := do
  try
    pure (.ok (← transport.send request))
  catch error => pure (.error error)

/-- Assert the send threw the lane's original exception: the same `.userError` variant with the
same message, rather than a response, a typed failure, or a different error. -/
def expectThrown (failures : Failures) (label : String) (expected : IO.Error)
    (outcome : Except IO.Error (Except FakeError Response)) : IO Bool :=
  match outcome with
  | .error (.userError actual) =>
      match expected with
      | .userError wanted =>
          failures.that label s!"expected {reprStr wanted}, got {reprStr actual}"
            (actual == wanted)
      | _ => do
          failures.add label "the lane's expected error is not an IO.userError"
          pure false
  | .error error => do
      failures.add label s!"expected the original IO.userError, got {toString error}"
      pure false
  | .ok (.error error) => do
      failures.add label s!"expected the original exception, got a typed transport failure {reprStr error}"
      pure false
  | .ok (.ok response) => do
      failures.add label s!"expected the original exception, got a {response.status.code} response"
      pure false

def headerValue? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header => if header.nameEq name then some header.value else none

def checkStatusBody {Error : Type} [Repr Error] (failures : Failures) (label : String)
    (result : Except (Failure Error) Response) (status : Nat) (body : ByteArray) : IO Bool :=
  match result with
  | .error failure => do
      failures.add label (reprStr failure)
      pure false
  | .ok response => do
      let a ← failures.eq (label ++ ": status") status response.status.code
      let b ← failures.eqBytes (label ++ ": body") body response.body
      pure (a && b)

def checkFixed {Error : Type} [Repr Error] (failures : Failures) (label : String)
    (result : Except (Failure Error) Response) : IO Bool := do
  let body ← checkStatusBody failures label result 200 "hello".toUTF8
  match result with
  | .error _ => pure body
  | .ok response => do
      let length ← failures.eq (label ++ ": content-length") (some "5")
        (headerValue? response.headers "Content-Length")
      pure (body && length)

def checkChunked {Error : Type} [Repr Error] (failures : Failures) (label : String)
    (result : Except (Failure Error) Response) : IO Bool := do
  let body ← checkStatusBody failures label result 200 "hello".toUTF8
  match result with
  | .error _ => pure body
  | .ok response => do
      let coding ← failures.eq (label ++ ": transfer-encoding") (some "chunked")
        (headerValue? response.headers "Transfer-Encoding")
      pure (body && coding)

def checkUntilClose {Error : Type} [Repr Error] (failures : Failures) (label : String)
    (result : Except (Failure Error) Response) : IO Bool :=
  checkStatusBody failures label result 200 "close-delimited".toUTF8

def checkHead {Error : Type} [Repr Error] (failures : Failures) (label : String)
    (result : Except (Failure Error) Response) : IO Bool := do
  let body ← checkStatusBody failures label result 200 ByteArray.empty
  match result with
  | .error _ => pure body
  | .ok response => do
      let length ← failures.eq (label ++ ": announced content-length") (some "5")
        (headerValue? response.headers "Content-Length")
      pure (body && length)

/-- Assert that a first exchange stopped as a transport failure and that the adapter error
projects to `expected`. Both parts are structural: the result is matched as
`.error (.transport error)` and the failure is compared through the route's projection, never
through rendered text. -/
def expectFirstWireFailure {Error : Type} [Repr Error] (failures : Failures) (label : String)
    (routes : Routes Error) (result : Except (Failure Error) Response)
    (expected : Http.Wire.WireError) : IO Bool :=
  match result with
  | .ok response => do
      failures.add label s!"expected a transport failure, got a {response.status.code} response"
      pure false
  | .error (.transport error) =>
      failures.eq label (some expected) (routes.wireFailure? error)
  | .error failure => do
      failures.add label s!"expected a transport failure, got {reprStr failure}"
      pure false

/-! ## Peer-record assertions -/

/-- One accept, two requests in the given order, each bound to that accept. -/
def expectSingleAcceptTwoRequests (failures : Failures) (label : String)
    (events : Array PoolPeer.Event) (first second : String) : IO Bool := do
  let accepts := acceptRecords events
  let requests := requestRecords events
  let a ← failures.eq (label ++ ": exactly one accept") 1 accepts.size
  let b ← failures.eq (label ++ ": request ordinals and targets")
    (#[(1, first), (2, second)] : Array (Nat × String))
    (requests.map fun (_, ordinal, target) => (ordinal, target))
  let ids := requests.map fun (acceptId, _, _) => acceptId
  let c ← failures.true (label ++ ": both requests name the single accept")
    (ids.size == 2 && accepts.size == 1 && ids.all fun acceptId => accepts.contains acceptId)
  pure (a && b && c)

/-- Both request records are present and do not share an accept. -/
def expectDistinctAccepts (failures : Failures) (label : String)
    (events : Array PoolPeer.Event) (first second : String) : IO Bool := do
  let requests := requestRecords events
  let firstAccept := requests.findSome? fun (acceptId, _, target) =>
    if target == first then some acceptId else none
  let secondAccept := requests.findSome? fun (acceptId, _, target) =>
    if target == second then some acceptId else none
  match firstAccept, secondAccept with
  | some firstId, some secondId =>
      failures.true (label ++ ": the later request uses a different accept")
        (firstId != secondId)
  | _, _ => do
      failures.add label "the two expected request records did not arrive"
      pure false

/-! ## Case plumbing -/

/-- Start one peer, build a fresh transport, and run the case body at the public session seam. -/
def runRouteCase {Error : Type} [Repr Error] (name : String) (routes : Routes Error)
    (body : Transport Error → PoolPeer.Peer → Failures → IO Bool) : IO Bool :=
  runCase name fun failures => do
    PoolPeer.withPeer fun peer => do
      let transport ← routes.make
      body transport peer failures

/-- An independent peer and fresh pool running the two-request `fixed.http` reuse control. -/
def controlReuse {Error : Type} [Repr Error] (failures : Failures) (label : String)
    (routes : Routes Error) : IO Bool :=
  PoolPeer.withPeer fun peer => do
    let transport ← routes.make
    let first ← runSession transport (requestFor peer.port "/fixed")
    let second ← runSession transport (requestFor peer.port "/fixed2")
    let events ← peer.waitFor fun seen => (requestRecords seen).size >= 2
    let a ← expectSingleAcceptTwoRequests failures (label ++ ": control") events "/fixed" "/fixed2"
    let b ← checkFixed failures (label ++ ": control first") first
    let c ← checkFixed failures (label ++ ": control second") second
    pure (a && b && c)

/-! ## POOL1 — same-origin reuse -/

def pool1 {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  let label := s!"POOL1-{routes.label}"
  runRouteCase label routes fun transport peer failures => do
    let first ← runSession transport (requestFor peer.port "/fixed")
    let second ← runSession transport (requestFor peer.port "/fixed2")
    let events ← peer.waitFor fun seen => (requestRecords seen).size >= 2
    let a ← expectSingleAcceptTwoRequests failures label events "/fixed" "/fixed2"
    let b ← checkFixed failures (label ++ ": first response") first
    let c ← checkFixed failures (label ++ ": second response") second
    pure (a && b && c)

/-! ## POOL2a — complete chunked self-delimited response -/

def pool2a {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  let label := s!"POOL2a-{routes.label}"
  runRouteCase label routes fun transport peer failures => do
    let first ← runSession transport (requestFor peer.port "/chunked")
    let second ← runSession transport (requestFor peer.port "/fixed")
    let events ← peer.waitFor fun seen => (requestRecords seen).size >= 2
    let a ← expectSingleAcceptTwoRequests failures label events "/chunked" "/fixed"
    let b ← checkChunked failures (label ++ ": chunked response") first
    let c ← checkFixed failures (label ++ ": fixed response") second
    pure (a && b && c)

/-! ## POOL2b — HEAD with nonzero Content-Length -/

def pool2b {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  let label := s!"POOL2b-{routes.label}"
  runRouteCase label routes fun transport peer failures => do
    let first ← runSession transport (requestFor peer.port "/head" .head)
    let second ← runSession transport (requestFor peer.port "/fixed")
    let events ← peer.waitFor fun seen => (requestRecords seen).size >= 2
    let a ← expectSingleAcceptTwoRequests failures label events "/head" "/fixed"
    let b ← checkHead failures (label ++ ": HEAD response") first
    let c ← checkFixed failures (label ++ ": later response") second
    pure (a && b && c)

/-! ## POOL2c — until-close framing -/

def pool2c {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  let label := s!"POOL2c-{routes.label}"
  runRouteCase label routes fun transport peer failures => do
    let first ← runSession transport (requestFor peer.port "/until-close")
    let second ← runSession transport (requestFor peer.port "/fixed")
    let events ← peer.waitFor fun seen => (requestRecords seen).size >= 2
    let a ← expectDistinctAccepts failures label events "/until-close" "/fixed"
    let b ← checkUntilClose failures (label ++ ": close-delimited response") first
    let c ← checkFixed failures (label ++ ": later response") second
    let d ← controlReuse failures label routes
    pure (a && b && c && d)

/-! ## POOL2d — framing error -/

def pool2d {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  let label := s!"POOL2d-{routes.label}"
  runRouteCase label routes fun transport peer failures => do
    let first ← runSession transport (requestFor peer.port "/duplicate-length")
    let typed ← expectFirstWireFailure failures (label ++ ": first typed framing failure")
      routes first .duplicateContentLength
    let second ← runSession transport (requestFor peer.port "/fixed")
    let events ← peer.waitFor fun seen => (requestRecords seen).size >= 2
    let a ← expectDistinctAccepts failures label events "/duplicate-length" "/fixed"
    let b ← checkFixed failures (label ++ ": valid response") second
    let c ← controlReuse failures label routes
    pure (a && b && c && typed)

/-! ## POOL2e — incomplete fixed body -/

def pool2e {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  let label := s!"POOL2e-{routes.label}"
  runRouteCase label routes fun transport peer failures => do
    let first ← runSession transport (requestFor peer.port "/incomplete-fixed")
    let typed ← expectFirstWireFailure failures (label ++ ": first typed framing failure")
      routes first (.bodyTooShort 7)
    let second ← runSession transport (requestFor peer.port "/fixed")
    let events ← peer.waitFor fun seen => (requestRecords seen).size >= 2
    let a ← expectDistinctAccepts failures label events "/incomplete-fixed" "/fixed"
    let b ← checkFixed failures (label ++ ": valid response") second
    let c ← controlReuse failures label routes
    pure (a && b && c && typed)

/-! ## POOL2f — incomplete chunked body -/

def pool2f {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  let label := s!"POOL2f-{routes.label}"
  runRouteCase label routes fun transport peer failures => do
    let first ← runSession transport (requestFor peer.port "/incomplete-chunked")
    let typed ← expectFirstWireFailure failures (label ++ ": first typed framing failure")
      routes first .chunkIncomplete
    let second ← runSession transport (requestFor peer.port "/fixed")
    let events ← peer.waitFor fun seen => (requestRecords seen).size >= 2
    let a ← expectDistinctAccepts failures label events "/incomplete-chunked" "/fixed"
    let b ← checkFixed failures (label ++ ": valid response") second
    let c ← controlReuse failures label routes
    pure (a && b && c && typed)

/-! ## POOL2g — HTTP/1.0 default -/

def pool2g {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  let label := s!"POOL2g-{routes.label}"
  runRouteCase label routes fun transport peer failures => do
    let first ← runSession transport (requestFor peer.port "/http10-default")
    let second ← runSession transport (requestFor peer.port "/fixed")
    let events ← peer.waitFor fun seen => (requestRecords seen).size >= 2
    let a ← expectDistinctAccepts failures label events "/http10-default" "/fixed"
    let b ← checkFixed failures (label ++ ": HTTP/1.0 response") first
    let c ← checkFixed failures (label ++ ": later response") second
    let d ← controlReuse failures label routes
    pure (a && b && c && d)

/-! ## POOL2h — HTTP/1.0 explicit keep-alive -/

def pool2h {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  let label := s!"POOL2h-{routes.label}"
  runRouteCase label routes fun transport peer failures => do
    let first ← runSession transport (requestFor peer.port "/http10-keepalive")
    let second ← runSession transport (requestFor peer.port "/fixed")
    let events ← peer.waitFor fun seen => (requestRecords seen).size >= 2
    let a ← expectSingleAcceptTwoRequests failures label events "/http10-keepalive" "/fixed"
    let b ← checkFixed failures (label ++ ": HTTP/1.0 keep-alive response") first
    let c ← checkFixed failures (label ++ ": later response") second
    pure (a && b && c)

/-! ## POOL2i — unsupported response version -/

def pool2i {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  let label := s!"POOL2i-{routes.label}"
  runRouteCase label routes fun transport peer failures => do
    let first ← runSession transport (requestFor peer.port "/unsupported-version")
    let second ← runSession transport (requestFor peer.port "/fixed")
    let events ← peer.waitFor fun seen => (requestRecords seen).size >= 2
    let a ← expectDistinctAccepts failures label events "/unsupported-version" "/fixed"
    let b ← checkFixed failures (label ++ ": parsed unsupported-version response") first
    let c ← checkFixed failures (label ++ ": later response") second
    let d ← controlReuse failures label routes
    pure (a && b && c && d)

/-! ## POOL2j — response `Connection: close` wins -/

def pool2j {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  let label := s!"POOL2j-{routes.label}"
  runRouteCase label routes fun transport peer failures => do
    let first ← runSession transport (requestFor peer.port "/connection-close")
    let second ← runSession transport (requestFor peer.port "/fixed")
    let events ← peer.waitFor fun seen => (requestRecords seen).size >= 2
    let e ← failures.eq (label ++ ": exactly two accepts") 2 (acceptRecords events).size
    let a ← expectDistinctAccepts failures label events "/connection-close" "/fixed"
    let b ← checkFixed failures (label ++ ": connection-close response") first
    let c ← checkFixed failures (label ++ ": later response") second
    let d ← controlReuse failures label routes
    pure (a && b && c && d && e)

/-! ## POOL2o — request `Connection: close` prohibits reuse -/

/-- A caller's `Connection: close` request header must keep the completed exchange's connection
out of the pool. The peer flushes each request record before it writes the response, so after
both fixed responses parse, both request records are already in the stream; the wait for them is
event-bounded and reads no wall clock. A failed response skips that wait and fails at once. -/
def pool2o {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  let label := s!"POOL2o-{routes.label}"
  runRouteCase label routes fun transport peer failures => do
    match Header.of? "Connection" "close" with
    | .error error => do
        failures.add (label ++ ": request header") (reprStr error)
        pure false
    | .ok close => do
        let firstRequest := { requestFor peer.port "/fixed" with headers := #[close] }
        let first ← runSession transport firstRequest
        let second ← runSession transport (requestFor peer.port "/fixed2")
        let b ← checkFixed failures (label ++ ": first response") first
        let c ← checkFixed failures (label ++ ": second response") second
        if b && c then do
          let events ← peer.waitFor fun seen => (requestRecords seen).size >= 2
          let accepts := acceptRecords events
          let e ← failures.eq (label ++ ": exactly two accepts") 2 accepts.size
          let bound ←
            match accepts[0]?, accepts[1]? with
            | some firstAccept, some secondAccept =>
                failures.eq (label ++ ": ordered requests bind the two accepts")
                  (#[(firstAccept, 1, "/fixed"),
                      (secondAccept, 1, "/fixed2")] : Array (Nat × Nat × String))
                  (requestRecords events)
            | _, _ => do
                failures.add (label ++ ": ordered requests bind the two accepts")
                  s!"expected two accepts, saw {reprStr accepts}"
                pure false
          let a ← expectDistinctAccepts failures label events "/fixed" "/fixed2"
          pure (e && bound && a)
        else
          pure false

/-! ## POOL2k — adapter eligibility is veto-only -/

def pool2k {Error : Type} [Repr Error] (veto : VetoRoutes Error) : IO Bool :=
  let label := s!"POOL2k-{veto.label}"
  runCase label fun failures => do
    PoolPeer.withPeer fun peer => do
      let lane ← veto.makeFake
      let first ← runSession lane.transport (requestFor peer.port "/fixed")
      let second ← runSession lane.transport (requestFor peer.port "/fixed2")
      let trace ← lane.trace
      let distinct :=
        match trace.carriers[0]?, trace.carriers[1]? with
        | some firstId, some secondId => firstId != secondId
        | _, _ => false
      let a ← failures.eq (label ++ ": two carriers acquired") 2 trace.carriers.size
      let b ← failures.true (label ++ ": the runs use different carrier IDs") distinct
      let c ←
        match trace.carriers[0]? with
        | some firstId =>
            failures.true (label ++ ": the vetoed carrier was closed")
              (trace.closed.contains firstId)
        | none => do
            failures.add (label ++ ": the vetoed carrier was closed") "no first carrier ID"
            pure false
      let d ← checkFixed failures (label ++ ": first response") first
      let e ← checkFixed failures (label ++ ": second response") second
      let control ← controlReuse failures label { label := veto.label, make := veto.makeNative }
      pure (a && b && c && d && e && control)

/-! ## POOL2l — close diagnostic names the canonical origin and error -/

def pool2l (lane : CloseLane) : IO Bool :=
  runCase "POOL2l" fun failures => do
    let url : Url := { scheme := "http", host := "pool.example", port := some 8080, path := "/fixed" }
    let result ← runSession lane.transport { method := .get, url }
    let captured ← lane.captures
    let expected : FakeOrigin := { scheme := "http", host := "pool.example", port := 8080 }
    let a ← failures.eq "POOL2l: exactly one close diagnostic" 1 captured.size
    let b ←
      match captured[0]? with
      | some capture =>
          failures.eq "POOL2l: canonical origin and chosen error"
            (expected, FakeError.chosen) (capture.origin, capture.error)
      | none => do
          failures.add "POOL2l: canonical origin and chosen error" "no close diagnostic"
          pure false
    let c ← checkFixed failures "POOL2l: preserved response" result
    pure (a && b && c)

/-! ## POOL2m — probe error on a completed response closes the carrier -/

def pool2m (lane : ProbeLane) : IO Bool :=
  runCase "POOL2m" fun failures => do
    let url : Url := { scheme := "http", host := "pool.example", port := some 8080, path := "/fixed" }
    let result ← runSession lane.transport { method := .get, url }
    let captured ← lane.captures
    let closed ← lane.closed
    let expected : FakeOrigin := { scheme := "http", host := "pool.example", port := 8080 }
    let probe ← failures.eq "POOL2m: exactly one canonical origin and chosen probe error pair"
      (#[(expected, FakeError.chosen)] : Array (FakeOrigin × FakeError))
      (captured.map fun capture => (capture.origin, capture.error))
    let closedOk ← failures.eq "POOL2m: the probed carrier was closed" #[0] closed
    let preserved ← checkFixed failures "POOL2m: preserved response" result
    pure (probe && closedOk && preserved)

/-! ## POOL2n — a thrown exception closes its carrier and reaches the caller unchanged -/

/-- One request drives each fake lane at the public `Transport.send` seam. A throwing `exchange`
and a throwing release-time clock must close the acquired carrier exactly once; a throwing
`reusable?` after a complete generically reusable response must close it exactly once and report
the close's chosen error for the canonical origin. Every lane must leave the caller with its
exact original exception. -/
def pool2n (exchangeLane : ExchangeThrowLane) (probeLane : ProbeThrowLane)
    (releaseLane : ReleaseClockLane) : IO Bool :=
  runCase "POOL2n" fun failures => do
    let url : Url := { scheme := "http", host := "pool.example", port := some 8080, path := "/fixed" }
    let request : Request := { method := .get, url }
    let expected : FakeOrigin := { scheme := "http", host := "pool.example", port := 8080 }
    let exchange ← sendCapturing exchangeLane.transport request
    let exchangeClosed ← exchangeLane.closed
    let a ← expectThrown failures "POOL2n exchange: the caller sees the original exception"
      exchangeLane.expected exchange
    let b ← failures.eq "POOL2n exchange: the acquired carrier was closed exactly once" #[0]
      exchangeClosed
    let probe ← sendCapturing probeLane.transport request
    let probeClosed ← probeLane.closed
    let probeCaptures ← probeLane.captures
    let c ← expectThrown failures "POOL2n probe: the caller sees the original exception"
      probeLane.expected probe
    let d ← failures.eq "POOL2n probe: the probed carrier was closed exactly once" #[0]
      probeClosed
    let e ← failures.eq
      "POOL2n probe: the close diagnostic names the canonical origin and chosen error"
      (#[(expected, FakeError.chosen)] : Array (FakeOrigin × FakeError))
      (probeCaptures.map fun capture => (capture.origin, capture.error))
    let release ← sendCapturing releaseLane.transport request
    let releaseClosed ← releaseLane.closed
    let clockReads ← releaseLane.clockReads
    let f ← expectThrown failures "POOL2n release: the caller sees the original exception"
      releaseLane.expected release
    let g ← failures.eq "POOL2n release: the carrier was closed exactly once" #[0] releaseClosed
    let h ← failures.eq
      "POOL2n release: the clock succeeds at acquire and throws at release" 2 clockReads
    pure (a && b && c && d && e && f && g && h)

/-! ## POOL3 — cross-origin isolation -/

def pool3 {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  let label := s!"POOL3-{routes.label}"
  runCase label fun failures => do
    PoolPeer.withPeer fun peerA => do
      PoolPeer.withPeer fun peerB => do
        let transport ← routes.make
        let a1 ← runSession transport (requestFor peerA.port "/a-fixed")
        let a2 ← runSession transport (requestFor peerA.port "/a-fixed2")
        let b1 ← runSession transport (requestFor peerB.port "/b-fixed")
        let b2 ← runSession transport (requestFor peerB.port "/b-fixed2")
        let eventsA ← peerA.events
        let eventsB ← peerB.events
        let a ← expectSingleAcceptTwoRequests failures (label ++ ": origin A") eventsA
          "/a-fixed" "/a-fixed2"
        let b ← expectSingleAcceptTwoRequests failures (label ++ ": origin B") eventsB
          "/b-fixed" "/b-fixed2"
        let targetsA := (requestRecords eventsA).map fun (_, _, target) => target
        let targetsB := (requestRecords eventsB).map fun (_, _, target) => target
        let c ← failures.true (label ++ ": origin A carried only A targets")
          (targetsA.all fun target => target.startsWith "/a-")
        let d ← failures.true (label ++ ": origin B carried only B targets")
          (targetsB.all fun target => target.startsWith "/b-")
        let e ← checkFixed failures (label ++ ": A first response") a1
        let f ← checkFixed failures (label ++ ": A second response") a2
        let g ← checkFixed failures (label ++ ": B first response") b1
        let h ← checkFixed failures (label ++ ": B second response") b2
        pure (a && b && c && d && e && f && g && h)

/-! ## POOL5 — limit-one concurrent releases and later bind -/

def waitTask {α : Type} (task : Task (Except IO.Error α)) : IO α := do
  match ← IO.wait task with
  | .ok value => pure value
  | .error error => throw error

def pool5 {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  let label := s!"POOL5-{routes.label}"
  match routes.concurrentGap with
  | some detail => runGapCase label detail fun _ => pure true
  | none => runCase label fun failures => do
    PoolPeer.withPeer fun peer => do
      let transport ← routes.make
      let firstTask ← IO.asTask
        (runSession transport (requestFor peer.port "/concurrent"))
        _root_.Task.Priority.dedicated
      let second ← runSession transport (requestFor peer.port "/concurrent")
      let first ← waitTask firstTask
      let events ← peer.waitFor fun seen => (requestRecords seen).size >= 2
      match PoolPeer.peerFailure? events with
      | some detail => do
          failures.add (label ++ ": the peer aborted the two-accept barrier without a client hang")
            detail
          pure false
      | none => do
          let concurrentAccepts := (requestRecords events).filterMap fun (acceptId, _, target) =>
            if target == "/concurrent" then some acceptId else none
          let distinct :=
            match concurrentAccepts[0]?, concurrentAccepts[1]? with
            | some firstId, some secondId => firstId != secondId
            | _, _ => false
          let a ← failures.eq (label ++ ": two concurrent requests") 2 concurrentAccepts.size
          let b ← failures.true (label ++ ": concurrent requests use distinct accepts") distinct
          let c ← checkFixed failures (label ++ ": first concurrent response") first
          let d ← checkFixed failures (label ++ ": second concurrent response") second
          let _closed ← peer.waitFor fun seen =>
            let closes := closeRecords seen
            concurrentAccepts.any fun acceptId => closes.contains acceptId
          let later ← runSession transport (requestFor peer.port "/later")
          let laterEvents ← peer.waitFor fun seen =>
            (requestRecords seen).any fun (_, _, target) => target == "/later"
          let accepts := acceptRecords laterEvents
          let laterIndex? := laterEvents.findIdx? fun event =>
            match event with
            | .request _ _ target => target == "/later"
            | _ => false
          let beforeLater :=
            match laterIndex? with
            | some index => laterEvents.extract 0 index
            | none => #[]
          let laterAccept := (requestRecords laterEvents).findSome? fun (acceptId, _, target) =>
            if target == "/later" then some acceptId else none
          let originalCloses := (closeRecords beforeLater).filter fun acceptId =>
            concurrentAccepts.contains acceptId
          let retainedAccepts := concurrentAccepts.filter fun acceptId =>
            !(originalCloses.contains acceptId)
          let e ← failures.eq (label ++ ": no third accept") 2 accepts.size
          let f ← failures.eq (label ++ ": exactly one original accept closed") 1
            originalCloses.size
          let g ←
            match laterAccept with
            | some acceptId =>
                failures.true (label ++ ": the later request uses the retained accept")
                  (retainedAccepts == #[acceptId])
            | none => do
                failures.add (label ++ ": the later request uses the retained accept")
                  "no later request record"
                pure false
          let h ← checkFixed failures (label ++ ": later response") later
          pure (a && b && c && d && e && f && g && h)

/-! ## POOL-peer-serve-failure — missing-fixture diagnostic reaches cleanup -/

/-- One `/fixed` request through the std route to a suite peer whose source root contains the
tracked peer source but no `pool-responses/fixed.http`: the peer records the accept and request,
the exchange fails, and peer cleanup reports the child's serve-failure diagnostic. A reader
failure is injected through the peer's shared state before cleanup, so cleanup must report that
reader context and the child's diagnostic without either replacing the other. The temporary
source root is removed on every outcome. -/
def runPeerServeFailure {Error : Type} [Repr Error] (routes : Routes Error) : IO Bool :=
  runCase "POOL-peer-serve-failure" fun failures => do
    let label := "POOL-peer-serve-failure: cleanup reports missing-fixture diagnostic"
    let tracked ← PoolPeer.locateFixtures
    let sourceRoot ← IO.FS.createTempDir
    let running ← IO.mkRef (none : Option PoolPeer.Peer)
    let cleanup : IO Unit := do
      match ← running.get with
      | some peer => do
          let _ ← SuitePeer.attempt peer.stop
          pure ()
      | none => pure ()
      IO.FS.removeDirAll sourceRoot
    try
      IO.FS.writeFile (sourceRoot / "pool-peer.c") (← IO.FS.readFile (tracked / "pool-peer.c"))
      let peer ← PoolPeer.start sourceRoot
      running.set (some peer)
      let transport ← routes.make
      let outcome ← runSession transport (requestFor peer.port "/fixed")
      let events ← peer.waitFor fun seen => (requestRecords seen).size >= 1
      peer.shared.fail (IO.userError "injected cleanup reader failure")
      let stopped ←
        try
          peer.stop
          pure (none : Option IO.Error)
        catch error =>
          pure (some error)
      running.set none
      let accepts := acceptRecords events
      let requests := requestRecords events
      let requestProblem? : Option String :=
        if accepts.size != 1 then
          some s!"expected exactly one accept, saw {reprStr accepts}"
        else
          match requests.toList with
          | [(acceptId, 1, "/fixed")] =>
              if accepts.contains acceptId then
                none
              else
                some s!"the /fixed request names accept {acceptId}; accepted IDs were {reprStr accepts}"
          | _ =>
              some s!"expected one /fixed request at ordinal 1, saw {reprStr requests}"
      let outcomeProblem? : Option String :=
        match outcome with
        | .error (.transport _) => none
        | .error failure =>
            some s!"expected a transport failure, got {reprStr failure}"
        | .ok response =>
            some s!"expected a transport failure, got a {response.status.code} response"
      let cleanupProblem? : Option String :=
        match stopped with
        | none =>
            some "peer cleanup succeeded without surfacing the reader failure and child diagnostic"
        | some (.userError message) =>
            if (message.splitOn "pool peer reader failed during cleanup").length == 1 then
              some s!"cleanup error lacks the reader cleanup context: {message}"
            else if (message.splitOn "injected cleanup reader failure").length == 1 then
              some s!"cleanup error lacks 'injected cleanup reader failure': {message}"
            else if (message.splitOn "pool-peer: serve_connection failed").length == 1 then
              some s!"cleanup error lacks 'pool-peer: serve_connection failed': {message}"
            else if (message.splitOn "cannot open fixture").length == 1 then
              some s!"cleanup error lacks 'cannot open fixture': {message}"
            else
              none
        | some error =>
            some s!"peer cleanup raised a non-user error: {error}"
      let problems := [requestProblem?, outcomeProblem?, cleanupProblem?].filterMap
        fun problem => problem
      if problems.isEmpty then
        pure true
      else do
        failures.add label (String.intercalate "; " problems)
        pure false
    finally
      cleanup

/-! ## Registration -/

/-- Run every pooled case for one adapter route. -/
def run {Error : Type} [Repr Error] (routes : Routes Error) (veto : VetoRoutes Error) :
    IO Bool := do
  let mut ok := true
  ok := (← pool1 routes) && ok
  ok := (← pool2a routes) && ok
  ok := (← pool2b routes) && ok
  ok := (← pool2c routes) && ok
  ok := (← pool2d routes) && ok
  ok := (← pool2e routes) && ok
  ok := (← pool2f routes) && ok
  ok := (← pool2g routes) && ok
  ok := (← pool2h routes) && ok
  ok := (← pool2i routes) && ok
  ok := (← pool2j routes) && ok
  ok := (← pool2k veto) && ok
  ok := (← pool3 routes) && ok
  ok := (← pool5 routes) && ok
  pure ok

/-- Run the close-diagnostic case once. -/
def runCloseDiagnostic (lane : CloseLane) : IO Bool :=
  pool2l lane

/-- Run the probe-error case once. -/
def runProbe (lane : ProbeLane) : IO Bool :=
  pool2m lane

/-- Run the exception-path case once. -/
def runPool2n (exchangeLane : ExchangeThrowLane) (probeLane : ProbeThrowLane)
    (releaseLane : ReleaseClockLane) : IO Bool :=
  pool2n exchangeLane probeLane releaseLane

/-! ## POOL4 — deterministic idle expiry -/

/-- One fake-carrier operation, in the order the pool performed it. -/
inductive CarrierEvent where
  | acquire (id : Nat)
  | exchange (id : Nat) (target : String)
  | close (id : Nat)
deriving Repr, BEq

/-- A transport over the generic pool and a fake carrier driven by an injected clock: the public
transport, the clock setter, the carrier-event reader, and the idle lifetime the lane's config
actually carries. -/
structure ClockLane where
  transport : Http.Session.Transport FakeError
  setNow : Nat → IO Unit
  events : IO (Array CarrierEvent)
  idleTtlMs : Nat

def carrierAcquires (events : Array CarrierEvent) : Array Nat :=
  events.filterMap fun event =>
    match event with
    | .acquire id => some id
    | _ => none

def carrierExchanges (events : Array CarrierEvent) : Array (Nat × String) :=
  events.filterMap fun event =>
    match event with
    | .exchange id target => some (id, target)
    | _ => none

def carrierCloses (events : Array CarrierEvent) : Array Nat :=
  events.filterMap fun event =>
    match event with
    | .close id => some id
    | _ => none

/-- The carrier a request target exchanged on, bound by the fake carrier's record rather than by
counting events. -/
def carrierFor? (events : Array CarrierEvent) (target : String) : Option Nat :=
  events.findSome? fun event =>
    match event with
    | .exchange id recorded => if recorded == target then some id else none
    | _ => none

/-- The position of one carrier operation in the fake's record, or `none` when absent. -/
def eventIndex? (events : Array CarrierEvent) (wanted : CarrierEvent) : Option Nat :=
  let rec go : List CarrierEvent → Nat → Option Nat
    | [], _ => none
    | event :: rest, index => if event == wanted then some index else go rest (index + 1)
  go events.toList 0

/-- Assert that a lane's target → carrier binding, acquisition/close record, and completed
responses are exactly the given scripted facts. -/
def checkCarrierLane (failures : Failures) (label : String) (events : Array CarrierEvent)
    (expectedExchanges : Array (Nat × String)) (expectedAcquires expectedCloses : Array Nat)
    (responses : Array (Except (Failure FakeError) Response)) : IO Bool := do
  let a ← failures.eq (label ++ ": target → carrier bindings") expectedExchanges
    (carrierExchanges events)
  let b ← failures.eq (label ++ ": acquired carrier IDs") expectedAcquires
    (carrierAcquires events)
  let c ← failures.eq (label ++ ": closed carrier IDs") expectedCloses
    (carrierCloses events)
  let mut d := true
  for response in responses do
    d := (← checkFixed failures label response) && d
  pure (a && b && c && d)

/-- `idleTtlMs = 10`: the second request at 9 ms reuses the carrier, and the third at 19 ms —
10 ms after that carrier's last release at 9 ms — expires and closes it before a fresh carrier
serves the request. -/
def pool4Primary (failures : Failures) (makeLane : Nat → Option Nat → IO ClockLane) : IO Bool := do
  let lane ← makeLane 1 (some 10)
  lane.setNow 0
  let first ← runSession lane.transport (requestFor 8080 "/first")
  lane.setNow 9
  let second ← runSession lane.transport (requestFor 8080 "/second")
  lane.setNow 19
  let third ← runSession lane.transport (requestFor 8080 "/third")
  let events ← lane.events
  let reused ← failures.eq "POOL4: the request at 9 ms reuses carrier 1" (some 1)
    (carrierFor? events "/second")
  let expired ← failures.eq "POOL4: the boundary request at 19 ms uses fresh carrier 2"
    (some 2) (carrierFor? events "/third")
  let closedFirst := eventIndex? events (.close 1)
  let openedSecond := eventIndex? events (.acquire 2)
  let exchangedThird := eventIndex? events (.exchange 2 "/third")
  let ordered ← failures.true "POOL4: carrier 1 is closed before carrier 2 is acquired" <|
    match closedFirst, openedSecond with
    | some closed, some opened => closed < opened
    | _, _ => false
  let served ← failures.true "POOL4: carrier 2 serves the boundary request after the close" <|
    match closedFirst, exchangedThird with
    | some closed, some exchanged => closed < exchanged
    | _, _ => false
  let laneOk ← checkCarrierLane failures "POOL4" events
    #[(1, "/first"), (1, "/second"), (2, "/third")] #[1, 2] #[1]
    #[first, second, third]
  pure (reused && expired && ordered && served && laneOk)

/-- Omitting `idleTtlMs` exercises the 30,000 ms default: a request 1 ms before the bound reuses
the carrier, and one 30,000 ms after its last release closes it and opens a fresh carrier. -/
def pool4Default (failures : Failures) (makeLane : Nat → Option Nat → IO ClockLane) :
    IO Bool := do
  let lane ← makeLane 1 none
  let ttl ← failures.eq "POOL4 default: omitted idleTtlMs is 30_000" 30_000 lane.idleTtlMs
  lane.setNow 0
  let first ← runSession lane.transport (requestFor 8080 "/first")
  lane.setNow 29_999
  let second ← runSession lane.transport (requestFor 8080 "/second")
  lane.setNow 59_999
  let third ← runSession lane.transport (requestFor 8080 "/third")
  let events ← lane.events
  let reused ← failures.eq "POOL4 default: the request at 29_999 ms reuses carrier 1" (some 1)
    (carrierFor? events "/second")
  let expired ← failures.eq "POOL4 default: the request at 59_999 ms uses fresh carrier 2"
    (some 2) (carrierFor? events "/third")
  let laneOk ← checkCarrierLane failures "POOL4 default" events
    #[(1, "/first"), (1, "/second"), (2, "/third")] #[1, 2] #[1]
    #[first, second, third]
  pure (ttl && reused && expired && laneOk)

/-- `idleTtlMs = 0` expires the idle entry on the next selection even with the clock unchanged
between the two requests. -/
def pool4Zero (failures : Failures) (makeLane : Nat → Option Nat → IO ClockLane) : IO Bool := do
  let lane ← makeLane 1 (some 0)
  lane.setNow 0
  let first ← runSession lane.transport (requestFor 8080 "/first")
  let second ← runSession lane.transport (requestFor 8080 "/second")
  let events ← lane.events
  let immediate ← failures.eq "POOL4 zero: the next selection uses fresh carrier 2" (some 2)
    (carrierFor? events "/second")
  let laneOk ← checkCarrierLane failures "POOL4 zero" events
    #[(1, "/first"), (2, "/second")] #[1, 2] #[1]
    #[first, second]
  pure (immediate && laneOk)

/-! ### POOL4 batch subcase — continue every close and hook, re-raise the first error -/

/-- The batch lane's typed close errors, in expiration order. -/
inductive BatchError where
  | first
  | second
deriving Repr, BEq

/-- One captured `onCloseFailure` invocation. -/
structure BatchHook where
  origin : FakeOrigin
  error : BatchError
deriving Repr, BEq

/-- A fake-carrier lane for the batch and whole-pool sweep subcases: the public transport, the
injected clock setter, the carrier-event and hook records, the two one-shot gates that order the
setup releases, a failure-safe abort that opens every gate, the public sweep action, the two
expected hook exception renderings, and the production canonical-origin projection. -/
structure BatchLane where
  transport : Http.Session.Transport BatchError
  setNow : Nat → IO Unit
  events : IO (Array CarrierEvent)
  hooks : IO (Array BatchHook)
  sweep : IO Unit
  releaseB : IO Unit
  releaseC : IO Unit
  abort : IO Unit
  firstFailure : String
  secondFailure : String
  canonicalOrigin? : Url → Option FakeOrigin

/-- Three overlapping same-origin runs acquire distinct carriers through a three-caller barrier.
The first two release at the same clock stamp and the third releases after the clock advances, so
at the inclusive TTL the next acquisition expires exactly two and takes the still-live third. The
first expired close's hook throws, yet both expired closes and both hooks must be observed before
that first exception surfaces; a later request at the same reading must reuse the live carrier
instead of acquiring a replacement. -/
def pool4Batch (failures : Failures) (makeLane : IO BatchLane) : IO Bool := do
  let lane ← makeLane
  lane.setNow 0
  let firstTask ← IO.asTask (do
    try
      let first ← runSession lane.transport (requestFor 8080 "/batch-a")
      lane.releaseB
      pure first
    catch error => do
      lane.abort
      throw error)
    _root_.Task.Priority.dedicated
  let secondTask ← IO.asTask (do
    try
      let second ← runSession lane.transport (requestFor 8080 "/batch-b")
      lane.setNow 5
      lane.releaseC
      pure second
    catch error => do
      lane.abort
      throw error)
    _root_.Task.Priority.dedicated
  let third? ←
    try
      let third ← runSession lane.transport (requestFor 8080 "/batch-c")
      pure (some third)
    catch _error => do
      lane.abort
      pure none
  let first ← waitTask firstTask
  let second ← waitTask secondTask
  lane.setNow 14
  let caught ←
    try
      let _expired ← runSession lane.transport (requestFor 8080 "/expired-trigger")
      pure (none : Option IO.Error)
    catch error =>
      pure (some error)
  let after? ←
    try
      let after ← runSession lane.transport (requestFor 8080 "/live-reuse")
      pure (some after)
    catch _error =>
      pure none
  let events ← lane.events
  let hooks ← lane.hooks
  let firstId? := carrierFor? events "/batch-a"
  let secondId? := carrierFor? events "/batch-b"
  let thirdId? := carrierFor? events "/batch-c"
  let afterId? := carrierFor? events "/live-reuse"
  let setupDistinct ← failures.true
    "POOL4 batch: the overlapping setup uses three distinct carriers" <|
    match firstId?, secondId?, thirdId? with
    | some firstId, some secondId, some thirdId =>
        firstId != secondId && firstId != thirdId && secondId != thirdId
    | _, _, _ => false
  let setupBound ← failures.true
    "POOL4 batch: all three setup requests reached the fake carrier" <|
    firstId?.isSome && secondId?.isSome && thirdId?.isSome
  let expectedCloses :=
    match firstId?, secondId? with
    | some firstId, some secondId => #[firstId, secondId]
    | _, _ => #[]
  let closes ← failures.eq
    "POOL4 batch: both expired carriers were closed in release order"
    expectedCloses (carrierCloses events)
  let expectedHooks :=
    match lane.canonicalOrigin? (requestFor 8080 "/batch-a").url with
    | some origin =>
        #[( { origin := origin, error := BatchError.first } : BatchHook),
          { origin := origin, error := BatchError.second }]
    | none => #[]
  let originOk ← failures.true "POOL4 batch: the request URL has a canonical origin"
    (lane.canonicalOrigin? (requestFor 8080 "/batch-a").url).isSome
  let hooksOk ← failures.eq
    "POOL4 batch: both hooks ran in close order with their typed errors"
    expectedHooks hooks
  let surfaced ←
    (match caught with
     | some error => do
        let first ← failures.eq "POOL4 batch: the first hook exception surfaced"
          lane.firstFailure (toString error)
        let notSecond ← failures.true
          "POOL4 batch: the later hook exception did not replace the first"
          (toString error != lane.secondFailure)
        pure (first && notSecond)
     | none => do
        failures.add "POOL4 batch: the first hook exception surfaced" "no exception was raised"
        pure false)
  let noExpiredExchange ← failures.eq
    "POOL4 batch: the expiry-trigger request exchanged nothing" (none : Option Nat)
    (carrierFor? events "/expired-trigger")
  let reused ← failures.true
    "POOL4 batch: the live carrier remains owned and serves the later request" <|
    match afterId?, thirdId? with
    | some afterId, some thirdId => afterId == thirdId
    | _, _ => false
  let acquisitions := carrierAcquires events
  let setupIds :=
    match firstId?, secondId?, thirdId? with
    | some firstId, some secondId, some thirdId => #[firstId, secondId, thirdId]
    | _, _, _ => #[]
  let noReplacement ← failures.true "POOL4 batch: no replacement carrier was acquired" <|
    acquisitions.size == 3 && acquisitions.all fun id => setupIds.contains id
  let firstResponse ← checkFixed failures "POOL4 batch: first setup response" first
  let secondResponse ← checkFixed failures "POOL4 batch: second setup response" second
  let thirdResponse ←
    (match third? with
     | some third => checkFixed failures "POOL4 batch: third setup response" third
     | none => do
        failures.add "POOL4 batch: third setup response" "the setup call raised"
        pure false)
  let afterResponse ←
    (match after? with
     | some after => checkFixed failures "POOL4 batch: later response" after
     | none => do
        failures.add "POOL4 batch: later response" "the later call raised"
        pure false)
  pure (setupDistinct && setupBound && closes && originOk && hooksOk && surfaced &&
    noExpiredExchange && reused && noReplacement && firstResponse && secondResponse &&
    thirdResponse && afterResponse)

/-! ### POOL4 sweep subcase — one caller-invoked whole-pool expiry batch -/

/-- Three origins idle through the same gates: the first two release at time 0 and the third at
time 5. At TTL 10 and time 14, one public sweep expires the first two only, attempts both closes
and both hooks despite the first hook throwing, and leaves the third live. The fresh request then
binds a new carrier to the first expired origin, the second expired origin is not requested, and
the third origin reuses its original carrier. -/
def pool4Sweep (failures : Failures) (makeLane : IO BatchLane) : IO Bool := do
  let lane ← makeLane
  lane.setNow 0
  let firstTask ← IO.asTask (do
    try
      let first ← runSession lane.transport (requestFor 8080 "/sweep-a")
      lane.releaseB
      pure first
    catch error => do
      lane.abort
      throw error)
    _root_.Task.Priority.dedicated
  let secondTask ← IO.asTask (do
    try
      let second ← runSession lane.transport (requestFor 8081 "/sweep-b")
      lane.setNow 5
      lane.releaseC
      pure second
    catch error => do
      lane.abort
      throw error)
    _root_.Task.Priority.dedicated
  let third? ←
    try
      let third ← runSession lane.transport (requestFor 8082 "/sweep-c")
      pure (some third)
    catch _error => do
      lane.abort
      pure none
  let first ← waitTask firstTask
  let second ← waitTask secondTask
  let setupEvents ← lane.events
  lane.setNow 14
  let caught ←
    try
      lane.sweep
      pure (none : Option IO.Error)
    catch error =>
      pure (some error)
  let sweptEvents ← lane.events
  let sweptHooks ← lane.hooks
  let freshA? ←
    try
      let fresh ← runSession lane.transport (requestFor 8080 "/sweep-a2")
      pure (some fresh)
    catch _error =>
      pure none
  let laterC? ←
    try
      let later ← runSession lane.transport (requestFor 8082 "/sweep-c2")
      pure (some later)
    catch _error =>
      pure none
  let events ← lane.events
  let aId? := carrierFor? events "/sweep-a"
  let bId? := carrierFor? events "/sweep-b"
  let cId? := carrierFor? events "/sweep-c"
  let setupIds :=
    match aId?, bId?, cId? with
    | some a, some b, some c => #[a, b, c]
    | _, _, _ => #[]
  let distinct ← failures.true
    "POOL4 sweep: the three setup origins use distinct carriers" <|
    match aId?, bId?, cId? with
    | some a, some b, some c => a != b && a != c && b != c
    | _, _, _ => false
  let sweptCloses := carrierCloses sweptEvents
  let expiredClosed ← failures.true "POOL4 sweep: both expired carriers were closed" <|
    match aId?, bId? with
    | some a, some b =>
        sweptCloses.size == 2 && sweptCloses.contains a && sweptCloses.contains b
    | _, _ => false
  let liveNotClosed ← failures.true "POOL4 sweep: the live carrier was not closed" <|
    match cId? with
    | some c => !(sweptCloses.contains c)
    | none => false
  let sweepNoAcquire ← failures.eq "POOL4 sweep: the sweep acquired no carrier"
    (carrierAcquires setupEvents) (carrierAcquires sweptEvents)
  let sweepNoExchange ← failures.eq "POOL4 sweep: the sweep exchanged nothing"
    (carrierExchanges setupEvents) (carrierExchanges sweptEvents)
  let originA? := lane.canonicalOrigin? (requestFor 8080 "/sweep-a").url
  let originB? := lane.canonicalOrigin? (requestFor 8081 "/sweep-b").url
  let originC? := lane.canonicalOrigin? (requestFor 8082 "/sweep-c").url
  let originsOk ← failures.true "POOL4 sweep: the request URLs have canonical origins" <|
    originA?.isSome && originB?.isSome && originC?.isSome
  let originsDistinct ← failures.true
    "POOL4 sweep: the three setup origins are pairwise distinct" <|
    match originA?, originB?, originC? with
    | some originA, some originB, some originC =>
        originA != originB && originA != originC && originB != originC
    | _, _, _ => false
  let expectedHooks : Array BatchHook :=
    match originA?, originB?, aId?, bId? with
    | some originA, some originB, some a, some b =>
        match eventIndex? sweptEvents (.close a), eventIndex? sweptEvents (.close b) with
        | some aIndex, some bIndex =>
            if aIndex < bIndex then
              #[{ origin := originA, error := BatchError.first },
                { origin := originB, error := BatchError.second }]
            else
              #[{ origin := originB, error := BatchError.first },
                { origin := originA, error := BatchError.second }]
        | _, _ => #[]
    | _, _, _, _ => #[]
  let hooksOk ← failures.eq
    "POOL4 sweep: both hooks ran with their canonical origin and typed error"
    expectedHooks sweptHooks
  let liveNotHooked ← failures.true "POOL4 sweep: the live origin was not hooked" <|
    match originC? with
    | some originC => !(sweptHooks.any fun hook => hook.origin == originC)
    | none => false
  let surfaced ←
    match caught with
    | some error => do
        let firstException ← failures.eq "POOL4 sweep: the first hook exception surfaced"
          lane.firstFailure (toString error)
        let notSecond ← failures.true
          "POOL4 sweep: the later hook exception did not replace the first"
          (toString error != lane.secondFailure)
        pure (firstException && notSecond)
    | none => do
        failures.add "POOL4 sweep: the first hook exception surfaced" "no exception was raised"
        pure false
  let freshId? := carrierFor? events "/sweep-a2"
  let freshCarrier ← failures.true
    "POOL4 sweep: the first expired origin acquires a fresh carrier" <|
    match freshId? with
    | some id => !(setupIds.contains id)
    | none => false
  let laterId? := carrierFor? events "/sweep-c2"
  let liveReused ← failures.true
    "POOL4 sweep: the live origin reuses its original carrier" <|
    match laterId?, cId? with
    | some later, some c => later == c
    | _, _ => false
  let acquisitions := carrierAcquires events
  let onlyRequestedReplacement ← failures.true
    "POOL4 sweep: only the requested expired origin acquires a replacement" <|
    acquisitions.size == setupIds.size + 1 &&
      (match freshId? with
       | some fresh => acquisitions.contains fresh && !(setupIds.contains fresh)
       | none => false)
  let expectedTargets : Array String :=
    #["/sweep-a", "/sweep-b", "/sweep-c", "/sweep-a2", "/sweep-c2"]
  let targets := (carrierExchanges events).map fun (_, target) => target
  let targetsBound ← failures.true
    "POOL4 sweep: every request target reached the fake carrier" <|
    expectedTargets.all fun target => targets.contains target
  let firstResponse ← checkFixed failures "POOL4 sweep: first setup response" first
  let secondResponse ← checkFixed failures "POOL4 sweep: second setup response" second
  let thirdResponse ←
    (match third? with
     | some third => checkFixed failures "POOL4 sweep: third setup response" third
     | none => do
        failures.add "POOL4 sweep: third setup response" "the setup call raised"
        pure false)
  let freshResponse ←
    (match freshA? with
     | some fresh => checkFixed failures "POOL4 sweep: fresh-origin response" fresh
     | none => do
        failures.add "POOL4 sweep: fresh-origin response" "the later call raised"
        pure false)
  let laterResponse ←
    (match laterC? with
     | some later => checkFixed failures "POOL4 sweep: live-reuse response" later
     | none => do
        failures.add "POOL4 sweep: live-reuse response" "the later call raised"
        pure false)
  pure (distinct && expiredClosed && liveNotClosed && sweepNoAcquire && sweepNoExchange &&
    originsOk && originsDistinct && hooksOk && liveNotHooked && surfaced && freshCarrier &&
    liveReused && onlyRequestedReplacement && targetsBound && firstResponse && secondResponse &&
    thirdResponse && freshResponse && laterResponse)

/-- The deterministic idle-expiry contract, over public `Pool.toTransport`/`Session.run` with a
fake carrier and an injected clock. -/
def pool4 (makeLane : Nat → Option Nat → IO ClockLane) (makeBatchLane : IO BatchLane) :
    IO Bool :=
  runCase "POOL4" fun failures => do
    let primary ← pool4Primary failures makeLane
    let defaultLane ← pool4Default failures makeLane
    let zero ← pool4Zero failures makeLane
    let batch ← pool4Batch failures makeBatchLane
    let sweep ← pool4Sweep failures makeBatchLane
    pure (primary && defaultLane && zero && batch && sweep)

/-! ## W3 — a switched 101 carrier is never returned to the pool -/

/-- One fake-carrier exchange for the W3 no-reuse contract: the carrier the pool selected, the
request target, and the status that carrier answered. The three fields are recorded together so a
status assertion is bound to the same record that names its carrier and target. -/
structure W3Exchange where
  carrier : Nat
  target : String
  status : Nat
deriving Repr, BEq

/-- The fake carrier's acquisition, exchange, and close records for the W3 no-reuse contract. -/
structure W3Trace where
  acquired : Array Nat
  exchanges : Array W3Exchange
  closed : Array Nat
deriving Repr, BEq

def w3ExchangeFor? (trace : W3Trace) (target : String) : Option W3Exchange :=
  trace.exchanges.findSome? fun exchange =>
    if exchange.target == target then some exchange else none

def w3CarrierFor? (trace : W3Trace) (target : String) : Option Nat :=
  (w3ExchangeFor? trace target).map fun exchange => exchange.carrier

def w3StatusOf? (result : Except (Failure FakeError) Response) : Option Nat :=
  match result with
  | .ok response => some response.status.code
  | .error _ => none

/-- The returned status is compared with the status in the fake carrier's own
`(carrier, target, status)` exchange record for that target. -/
def w3CheckStatus (failures : Failures) (label : String) (trace : W3Trace)
    (target : String) (result : Except (Failure FakeError) Response) : IO Bool :=
  match w3ExchangeFor? trace target, result with
  | some exchange, .ok response =>
      failures.eq
        s!"{label}: returned status matches carrier {exchange.carrier}'s record for {target}"
        exchange.status response.status.code
  | some _, .error failure => do
      failures.add label s!"the request failed instead of returning a response: {reprStr failure}"
      pure false
  | none, _ => do
      failures.add label s!"the carrier recorded no exchange for {target}"
      pure false

/-- A `101 Switching Protocols` ends the HTTP carrier. Two completed `200` controls share carrier
1; `/upgrade` is answered `101` on carrier 1, which is closed exactly once and never idle; the
next HTTP request is carried by a different carrier, 2, and completes with `200`. Every returned
status is asserted against the status in the carrier's `(carrier, target, status)` record, and the
control, switch, and later-request carriers are read from those same records. -/
def w3NoReuseCase : IO Bool :=
  runCase "pool-101-no-reuse" fun failures => do
    let next ← IO.mkRef 0
    let acquired ← IO.mkRef (#[] : Array Nat)
    let exchanges ← IO.mkRef (#[] : Array W3Exchange)
    let closed ← IO.mkRef (#[] : Array Nat)
    let contentLength ←
      match Header.of? "Content-Length" "5" with
      | .ok header => pure header
      | .error error =>
          throw (IO.userError s!"the W3 fake response header is invalid: {reprStr error}")
    let completed : Response :=
      { version := Version.http11
        status := { code := 200 }
        headers := #[contentLength]
        body := "hello".toUTF8 }
    let switched : Response :=
      { version := Version.http11
        status := { code := 101 }
        headers := #[]
        body := ByteArray.empty }
    let carrier : Http.Session.Pool.Carrier Nat FakeError := {
      acquire := fun _ => do
        let id ← next.modifyGet fun current => (current + 1, current + 1)
        acquired.modify fun seen => seen.push id
        pure (.ok id),
      exchange := fun id request => do
        let status := if request.url.path == "/upgrade" then 101 else 200
        exchanges.modify fun seen =>
          seen.push { carrier := id, target := request.url.path, status := status }
        pure (.ok (if status == 101 then switched else completed)),
      reusable? := fun _ => pure (.ok true),
      close := fun id => do
        closed.modify fun seen => seen.push id
        pure none }
    let config : Http.Session.Pool.Config FakeError :=
      { maxIdlePerOrigin := 1, idleTtlMs := 30_000, now := pure 0 }
    let pool ← Http.Session.Pool.new config carrier
    let transport := Http.Session.Pool.toTransport pool
    let first ← runSession transport (requestFor 8080 "/control-first")
    let second ← runSession transport (requestFor 8080 "/control-reuse")
    let upgrade ← runSession transport (requestFor 8080 "/upgrade")
    let after ← runSession transport (requestFor 8080 "/after")
    let trace : W3Trace := {
      acquired := (← acquired.get)
      exchanges := (← exchanges.get)
      closed := (← closed.get) }
    let firstRel ← w3CheckStatus failures "W3 101 no-reuse: /control-first"
      trace "/control-first" first
    let secondRel ← w3CheckStatus failures "W3 101 no-reuse: /control-reuse"
      trace "/control-reuse" second
    let upgradeRel ← w3CheckStatus failures "W3 101 no-reuse: /upgrade"
      trace "/upgrade" upgrade
    let afterRel ← w3CheckStatus failures "W3 101 no-reuse: /after"
      trace "/after" after
    let controlsOk ← failures.eq "W3 101 no-reuse: both controls return 200"
      #[some 200, some 200] #[w3StatusOf? first, w3StatusOf? second]
    let upgradeOk ← failures.eq "W3 101 no-reuse: /upgrade returns 101"
      (some 101) (w3StatusOf? upgrade)
    let afterOk ← failures.eq "W3 101 no-reuse: /after returns 200"
      (some 200) (w3StatusOf? after)
    let firstCarrier ← failures.eq "W3 101 no-reuse: /control-first runs on carrier 1"
      (some 1) (w3CarrierFor? trace "/control-first")
    let secondCarrier ← failures.eq "W3 101 no-reuse: /control-reuse reuses carrier 1"
      (some 1) (w3CarrierFor? trace "/control-reuse")
    let upgradeCarrier ← failures.eq "W3 101 no-reuse: /upgrade runs on carrier 1"
      (some 1) (w3CarrierFor? trace "/upgrade")
    let closedOnce ← failures.eq
      "W3 101 no-reuse: the switched carrier 1 is closed exactly once" #[1] trace.closed
    let acquiredOk ← failures.eq
      "W3 101 no-reuse: exactly carriers 1 and 2 are acquired" #[1, 2] trace.acquired
    let different ← failures.true
      "W3 101 no-reuse: /after does not reuse the switched carrier"
      (match w3CarrierFor? trace "/upgrade", w3CarrierFor? trace "/after" with
       | some switchedCarrier, some laterCarrier => switchedCarrier != laterCarrier
       | _, _ => false)
    let afterCarrier ← failures.eq "W3 101 no-reuse: /after runs on fresh carrier 2"
      (some 2) (w3CarrierFor? trace "/after")
    pure (firstRel && secondRel && upgradeRel && afterRel && controlsOk && upgradeOk &&
      afterOk && firstCarrier && secondCarrier && upgradeCarrier && closedOnce && acquiredOk &&
      different && afterCarrier)

end SuitePool
