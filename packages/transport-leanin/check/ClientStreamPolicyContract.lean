/-
  Behavior contract for the unified session stream policy: await-only, duplex, and subscription
  streams through the public `Http.Session.Session` stream entry points, over in-memory transport
  and raw-stream fixtures.

  Actor: an in-process Lean caller of `Http.Session.Session.openStreamWith`,
  `Http.Session.Session.openDuplex`, and `Http.Session.Session.openSubscription`, with its own
  `Config` hooks and a scripted in-memory `Transport FixtureError`/`RawStream FixtureError`.

  Boundary: the public session stream entry points and the returned `PolicyStream` and
  `SubscriptionHandle` operations (`streamId?`, `next?`, `await`, `complete`, `cancel`, `deadline`),
  the pure owner-lane values (`OwnerToken.ofWorker`, `OwnerGuard.check`, `OwnerLane.require`), and
  the session's observable seams (`Config.sleep`, `Config.trace`, `Config.streamTrace`,
  `Config.ownerLane?`, `StreamOptions`).

  Rows:
  * `csp-unified-await-policy`: retry with per-attempt stream trace, one cross-origin redirect with
    credential stripping and rejection of credential headers, zero retry budget before submit,
    completed-response body bound, and await-only incremental operations that never consult the
    raw adapter.
  * `csp-unified-duplex-policy`: ordered piece delivery before await, terminal behaviour after a
    delivered piece, running body bound with best-effort cancel, redirect follow versus blocked
    redirect after delivery, missing raw `next?`, cancel recording `.cancelled` and preventing a
    pending replay, and duplex `complete` without the raw adapter.
  * `csp-unified-subscription-policy`: ordered message delivery and matching assembled response,
    raw `complete?` delegation, throwing callback containment with usable handle, message body
    bound before delivery, and owner guard before the raw handle or worker.
  * `csp-owner-guard-refusals`: pure owner-guard decisions and open-time/post-open typed refusals
    before any raw call, with live-path affirmative controls.
  * `csp-unsupported-kind-and-raw-errors`: capability fallback, typed refusal pass-through, thrown
    raw operations mapped to `adapterFailure` on the unified route while the legacy route keeps
    throwing, await-only non-consultation, and missing duplex `next?`.

  Why: a unified stream policy must apply retry, redirect, trace, body bound, owner affinity, and
  typed refusals consistently at one public boundary, and must not hide adapter failures behind a
  refusal or silently touch operations an adapter does not serve.

  Each row prints `PASS <row-id>` or `FAIL <row-id>: <details>`, and the executable exits nonzero
  when any row has a failure. All fixtures are in-memory; no socket, clock, sleep, network, or
  model is used.

  Focused command from the repository root:

      nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build TransportLeanin && lake env lean --run check/ClientStreamPolicyContract.lean'

  These rows need no peer arguments; later adapter rows can take peer arguments.
-/
import Http.Session
import Http.Value
import Http.Wire.Types

namespace ClientStreamPolicyContract

open Http

/-! ## Fixture values and assertions -/

/-- The fixture adapter's own error type. `transient` classifies retryable and `permanent`
classifies permanent, so each row binds a typed adapter error rather than a status code. -/
inductive FixtureError where
  | transient (detail : String)
  | permanent (detail : String)
deriving Repr, BEq, DecidableEq

def classifyFixture : FixtureError → Http.Session.RetryClass
  | .transient _ => .retryable
  | .permanent _ => .permanent

/-- The UTF-8 bytes of `text` as a fixture payload or response body. -/
def utf8 (text : String) : ByteArray := text.toUTF8

def bytesEq (a b : ByteArray) : Bool := a.toList == b.toList

/-- The fixture response constructor. -/
def responseOf (status : Nat) (body : ByteArray := ByteArray.empty)
    (headers : Array Header := #[]) : Response :=
  { status := { code := status }, headers := headers, body := body }

/-- A request for one fixture hop. -/
def requestOf (url : Url) (headers : Array Header := #[]) : Request :=
  { method := .get, url := url, headers := headers }

def originAwaitUrl : Url := { scheme := "http", host := "origin.example", path := "/start" }
def nextAwaitUrl : Url := { scheme := "http", host := "other.example", path := "/b" }
def originDuplexUrl : Url := { scheme := "http", host := "origin.example", path := "/duplex" }
def nextDuplexUrl : Url := { scheme := "http", host := "next.example", path := "/hop" }
def deliveredDuplexUrl : Url :=
  { scheme := "http", host := "origin.example", path := "/delivered" }
def blockedRedirectUrl : Url :=
  { scheme := "http", host := "blocked.example", path := "/stop" }
def fallbackRequestUrl : Url :=
  { scheme := "http", host := "origin.example", path := "/fallback" }
def guardRequestUrl : Url :=
  { scheme := "http", host := "origin.example", path := "/guard" }

def fail (failures : IO.Ref (Array String)) (message : String) : IO Unit :=
  failures.modify (·.push message)

def checkEq {α : Type} [BEq α] [Repr α] (failures : IO.Ref (Array String))
    (label : String) (expected actual : α) : IO Unit := do
  unless expected == actual do
    fail failures s!"{label}: expected {repr expected}, got {repr actual}"

def checkBytes (failures : IO.Ref (Array String)) (label : String)
    (expected actual : ByteArray) : IO Unit := do
  unless bytesEq expected actual do
    fail failures s!"{label}: expected bytes {repr expected.toList}, got {repr actual.toList}"

def checkTrue (failures : IO.Ref (Array String)) (label : String) (detail : String)
    (condition : Bool) : IO Unit := do
  unless condition do
    fail failures s!"{label}: {detail}"

def checkPayloads (failures : IO.Ref (Array String)) (label : String)
    (expected actual : Array ByteArray) : IO Unit := do
  let e := expected.toList.map fun b => b.toList
  let a := actual.toList.map fun b => b.toList
  checkEq failures label e a

def describeEvent? : Option Http.Session.StreamEvent → String
  | none => "none"
  | some (.piece (.data bytes)) => s!"piece.data {repr bytes.toList}"
  | some (.piece (.trailers headers)) => s!"piece.trailers ({headers.size} fields)"
  | some (.message payload) => s!"message {repr payload.toList}"

def streamEventEq (a b : Http.Session.StreamEvent) : Bool :=
  match a, b with
  | .piece (.data x), .piece (.data y) => bytesEq x y
  | .piece (.trailers x), .piece (.trailers y) => x.toList == y.toList
  | .message x, .message y => bytesEq x y
  | _, _ => false

def checkNextOkNone (failures : IO.Ref (Array String)) (label : String)
    (result : Except (Http.Session.StreamPolicyFailure FixtureError)
      (Option Http.Session.StreamEvent)) : IO Unit := do
  match result with
  | .ok none => pure ()
  | .ok (some event) => fail failures s!"{label}: expected .ok none, got {describeEvent? (some event)}"
  | .error failure => fail failures s!"{label}: expected .ok none, got .error {repr failure}"

def checkNextOkEvent (failures : IO.Ref (Array String)) (label : String)
    (expected : Http.Session.StreamEvent)
    (result : Except (Http.Session.StreamPolicyFailure FixtureError)
      (Option Http.Session.StreamEvent)) : IO Unit := do
  match result with
  | .ok (some event) =>
      unless streamEventEq expected event do
        fail failures s!"{label}: expected {describeEvent? (some expected)}, got {describeEvent? (some event)}"
  | .ok none => fail failures s!"{label}: expected {describeEvent? (some expected)}, got .ok none"
  | .error failure => fail failures s!"{label}: expected {describeEvent? (some expected)}, got .error {repr failure}"

def checkResponseResult (failures : IO.Ref (Array String)) (label : String)
    (result : Except (Http.Session.StreamPolicyFailure FixtureError) Response)
    (status : Nat) (body : ByteArray) : IO Unit := do
  match result with
  | .error failure =>
      fail failures s!"{label}: expected response {status} body {repr body.toList}, got .error {repr failure}"
  | .ok response =>
      checkEq failures s!"{label}: status" status response.status.code
      checkBytes failures s!"{label}: body" body response.body

def checkFailureResult {α : Type} (failures : IO.Ref (Array String)) (label : String)
    (result : Except (Http.Session.StreamPolicyFailure FixtureError) α)
    (expected : Http.Session.StreamPolicyFailure FixtureError) : IO Unit := do
  match result with
  | .error actual => checkEq failures label expected actual
  | .ok _ => fail failures s!"{label}: expected .error {repr expected}, got .ok"

def checkOkUnit (failures : IO.Ref (Array String)) (label : String)
    (result : Except (Http.Session.StreamPolicyFailure FixtureError) Unit) : IO Unit := do
  match result with
  | .ok () => pure ()
  | .error failure => fail failures s!"{label}: expected .ok (), got .error {repr failure}"

def checkOkStreamId (failures : IO.Ref (Array String)) (label : String)
    (expected : Option UInt32)
    (result : Except (Http.Session.StreamPolicyFailure FixtureError) (Option UInt32)) : IO Unit := do
  match result with
  | .ok actual => checkEq failures label expected actual
  | .error failure => fail failures s!"{label}: expected .ok {repr expected}, got .error {repr failure}"

def describeRedirectResult : Http.Session.RedirectTraceResult → String
  | .resolved _ _ => "resolved"
  | .unsupported => "unsupported"
  | .blocked _ => "blocked"

def policyRefusal (refusal : Http.Session.StreamRefusal) :
    Http.Session.StreamPolicyFailure FixtureError :=
  .refusal refusal

def policyStreamFailure (failure : Http.Session.StreamFailure FixtureError) :
    Http.Session.StreamPolicyFailure FixtureError :=
  .stream failure

def checkOwnerResult (failures : IO.Ref (Array String)) (label : String)
    (expected actual : Except Http.Session.OwnerRefusal Unit) : IO Unit := do
  match expected, actual with
  | .ok (), .ok () => pure ()
  | .error expectedRefusal, .error actualRefusal =>
      checkEq failures label expectedRefusal actualRefusal
  | .ok (), .error actualRefusal =>
      fail failures s!"{label}: expected .ok (), got .error {repr actualRefusal}"
  | .error expectedRefusal, .ok () =>
      fail failures s!"{label}: expected .error {repr expectedRefusal}, got .ok ()"

/-! ## In-memory transport and raw-stream fixture -/

/-- Per-raw-handle call counters, so every refusal and non-consultation assertion binds to the
exact fixture instance that produced it. -/
structure RawCounters where
  streamIdCalls : IO.Ref Nat
  awaitCalls : IO.Ref Nat
  nextCalls : IO.Ref Nat
  completeCalls : IO.Ref Nat
  cancelCalls : IO.Ref Nat
  deadlineCalls : IO.Ref Nat

def RawCounters.new : IO RawCounters := do
  let streamIdCalls ← IO.mkRef (0 : Nat)
  let awaitCalls ← IO.mkRef (0 : Nat)
  let nextCalls ← IO.mkRef (0 : Nat)
  let completeCalls ← IO.mkRef (0 : Nat)
  let cancelCalls ← IO.mkRef (0 : Nat)
  let deadlineCalls ← IO.mkRef (0 : Nat)
  pure { streamIdCalls, awaitCalls, nextCalls, completeCalls, cancelCalls, deadlineCalls }

/-- Build a raw stream whose operations return fixed typed outcomes and count every raw call. -/
def makeRaw (rc : RawCounters)
    (streamIdResult : Except (Http.Session.StreamPolicyFailure FixtureError) (Option UInt32))
    (awaitResult : Except (Http.Session.StreamPolicyFailure FixtureError) Response)
    (nextResult : Option (Except (Http.Session.StreamPolicyFailure FixtureError)
      (Option Http.Session.StreamEvent)) := none)
    (completeResult : Option (Except (Http.Session.StreamPolicyFailure FixtureError) Unit) := none)
    (cancelResult : Except (Http.Session.StreamPolicyFailure FixtureError) Unit := .ok ())
    (deadlineResult : Except (Http.Session.StreamPolicyFailure FixtureError) Unit := .ok ()) :
    Http.Session.RawStream FixtureError :=
  { streamId? := do
      rc.streamIdCalls.modify (· + 1)
      pure streamIdResult
    await := do
      rc.awaitCalls.modify (· + 1)
      pure awaitResult
    next? := match nextResult with
      | none => none
      | some result => some (do
          rc.nextCalls.modify (· + 1)
          pure result)
    complete? := match completeResult with
      | none => none
      | some result => some (do
          rc.completeCalls.modify (· + 1)
          pure result)
    cancel := do
      rc.cancelCalls.modify (· + 1)
      pure cancelResult
    deadline := do
      rc.deadlineCalls.modify (· + 1)
      pure deadlineResult }

/-- One scripted `next?` call sequence: each call pops the next event, then reports `.ok none`.
The `index` ref makes the order fixture-local rather than shared between streams. -/
def scriptedNext (rc : RawCounters) (index : IO.Ref Nat)
    (events : Array Http.Session.StreamEvent) :
    IO (Except (Http.Session.StreamPolicyFailure FixtureError)
      (Option Http.Session.StreamEvent)) := do
  rc.nextCalls.modify (· + 1)
  let i ← index.get
  index.set (i + 1)
  match events[i]? with
  | some event => pure (.ok (some event))
  | none => pure (.ok none)

/-- The session hooks recorded by one row subcase. -/
structure Hooks where
  sleeps : IO.Ref (Array Nat)
  traces : IO.Ref (Array (Http.Session.TraceEvent FixtureError))
  streamTraces : IO.Ref (Array (Http.Session.StreamTraceEvent FixtureError))
  events : IO.Ref (Array String)
  opens : IO.Ref Nat
  sends : IO.Ref Nat

def Hooks.new : IO Hooks := do
  let sleeps ← IO.mkRef (#[] : Array Nat)
  let traces ← IO.mkRef (#[] : Array (Http.Session.TraceEvent FixtureError))
  let streamTraces ← IO.mkRef (#[] : Array (Http.Session.StreamTraceEvent FixtureError))
  let events ← IO.mkRef (#[] : Array String)
  let opens ← IO.mkRef (0 : Nat)
  let sends ← IO.mkRef (0 : Nat)
  pure { sleeps, traces, streamTraces, events, opens, sends }

def basePolicy (maxAttempts : Nat := 3)
    (initialDelayMs : Nat := 25) : Http.Policy.Retry.Policy Nat :=
  { maxAttempts := maxAttempts
    initialDelayMs := initialDelayMs
    maxDelayMs := 10_000
    multiplier := 2
    jitterCapMs := 0 }

def makeConfig (hooks : Hooks) (policy : Http.Policy.Retry.Policy Nat := basePolicy)
    (lane? : Option Http.Session.OwnerLane := none) : Http.Session.Config FixtureError :=
  { classify := classifyFixture
    policy := policy
    sleep := fun ms => hooks.sleeps.modify (·.push ms)
    trace := fun event => hooks.traces.modify (·.push event)
    streamTrace := fun event => hooks.streamTraces.modify (·.push event)
    ownerLane? := lane? }

def makeTransport (hooks : Hooks)
    (openPolicy? : Option (Request → Http.Session.StreamKind →
      IO (Except (Http.Session.StreamPolicyFailure FixtureError)
        (Http.Session.RawStream FixtureError))) := none)
    (openStream? : Option (Request →
      IO (Except (Http.Session.StreamFailure FixtureError)
        (Http.Session.StreamHandle FixtureError))) := none) :
    Http.Session.Transport FixtureError :=
  { send := fun _ => do
      hooks.sends.modify (· + 1)
      pure (.error (.permanent "whole-response send is not part of a stream row"))
    openStream? := openStream?
    openStreamPolicy? := openPolicy? }

def sessionOf (_hooks : Hooks) (transport : Http.Session.Transport FixtureError)
    (config : Http.Session.Config FixtureError) : Http.Session.Session FixtureError :=
  { config := config, transport := transport }

/-! ## Row `csp-unified-await-policy` -/

def awaitPolicyRow : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)

  -- Retryable first failure with allocated ids, replay after sleep, stream trace for both attempts,
  -- and await-only next?/complete never consulting the raw adapter.
  let hooks ← Hooks.new
  let rc ← RawCounters.new
  let retryRequest := requestOf originAwaitUrl
  let firstRaw := makeRaw rc (.ok (some 1))
    (.error (.stream (.transport (.transient "first attempt"))))
    (some (.ok (some (.message (utf8 "never")))))
    (some (.ok ()))
  let secondRaw := makeRaw rc (.ok (some 3))
    (.ok (responseOf 200 (utf8 "ok")))
    (some (.ok (some (.message (utf8 "never")))))
    (some (.ok ()))
  let openCount ← IO.mkRef (0 : Nat)
  let transport := makeTransport hooks (some fun _ _ => do
    let n ← openCount.modifyGet fun n => (n, n + 1)
    if n == 0 then pure (.ok firstRaw) else pure (.ok secondRaw))
  let session := sessionOf hooks transport (makeConfig hooks (basePolicy 3 25))
  match ← Http.Session.Session.openStreamWith session retryRequest
      (kind := .awaitOnly) (options := {}) with
  | .error failure => fail failures s!"await retry: open refused: {repr failure}"
  | .ok stream => do
      checkOkStreamId failures "await retry: first allocated id" (some 1) (← stream.streamId?)
      checkResponseResult failures "await retry: terminal response" (← stream.await) 200 (utf8 "ok")
      checkOkStreamId failures "await retry: replayed id" (some 3) (← stream.streamId?)
      checkNextOkNone failures "await retry: await-only next? returns .ok none" (← stream.next?)
      checkOkUnit failures "await retry: await-only complete returns .ok ()" (← stream.complete)
      checkEq failures "await retry: raw next? untouched" 0 (← rc.nextCalls.get)
      checkEq failures "await retry: raw complete? untouched" 0 (← rc.completeCalls.get)
      checkEq failures "await retry: sleeps" #[(25 : Nat)] (← hooks.sleeps.get)
      checkEq failures "await retry: opens" 2 (← openCount.get)
      checkEq failures "await retry: whole-response trace untouched" 0 (← hooks.traces.get).size
      match (← hooks.streamTraces.get).toList with
      | [.attempt req1 id1 outcome1, .attempt req2 id2 outcome2] => do
          checkEq failures "await retry: first trace request" originAwaitUrl req1.url
          checkEq failures "await retry: first trace id" 1 id1
          match outcome1 with
          | .error failure =>
              match failure with
              | .transport error =>
                  checkEq failures "await retry: first trace outcome"
                    (.transient "first attempt") error
              | other => fail failures s!"await retry: first trace failure {repr other}"
          | .ok _ => fail failures "await retry: first trace should be an error"
          checkEq failures "await retry: second trace request" originAwaitUrl req2.url
          checkEq failures "await retry: second trace id" 3 id2
          match outcome2 with
          | .error failure => fail failures s!"await retry: second trace error {repr failure}"
          | .ok response =>
              checkEq failures "await retry: second trace status" 200 response.status.code
              checkBytes failures "await retry: second trace body" (utf8 "ok") response.body
      | other =>
          fail failures s!"await retry: expected two streamTrace attempts, got {other.length}"

  -- Affirmative controls on the same raw counters: the duplex raw next? and subscription raw
  -- complete? increment the counters that the await-only stream left at zero.
  let controlHooks ← Hooks.new
  let controlDuplex := makeRaw rc (.ok (some 5)) (.ok (responseOf 200))
    (some (.ok (some (.piece (.data (utf8 "x")))))) none
  let controlOpenCount ← IO.mkRef (0 : Nat)
  let controlTransport := makeTransport controlHooks (some fun _ _ => do
    controlOpenCount.modify (· + 1)
    pure (.ok controlDuplex))
  let controlSession := sessionOf controlHooks controlTransport (makeConfig controlHooks)
  match ← Http.Session.Session.openStreamWith controlSession retryRequest
      (kind := .duplex) (options := {}) with
  | .error failure => fail failures s!"await retry: duplex control open refused: {repr failure}"
  | .ok stream => do
      checkNextOkEvent failures "await retry: duplex control delivers raw piece"
        (.piece (.data (utf8 "x"))) (← stream.next?)
  checkEq failures "await retry: raw next? live control" 1 (← rc.nextCalls.get)
  let controlSubscriptionRaw := makeRaw rc (.ok (some 6)) (.ok (responseOf 200))
    none (some (.ok ()))
  let subTransport := makeTransport controlHooks (some fun _ _ => pure (.ok controlSubscriptionRaw))
  let subSession := sessionOf controlHooks subTransport (makeConfig controlHooks)
  let callbackCalls ← IO.mkRef (0 : Nat)
  match ← Http.Session.Session.openSubscription subSession retryRequest
      (fun _ => callbackCalls.modify (· + 1)) (options := {}) with
  | .error failure => fail failures s!"await retry: subscription control open refused: {repr failure}"
  | .ok handle => do
      checkOkUnit failures "await retry: subscription control completes" (← handle.complete)
  checkEq failures "await retry: raw complete? live control" 1 (← rc.completeCalls.get)

  -- Followable cross-origin redirect: resolve and follow one hop, trace redirect before the next
  -- request, and strip Authorization/Cookie/Proxy-Authorization (and Host) on the next request.
  let redirectHooks ← Hooks.new
  let openedRequests ← IO.mkRef (#[] : Array Request)
  let redirectTransportHooks := redirectHooks
  let redirectRaw1 := makeRaw (← RawCounters.new) (.ok (some 1))
    (.ok (responseOf 302 ByteArray.empty
      #[Header.ofValid "Location" "http://other.example/b" (by decide)]))
  let redirectRaw2 := makeRaw (← RawCounters.new) (.ok (some 3))
    (.ok (responseOf 200 (utf8 "redirected")))
  let redirectOpenCount ← IO.mkRef (0 : Nat)
  let redirectConfig : Http.Session.Config FixtureError :=
    { (makeConfig redirectHooks) with
      trace := fun event => do
        match event with
        | .redirect _ _ _ _ => redirectHooks.events.modify (·.push "redirect")
        | _ => redirectHooks.events.modify (·.push "trace-attempt")
        redirectHooks.traces.modify (·.push event)
      streamTrace := fun event => do
        match event with
        | .attempt _ streamId _ =>
            redirectHooks.events.modify (·.push s!"streamTrace:{streamId}")
        redirectHooks.streamTraces.modify (·.push event) }
  let redirectTransport := makeTransport redirectTransportHooks (some fun request _ => do
    openedRequests.modify (·.push request)
    redirectHooks.events.modify (·.push s!"open:{request.url.host}{request.url.path}")
    let n ← redirectOpenCount.modifyGet fun n => (n, n + 1)
    if n == 0 then pure (.ok redirectRaw1) else pure (.ok redirectRaw2))
  let redirectSession := sessionOf redirectTransportHooks redirectTransport redirectConfig
  let redirectHeaders : Array Header := #[
    Header.ofValid "Authorization" "Bearer secret" (by decide),
    Header.ofValid "Cookie" "session=abc" (by decide),
    Header.ofValid "Proxy-Authorization" "Basic xyz" (by decide),
    Header.ofValid "X-Keep" "kept" (by decide)]
  let redirectRequest := requestOf originAwaitUrl redirectHeaders
  match ← Http.Session.Session.openStreamWith redirectSession redirectRequest
      (kind := .awaitOnly) (options := {}) with
  | .error failure => fail failures s!"await redirect: open refused: {repr failure}"
  | .ok stream => do
      checkResponseResult failures "await redirect: final response" (← stream.await) 200
        (utf8 "redirected")
      checkEq failures "await redirect: opens" 2 (← redirectOpenCount.get)
      checkEq failures "await redirect: event order"
        #["open:origin.example/start", "streamTrace:1", "redirect",
          "open:other.example/b", "streamTrace:3"]
        (← redirectHooks.events.get)
      let expectedNextHeaders : Array Header :=
        #[Header.ofValid "X-Keep" "kept" (by decide)]
      match (← openedRequests.get).toList with
      | [first, second] => do
          checkEq failures "await redirect: first request url" originAwaitUrl first.url
          checkEq failures "await redirect: next request url" nextAwaitUrl second.url
          checkEq failures "await redirect: next request method" Method.get second.method
          checkEq failures "await redirect: next request headers"
            expectedNextHeaders.toList second.headers.toList
      | other => fail failures s!"await redirect: expected two requests, got {other.length}"
      match (← redirectHooks.traces.get).toList with
      | [.redirect sent sentResponse location result] => do
          checkEq failures "await redirect: trace request url" originAwaitUrl sent.url
          checkEq failures "await redirect: trace response status" 302 sentResponse.status.code
          checkEq failures "await redirect: trace raw location"
            "http://other.example/b" location
          match result with
          | .resolved destination decision =>
              checkEq failures "await redirect: resolved destination"
                nextAwaitUrl destination
              match decision with
              | .follow next => do
                  checkEq failures "await redirect: followed destination"
                    nextAwaitUrl next.request.url
                  checkEq failures "await redirect: followed cross origin" true next.crossOrigin
                  checkEq failures "await redirect: followed count" 1 next.followed
                  checkEq failures "await redirect: followed headers"
                    expectedNextHeaders.toList next.request.headers.toList
              | .notFollowed reason =>
                  fail failures s!"await redirect: expected follow, got notFollowed {repr reason}"
          | other => do
              fail failures
                s!"await redirect: unexpected redirect trace result {describeRedirectResult other}"
      | other => fail failures s!"await redirect: expected one redirect trace, got {other.length}"
      match (← redirectHooks.streamTraces.get).toList with
      | [.attempt r1 id1 o1, .attempt r2 id2 o2] => do
          checkEq failures "await redirect: trace1 url" originAwaitUrl r1.url
          checkEq failures "await redirect: trace1 id" 1 id1
          match o1 with
          | .ok response => checkEq failures "await redirect: trace1 status" 302 response.status.code
          | .error failure => fail failures s!"await redirect: trace1 error {repr failure}"
          checkEq failures "await redirect: trace2 url" nextAwaitUrl r2.url
          checkEq failures "await redirect: trace2 id" 3 id2
          match o2 with
          | .ok response =>
              checkEq failures "await redirect: trace2 status" 200 response.status.code
              checkBytes failures "await redirect: trace2 body" (utf8 "redirected") response.body
          | .error failure => fail failures s!"await redirect: trace2 error {repr failure}"
      | other =>
          fail failures s!"await redirect: expected two streamTrace attempts, got {other.length}"

  -- Zero attempt budget refuses before any open.
  let zeroHooks ← Hooks.new
  let zeroOpens ← IO.mkRef (0 : Nat)
  let zeroTransport := makeTransport zeroHooks (some fun _ _ => do
    zeroOpens.modify (· + 1)
    pure (.error (.stream (.unsupported))))
  let zeroSession := sessionOf zeroHooks zeroTransport (makeConfig zeroHooks (basePolicy 0 25))
  match ← Http.Session.Session.openStreamWith zeroSession retryRequest
      (kind := .awaitOnly) (options := {}) with
  | .ok _ => fail failures "await zero budget: open unexpectedly succeeded"
  | .error failure =>
      checkEq failures "await zero budget: refusal"
        (.stream (.invalidRetryBudget)) failure
  checkEq failures "await zero budget: no open" 0 (← zeroOpens.get)
  checkEq failures "await zero budget: no sleep" 0 (← zeroHooks.sleeps.get).size

  -- Completed-response body bound: over-limit refuses with the selected limit; exactly at the
  -- limit is accepted.
  let limitHooks ← Hooks.new
  let overRaw := makeRaw (← RawCounters.new) (.ok (some 1))
    (.ok (responseOf 200 (utf8 "12345")))
  let overTransport := makeTransport limitHooks (some fun _ _ => pure (.ok overRaw))
  let overSession := sessionOf limitHooks overTransport (makeConfig limitHooks)
  match ← Http.Session.Session.openStreamWith overSession retryRequest
      (kind := .awaitOnly) (options := { maxBodyBytes := some 4 }) with
  | .error failure => fail failures s!"await limit over: open refused: {repr failure}"
  | .ok stream =>
      checkFailureResult failures "await limit over: refusal"
        (← stream.await) (.refusal (.bodyTooLarge 4))
  let atRaw := makeRaw (← RawCounters.new) (.ok (some 1))
    (.ok (responseOf 200 (utf8 "1234")))
  let atTransport := makeTransport limitHooks (some fun _ _ => pure (.ok atRaw))
  let atSession := sessionOf limitHooks atTransport (makeConfig limitHooks)
  match ← Http.Session.Session.openStreamWith atSession retryRequest
      (kind := .awaitOnly) (options := { maxBodyBytes := some 4 }) with
  | .error failure => fail failures s!"await limit at: open refused: {repr failure}"
  | .ok stream =>
      checkResponseResult failures "await limit at: accepted" (← stream.await) 200
        (utf8 "1234")

  failures.get

/-! ## Row `csp-unified-duplex-policy` -/

def duplexPolicyRow : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)
  let req := requestOf originDuplexUrl

  -- Ordered data then trailers before await, with await returning the assembled response.
  let streamHooks ← Hooks.new
  let streamRc ← RawCounters.new
  let nextIndex ← IO.mkRef (0 : Nat)
  let trailerFields : Array Header := #[Header.ofValid "X-Trail" "done" (by decide)]
  let streamEvents : Array Http.Session.StreamEvent := #[
    .piece (.data (utf8 "ab")),
    .piece (.data (utf8 "cd")),
    .piece (.trailers trailerFields)]
  let streamRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw streamRc (.ok (some 1)) (.ok (responseOf 200 (utf8 "abcd")))) with
      next? := some (scriptedNext streamRc nextIndex streamEvents) }
  let streamTransport := makeTransport streamHooks (some fun _ _ => pure (.ok streamRaw))
  let streamSession := sessionOf streamHooks streamTransport (makeConfig streamHooks)
  match ← Http.Session.Session.openDuplex streamSession req (options := {}) with
  | .error failure => fail failures s!"duplex order: open refused: {repr failure}"
  | .ok stream => do
      checkNextOkEvent failures "duplex order: first data piece"
        (.piece (.data (utf8 "ab"))) (← stream.next?)
      checkNextOkEvent failures "duplex order: second data piece"
        (.piece (.data (utf8 "cd"))) (← stream.next?)
      checkNextOkEvent failures "duplex order: trailers piece"
        (.piece (.trailers trailerFields)) (← stream.next?)
      checkNextOkNone failures "duplex order: next? ends" (← stream.next?)
      checkEq failures "duplex order: raw next calls" 4 (← streamRc.nextCalls.get)
      checkResponseResult failures "duplex order: assembled await" (← stream.await) 200
        (utf8 "abcd")
      checkEq failures "duplex order: raw await calls" 1 (← streamRc.awaitCalls.get)

  -- Once a piece was delivered, a later retryable failure is terminal (no replay).
  let terminalHooks ← Hooks.new
  let terminalRc ← RawCounters.new
  let terminalRaw := makeRaw terminalRc (.ok (some 1))
    (.error (.stream (.transport (.transient "late failure"))))
    (some (.ok (some (.piece (.data (utf8 "ab"))))))
    none
  let terminalOpens ← IO.mkRef (0 : Nat)
  let terminalTransport := makeTransport terminalHooks (some fun _ _ => do
    terminalOpens.modify (· + 1)
    pure (.ok terminalRaw))
  let terminalSession := sessionOf terminalHooks terminalTransport
    (makeConfig terminalHooks (basePolicy 3 10))
  match ← Http.Session.Session.openDuplex terminalSession req (options := {}) with
  | .error failure => fail failures s!"duplex terminal: open refused: {repr failure}"
  | .ok stream => do
      checkNextOkEvent failures "duplex terminal: piece delivered"
        (.piece (.data (utf8 "ab"))) (← stream.next?)
      checkFailureResult failures "duplex terminal: later retryable failure is terminal"
        (← stream.await) (.stream (.transport (.transient "late failure")))
      checkEq failures "duplex terminal: no replay open" 1 (← terminalOpens.get)
      checkEq failures "duplex terminal: no replay sleep" 0 (← terminalHooks.sleeps.get).size
      checkEq failures "duplex terminal: one stream trace" 1
        (← terminalHooks.streamTraces.get).size

  -- Affirmative control: without a delivered piece, the same retryable failure replays after sleep.
  let replayHooks ← Hooks.new
  let replayRc1 ← RawCounters.new
  let replayRc2 ← RawCounters.new
  let replayRaw1 := makeRaw replayRc1 (.ok (some 1))
    (.error (.stream (.transport (.transient "before delivery"))))
  let replayRaw2 := makeRaw replayRc2 (.ok (some 3))
    (.ok (responseOf 200 (utf8 "recovered")))
  let replayOpens ← IO.mkRef (0 : Nat)
  let replayTransport := makeTransport replayHooks (some fun _ _ => do
    let n ← replayOpens.modifyGet fun n => (n, n + 1)
    if n == 0 then pure (.ok replayRaw1) else pure (.ok replayRaw2))
  let replaySession := sessionOf replayHooks replayTransport
    (makeConfig replayHooks (basePolicy 3 10))
  match ← Http.Session.Session.openDuplex replaySession req (options := {}) with
  | .error failure => fail failures s!"duplex replay control: open refused: {repr failure}"
  | .ok stream => do
      checkResponseResult failures "duplex replay control: recovered"
        (← stream.await) 200 (utf8 "recovered")
      checkEq failures "duplex replay control: opens" 2 (← replayOpens.get)
      checkEq failures "duplex replay control: sleeps" #[(10 : Nat)]
        (← replayHooks.sleeps.get)

  -- Running body bound: over-limit piece is refused before forwarding and cancels best-effort;
  -- exactly at the limit is accepted.
  let boundHooks ← Hooks.new
  let boundRc ← RawCounters.new
  let boundNextIndex ← IO.mkRef (0 : Nat)
  let boundRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw boundRc (.ok (some 1)) (.ok (responseOf 200 (utf8 "abcdef")))) with
      next? := some (scriptedNext boundRc boundNextIndex #[
        .piece (.data (utf8 "abc")),
        .piece (.data (utf8 "def"))]) }
  let boundTransport := makeTransport boundHooks (some fun _ _ => pure (.ok boundRaw))
  let boundSession := sessionOf boundHooks boundTransport (makeConfig boundHooks)
  match ← Http.Session.Session.openDuplex boundSession req
      (options := { maxBodyBytes := some 5 }) with
  | .error failure => fail failures s!"duplex bound: open refused: {repr failure}"
  | .ok stream => do
      checkNextOkEvent failures "duplex bound: first piece delivered"
        (.piece (.data (utf8 "abc"))) (← stream.next?)
      checkFailureResult failures "duplex bound: over-limit refused"
        (← stream.next?) (.refusal (.bodyTooLarge 5))
      checkEq failures "duplex bound: raw next calls" 2 (← boundRc.nextCalls.get)
      checkEq failures "duplex bound: one best-effort cancel" 1 (← boundRc.cancelCalls.get)
  let exactHooks ← Hooks.new
  let exactRc ← RawCounters.new
  let exactIndex ← IO.mkRef (0 : Nat)
  let exactRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw exactRc (.ok (some 1)) (.ok (responseOf 200 (utf8 "abcde")))) with
      next? := some (scriptedNext exactRc exactIndex #[
        .piece (.data (utf8 "ab")),
        .piece (.data (utf8 "cde"))]) }
  let exactTransport := makeTransport exactHooks (some fun _ _ => pure (.ok exactRaw))
  let exactSession := sessionOf exactHooks exactTransport (makeConfig exactHooks)
  match ← Http.Session.Session.openDuplex exactSession req
      (options := { maxBodyBytes := some 5 }) with
  | .error failure => fail failures s!"duplex bound exact: open refused: {repr failure}"
  | .ok stream => do
      checkNextOkEvent failures "duplex bound exact: first piece"
        (.piece (.data (utf8 "ab"))) (← stream.next?)
      checkNextOkEvent failures "duplex bound exact: piece at limit"
        (.piece (.data (utf8 "cde"))) (← stream.next?)
      checkEq failures "duplex bound exact: no cancel" 0 (← exactRc.cancelCalls.get)

  -- Followable redirect with no delivered events follows to the next hop.
  let followHooks ← Hooks.new
  let followRc1 ← RawCounters.new
  let followRc2 ← RawCounters.new
  let followRaw1 := makeRaw followRc1 (.ok (some 1))
    (.ok (responseOf 302 ByteArray.empty
      #[Header.ofValid "Location" "http://next.example/hop" (by decide)]))
  let followRaw2 := makeRaw followRc2 (.ok (some 3))
    (.ok (responseOf 200 (utf8 "hop-ok")))
  let followOpens ← IO.mkRef (0 : Nat)
  let followTransport := makeTransport followHooks (some fun request _ => do
    let n ← followOpens.modifyGet fun n => (n, n + 1)
    if n == 0 then
      pure (.ok followRaw1)
    else do
      checkEq failures "duplex follow: next hop url" nextDuplexUrl request.url
      pure (.ok followRaw2))
  let followSession := sessionOf followHooks followTransport (makeConfig followHooks)
  match ← Http.Session.Session.openDuplex followSession req (options := {}) with
  | .error failure => fail failures s!"duplex follow: open refused: {repr failure}"
  | .ok stream => do
      checkResponseResult failures "duplex follow: next hop response"
        (← stream.await) 200 (utf8 "hop-ok")
      checkEq failures "duplex follow: opens" 2 (← followOpens.get)
      checkEq failures "duplex follow: first raw cancelled best-effort" 1
        (← followRc1.cancelCalls.get)
      match (← followHooks.traces.get).toList with
      | [.redirect sent sentResponse location result] => do
          checkEq failures "duplex follow: redirect request url" originDuplexUrl sent.url
          checkEq failures "duplex follow: redirect response status" 302 sentResponse.status.code
          checkEq failures "duplex follow: redirect location" "http://next.example/hop" location
          match result with
          | .resolved destination (.follow next) =>
              checkEq failures "duplex follow: resolved destination" nextDuplexUrl destination
              checkEq failures "duplex follow: followed destination" nextDuplexUrl next.request.url
              checkEq failures "duplex follow: followed count" 1 next.followed
          | other => do
              fail failures
                s!"duplex follow: unexpected redirect result {describeRedirectResult other}"
      | other => fail failures s!"duplex follow: expected one redirect trace, got {other.length}"

  -- Followable redirect after a delivered event is blocked and returns the redirect response.
  let blockedHooks ← Hooks.new
  let blockedRc ← RawCounters.new
  let blockedIndex ← IO.mkRef (0 : Nat)
  let blockedRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw blockedRc (.ok (some 1))
        (.ok (responseOf 302 (utf8 "redirect-body")
          #[Header.ofValid "Location" "http://blocked.example/stop" (by decide)]))) with
      next? := some (scriptedNext blockedRc blockedIndex #[
        .piece (.data (utf8 "first"))]) }
  let blockedOpens ← IO.mkRef (0 : Nat)
  let blockedTransport := makeTransport blockedHooks (some fun _ _ => do
    blockedOpens.modify (· + 1)
    pure (.ok blockedRaw))
  let blockedSession := sessionOf blockedHooks blockedTransport (makeConfig blockedHooks)
  let blockedRequest := requestOf deliveredDuplexUrl
  match ← Http.Session.Session.openDuplex blockedSession blockedRequest
      (options := {}) with
  | .error failure => fail failures s!"duplex blocked: open refused: {repr failure}"
  | .ok stream => do
      checkNextOkEvent failures "duplex blocked: piece delivered"
        (.piece (.data (utf8 "first"))) (← stream.next?)
      checkResponseResult failures "duplex blocked: redirect response returned"
        (← stream.await) 302 (utf8 "redirect-body")
      checkEq failures "duplex blocked: no second open" 1 (← blockedOpens.get)
      match (← blockedHooks.traces.get).toList with
      | [.redirect sent sentResponse location result] => do
          checkEq failures "duplex blocked: redirect request url" deliveredDuplexUrl sent.url
          checkEq failures "duplex blocked: redirect response status" 302 sentResponse.status.code
          checkEq failures "duplex blocked: redirect location"
            "http://blocked.example/stop" location
          match result with
          | .blocked destination =>
              checkEq failures "duplex blocked: blocked destination"
                blockedRedirectUrl destination
          | other => do
              fail failures
                s!"duplex blocked: expected blocked result, got {describeRedirectResult other}"
      | other => fail failures s!"duplex blocked: expected one redirect trace, got {other.length}"

  -- Missing raw next? after submission returns unsupportedKind after best-effort cancel.
  let missingHooks ← Hooks.new
  let missingRc ← RawCounters.new
  let missingRaw := makeRaw missingRc (.ok (some 1)) (.ok (responseOf 200))
  let missingTransport := makeTransport missingHooks (some fun _ _ => pure (.ok missingRaw))
  let missingSession := sessionOf missingHooks missingTransport (makeConfig missingHooks)
  match ← Http.Session.Session.openDuplex missingSession req (options := {}) with
  | .error failure => fail failures s!"duplex missing next?: open refused: {repr failure}"
  | .ok stream => do
      checkFailureResult failures "duplex missing next?: refusal"
        (← stream.next?) (.refusal (.unsupportedKind .duplex))
      checkEq failures "duplex missing next?: one cancel" 1 (← missingRc.cancelCalls.get)

  -- cancel records `.cancelled` and prevents a pending replay.
  let cancelHooks ← Hooks.new
  let cancelRc ← RawCounters.new
  let cancelRaw := makeRaw cancelRc (.ok (some 1))
    (.error (.stream (.transport (.transient "retryable before cancel"))))
  let cancelOpens ← IO.mkRef (0 : Nat)
  let cancelTransport := makeTransport cancelHooks (some fun _ _ => do
    cancelOpens.modify (· + 1)
    pure (.ok cancelRaw))
  let cancelSession := sessionOf cancelHooks cancelTransport
    (makeConfig cancelHooks (basePolicy 3 10))
  match ← Http.Session.Session.openDuplex cancelSession req (options := {}) with
  | .error failure => fail failures s!"duplex cancel: open refused: {repr failure}"
  | .ok stream => do
      checkOkUnit failures "duplex cancel: cancel returns ok" (← stream.cancel)
      checkEq failures "duplex cancel: raw cancel forwarded" 1 (← cancelRc.cancelCalls.get)
      checkFailureResult failures "duplex cancel: await reports cancelled"
        (← stream.await) (.stream (.cancelled))
      checkEq failures "duplex cancel: pending replay prevented" 1 (← cancelOpens.get)
      checkEq failures "duplex cancel: no replay sleep" 0 (← cancelHooks.sleeps.get).size
      checkEq failures "duplex cancel: one stream trace" 1
        (← cancelHooks.streamTraces.get).size

  -- Duplex complete returns ok without consulting raw complete?, with a subscription live control.
  let completeRc ← RawCounters.new
  let completeHooks ← Hooks.new
  let completeRaw := makeRaw completeRc (.ok (some 1)) (.ok (responseOf 200))
    none (some (.ok ()))
  let completeTransport := makeTransport completeHooks (some fun _ _ => pure (.ok completeRaw))
  let completeSession := sessionOf completeHooks completeTransport (makeConfig completeHooks)
  match ← Http.Session.Session.openDuplex completeSession req (options := {}) with
  | .error failure => fail failures s!"duplex complete: open refused: {repr failure}"
  | .ok stream => do
      checkOkUnit failures "duplex complete: returns ok without raw complete?"
        (← stream.complete)
      checkEq failures "duplex complete: raw complete? untouched" 0
        (← completeRc.completeCalls.get)
  let completeSubTransport := makeTransport completeHooks
    (some fun _ _ => pure (.ok completeRaw))
  let completeSubSession := sessionOf completeHooks completeSubTransport
    (makeConfig completeHooks)
  match ← Http.Session.Session.openSubscription completeSubSession req
      (fun _ => pure ()) (options := {}) with
  | .error failure => fail failures s!"duplex complete control: open refused: {repr failure}"
  | .ok handle => do
      checkOkUnit failures "duplex complete control: subscription complete"
        (← handle.complete)
      checkEq failures "duplex complete control: raw complete? live" 1
        (← completeRc.completeCalls.get)

  failures.get

/-! ## Row `csp-unified-subscription-policy` -/

def subscriptionPolicyRow : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)
  let req := requestOf guardRequestUrl

  -- Ordered message callbacks and assembled response with the same ordered body.
  let orderHooks ← Hooks.new
  let orderRc ← RawCounters.new
  let orderIndex ← IO.mkRef (0 : Nat)
  let orderRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw orderRc (.ok (some 1))
        (.ok (responseOf 200 (utf8 "firstsecond")))) with
      next? := some (scriptedNext orderRc orderIndex #[
        .message (utf8 "first"),
        .message (utf8 "second")]) }
  let orderTransport := makeTransport orderHooks (some fun _ _ => pure (.ok orderRaw))
  let orderSession := sessionOf orderHooks orderTransport (makeConfig orderHooks)
  let delivered ← IO.mkRef (#[] : Array ByteArray)
  let allDelivered ← (IO.Promise.new : IO (IO.Promise Unit))
  match ← Http.Session.Session.openSubscription orderSession req (fun payload => do
      delivered.modify (·.push payload)
      if bytesEq payload (utf8 "second") then
        IO.Promise.resolve () allDelivered) (options := {}) with
  | .error failure => fail failures s!"subscription order: open refused: {repr failure}"
  | .ok handle => do
      let _ ← IO.wait allDelivered.result?
      let expectedPayloads := #[utf8 "first", utf8 "second"]
      checkPayloads failures "subscription order: callback payloads in wire order"
        expectedPayloads (← delivered.get)
      let assembled := (← delivered.get).foldl (fun acc p => acc ++ p) ByteArray.empty
      checkBytes failures "subscription order: assembled from delivered"
        (utf8 "firstsecond") assembled
      checkResponseResult failures "subscription order: await response" (← handle.await) 200
        (utf8 "firstsecond")

  -- complete delegates the raw complete? result.
  let completeHooks ← Hooks.new
  let completeRc ← RawCounters.new
  let completeError := Http.Session.StreamPolicyFailure.stream
    (.transport (.permanent "subscription complete refused"))
  let completeRaw := makeRaw completeRc (.ok (some 1)) (.ok (responseOf 200))
    none (some (.error completeError))
  let completeTransport := makeTransport completeHooks
    (some fun _ _ => pure (.ok completeRaw))
  let completeSession := sessionOf completeHooks completeTransport (makeConfig completeHooks)
  match ← Http.Session.Session.openSubscription completeSession req
      (fun _ => pure ()) (options := {}) with
  | .error failure => fail failures s!"subscription complete: open refused: {repr failure}"
  | .ok handle => do
      checkFailureResult failures "subscription complete: delegates raw result"
        (← handle.complete) completeError
      checkEq failures "subscription complete: raw complete? called once" 1
        (← completeRc.completeCalls.get)

  -- A throwing callback stops only that worker while await/cancel remain usable; a sibling
  -- subscription with the same event script proves the fixture would deliver the second message.
  let throwHooks ← Hooks.new
  let throwRc ← RawCounters.new
  let throwIndex ← IO.mkRef (0 : Nat)
  let throwRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw throwRc (.ok (some 1))
        (.ok (responseOf 200 (utf8 "boom")))) with
      next? := some (scriptedNext throwRc throwIndex #[
        .message (utf8 "boom"),
        .message (utf8 "after")]) }
  let throwTransport := makeTransport throwHooks (some fun _ _ => pure (.ok throwRaw))
  let throwSession := sessionOf throwHooks throwTransport (makeConfig throwHooks)
  let throwDelivered ← IO.mkRef (#[] : Array ByteArray)
  let threw ← (IO.Promise.new : IO (IO.Promise Unit))
  match ← Http.Session.Session.openSubscription throwSession req (fun payload => do
      throwDelivered.modify (·.push payload)
      if bytesEq payload (utf8 "boom") then do
        IO.Promise.resolve () threw
        throw (IO.userError "subscription callback failed")
      pure ()) (options := {}) with
  | .error failure => fail failures s!"subscription throw: open refused: {repr failure}"
  | .ok handle => do
      let _ ← IO.wait threw.result?
      checkResponseResult failures "subscription throw: await remains usable"
        (← handle.await) 200 (utf8 "boom")
      checkOkUnit failures "subscription throw: cancel remains usable" (← handle.cancel)
      checkEq failures "subscription throw: raw cancel forwarded" 1
        (← throwRc.cancelCalls.get)
      checkPayloads failures "subscription throw: worker stops after throwing callback"
        #[utf8 "boom"] (← throwDelivered.get)

  let liveRc ← RawCounters.new
  let liveIndex ← IO.mkRef (0 : Nat)
  let liveRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw liveRc (.ok (some 1))
        (.ok (responseOf 200 (utf8 "boom-after")))) with
      next? := some (scriptedNext liveRc liveIndex #[
        .message (utf8 "boom"),
        .message (utf8 "after")]) }
  let liveTransport := makeTransport throwHooks (some fun _ _ => pure (.ok liveRaw))
  let liveSession := sessionOf throwHooks liveTransport (makeConfig throwHooks)
  let liveDelivered ← IO.mkRef (#[] : Array ByteArray)
  let liveDone ← (IO.Promise.new : IO (IO.Promise Unit))
  match ← Http.Session.Session.openSubscription liveSession req (fun payload => do
      liveDelivered.modify (·.push payload)
      if bytesEq payload (utf8 "after") then
        IO.Promise.resolve () liveDone) (options := {}) with
  | .error failure => fail failures s!"subscription throw control: open refused: {repr failure}"
  | .ok _ => do
      let _ ← IO.wait liveDone.result?
      checkPayloads failures "subscription throw control: both messages delivered on live path"
        #[utf8 "boom", utf8 "after"] (← liveDelivered.get)

  -- Message body bound counts delivered payload octets, refuses before delivery, and cancels
  -- best-effort; a live control with no bound delivers both payloads.
  let boundHooks ← Hooks.new
  let boundRc ← RawCounters.new
  let boundIndex ← IO.mkRef (0 : Nat)
  let cancelAfterRefusal ← (IO.Promise.new : IO (IO.Promise Unit))
  let boundRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw boundRc (.ok (some 1)) (.ok (responseOf 200 (utf8 "z")))
        none none) with
      next? := some (scriptedNext boundRc boundIndex #[
        .message (utf8 "abc"),
        .message (utf8 "def")])
      cancel := do
        boundRc.cancelCalls.modify (· + 1)
        IO.Promise.resolve () cancelAfterRefusal
        pure (.ok ()) }
  let boundTransport := makeTransport boundHooks (some fun _ _ => pure (.ok boundRaw))
  let boundSession := sessionOf boundHooks boundTransport (makeConfig boundHooks)
  let boundDelivered ← IO.mkRef (#[] : Array ByteArray)
  match ← Http.Session.Session.openSubscription boundSession req (fun payload =>
      boundDelivered.modify (·.push payload)) (options := { maxBodyBytes := some 4 }) with
  | .error failure => fail failures s!"subscription bound: open refused: {repr failure}"
  | .ok handle => do
      let _ ← IO.wait cancelAfterRefusal.result?
      checkPayloads failures "subscription bound: over-limit message not delivered"
        #[utf8 "abc"] (← boundDelivered.get)
      checkFailureResult failures "subscription bound: await reports message body refusal"
        (← handle.await) (.refusal (.bodyTooLarge 4))
      checkEq failures "subscription bound: refusal before raw await" 0
        (← boundRc.awaitCalls.get)
      checkEq failures "subscription bound: one best-effort cancel" 1
        (← boundRc.cancelCalls.get)
  let liveBoundHooks ← Hooks.new
  let liveBoundRc ← RawCounters.new
  let liveBoundIndex ← IO.mkRef (0 : Nat)
  let liveBoundRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw liveBoundRc (.ok (some 1)) (.ok (responseOf 200 (utf8 "abcdef")))) with
      next? := some (scriptedNext liveBoundRc liveBoundIndex #[
        .message (utf8 "abc"),
        .message (utf8 "def")]) }
  let liveBoundTransport := makeTransport liveBoundHooks
    (some fun _ _ => pure (.ok liveBoundRaw))
  let liveBoundSession := sessionOf liveBoundHooks liveBoundTransport
    (makeConfig liveBoundHooks)
  let liveBoundDelivered ← IO.mkRef (#[] : Array ByteArray)
  let liveBoundDone ← (IO.Promise.new : IO (IO.Promise Unit))
  match ← Http.Session.Session.openSubscription liveBoundSession req (fun payload => do
      liveBoundDelivered.modify (·.push payload)
      if bytesEq payload (utf8 "def") then
        IO.Promise.resolve () liveBoundDone) (options := {}) with
  | .error failure => fail failures s!"subscription bound control: open refused: {repr failure}"
  | .ok handle => do
      let _ ← IO.wait liveBoundDone.result?
      checkPayloads failures "subscription bound control: both messages delivered without bound"
        #[utf8 "abc", utf8 "def"] (← liveBoundDelivered.get)
      checkResponseResult failures "subscription bound control: await response"
        (← handle.await) 200 (utf8 "abcdef")
      checkEq failures "subscription bound control: raw await called" 1
        (← liveBoundRc.awaitCalls.get)
      checkEq failures "subscription bound control: no cancel" 0
        (← liveBoundRc.cancelCalls.get)

  -- Owner guard is checked before touching the harness/worker, and after open before handle ops.
  let token := Http.Session.OwnerToken.ofWorker 7 2
  let wrongToken := Http.Session.OwnerToken.ofWorker 7 3
  let guardHooks ← Hooks.new
  let guardRc ← RawCounters.new
  let guardOpens ← IO.mkRef (0 : Nat)
  let guardCallbackCalls ← IO.mkRef (0 : Nat)
  let guardRaw := makeRaw guardRc (.ok (some 1)) (.ok (responseOf 200 (utf8 "sub")))
    (some (.ok none)) (some (.ok ()))
  let guardTransport := makeTransport guardHooks (some fun _ _ => do
    guardOpens.modify (· + 1)
    pure (.ok guardRaw))
  let guardOptions : Http.Session.StreamOptions := { ownerGuard := .bound token }
  let absentLaneSession := sessionOf guardHooks guardTransport
    (makeConfig guardHooks (lane? := none))
  match ← Http.Session.Session.openSubscription absentLaneSession req
      (fun _ => guardCallbackCalls.modify (· + 1)) (options := guardOptions) with
  | .ok _ => fail failures "subscription guard absent: open unexpectedly succeeded"
  | .error failure =>
      checkEq failures "subscription guard absent: refusal"
        (policyRefusal .unboundContext) failure
  checkEq failures "subscription guard absent: no open" 0 (← guardOpens.get)
  checkEq failures "subscription guard absent: no worker callback" 0
    (← guardCallbackCalls.get)
  let laneRef ← IO.mkRef (none : Option Http.Session.OwnerToken)
  let lane : Http.Session.OwnerLane := { current? := laneRef.get }
  let laneSession := sessionOf guardHooks guardTransport
    (makeConfig guardHooks (lane? := some lane))
  match ← Http.Session.Session.openSubscription laneSession req
      (fun _ => guardCallbackCalls.modify (· + 1)) (options := guardOptions) with
  | .ok _ => fail failures "subscription guard none: open unexpectedly succeeded"
  | .error failure =>
      checkEq failures "subscription guard none: refusal"
        (policyRefusal .unboundContext) failure
  checkEq failures "subscription guard none: no open" 0 (← guardOpens.get)
  laneRef.set (some wrongToken)
  match ← Http.Session.Session.openSubscription laneSession req
      (fun _ => guardCallbackCalls.modify (· + 1)) (options := guardOptions) with
  | .ok _ => fail failures "subscription guard wrong: open unexpectedly succeeded"
  | .error failure =>
      checkEq failures "subscription guard wrong: refusal"
        (policyRefusal .wrongWorker) failure
  checkEq failures "subscription guard wrong: no open" 0 (← guardOpens.get)
  checkEq failures "subscription guard wrong: no worker callback" 0
    (← guardCallbackCalls.get)
  laneRef.set (some token)
  match ← Http.Session.Session.openSubscription laneSession req
      (fun _ => guardCallbackCalls.modify (· + 1)) (options := guardOptions) with
  | .error failure => fail failures s!"subscription guard matching: open refused: {repr failure}"
  | .ok handle => do
      checkEq failures "subscription guard matching: one open" 1 (← guardOpens.get)
      laneRef.set (some wrongToken)
      checkFailureResult failures "subscription guard post-open await refuses"
        (← handle.await) (.refusal .wrongWorker)
      checkFailureResult failures "subscription guard post-open complete refuses"
        (← handle.complete) (.refusal .wrongWorker)
      checkFailureResult failures "subscription guard post-open cancel refuses"
        (← handle.cancel) (.refusal .wrongWorker)
      checkFailureResult failures "subscription guard post-open deadline refuses"
        (← handle.deadline) (.refusal .wrongWorker)
      checkEq failures "subscription guard refusal before raw await" 0
        (← guardRc.awaitCalls.get)
      checkEq failures "subscription guard refusal before raw complete" 0
        (← guardRc.completeCalls.get)
      checkEq failures "subscription guard refusal before raw cancel" 0
        (← guardRc.cancelCalls.get)
      checkEq failures "subscription guard refusal before raw deadline" 0
        (← guardRc.deadlineCalls.get)
      laneRef.set (some token)
      checkResponseResult failures "subscription guard matching await succeeds"
        (← handle.await) 200 (utf8 "sub")
      checkOkUnit failures "subscription guard matching complete succeeds"
        (← handle.complete)
      checkOkUnit failures "subscription guard matching cancel succeeds" (← handle.cancel)
      checkOkUnit failures "subscription guard matching deadline succeeds" (← handle.deadline)
      checkEq failures "subscription guard matching: raw await called" 1
        (← guardRc.awaitCalls.get)
      checkEq failures "subscription guard matching: raw complete called" 1
        (← guardRc.completeCalls.get)
      checkEq failures "subscription guard matching: raw cancel called" 1
        (← guardRc.cancelCalls.get)
      checkEq failures "subscription guard matching: raw deadline called" 1
        (← guardRc.deadlineCalls.get)

  -- Affirmative control for the callback counter that guard refusals left at zero: a matching
  -- subscription delivers its message to the callback.
  laneRef.set (some token)
  let guardLiveRc ← RawCounters.new
  let guardLiveIndex ← IO.mkRef (0 : Nat)
  let guardLiveRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw guardLiveRc (.ok (some 2)) (.ok (responseOf 200 (utf8 "m")))) with
      next? := some (scriptedNext guardLiveRc guardLiveIndex #[
        .message (utf8 "m")]) }
  let guardLiveTransport := makeTransport guardHooks
    (some fun _ _ => pure (.ok guardLiveRaw))
  let guardLiveSession := sessionOf guardHooks guardLiveTransport
    (makeConfig guardHooks (lane? := some lane))
  let guardLiveDelivered ← (IO.Promise.new : IO (IO.Promise Unit))
  match ← Http.Session.Session.openSubscription guardLiveSession req (fun _ => do
      guardCallbackCalls.modify (· + 1)
      IO.Promise.resolve () guardLiveDelivered) (options := guardOptions) with
  | .error failure =>
      fail failures s!"subscription guard live control: open refused: {repr failure}"
  | .ok _ => do
      let _ ← IO.wait guardLiveDelivered.result?
      checkEq failures "subscription guard live control: callback counter live" 1
        (← guardCallbackCalls.get)

  failures.get

/-! ## Row `csp-owner-guard-refusals` -/

def ownerGuardRow : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)
  let tokenA := Http.Session.OwnerToken.ofWorker 1 2
  let tokenASame := Http.Session.OwnerToken.ofWorker 1 2
  let tokenB := Http.Session.OwnerToken.ofWorker 1 3
  let tokenC := Http.Session.OwnerToken.ofWorker 2 2
  let sharedGuard : Http.Session.OwnerGuard := .shared
  let bound : Http.Session.OwnerGuard := .bound tokenA

  checkOwnerResult failures "owner guard shared none"
    (.ok ()) (Http.Session.OwnerGuard.check sharedGuard none)
  checkOwnerResult failures "owner guard shared some"
    (.ok ()) (Http.Session.OwnerGuard.check sharedGuard (some tokenA))
  checkOwnerResult failures "owner guard bound same token"
    (.ok ()) (Http.Session.OwnerGuard.check bound (some tokenASame))
  checkOwnerResult failures "owner guard bound different index"
    (.error .wrongWorker) (Http.Session.OwnerGuard.check bound (some tokenB))
  checkOwnerResult failures "owner guard bound different instance"
    (.error .wrongWorker) (Http.Session.OwnerGuard.check bound (some tokenC))
  checkOwnerResult failures "owner guard bound none"
    (.error .unboundContext) (Http.Session.OwnerGuard.check bound none)

  let laneSome : Http.Session.OwnerLane := { current? := pure (some tokenA) }
  let laneNone : Http.Session.OwnerLane := { current? := pure (none : Option Http.Session.OwnerToken) }
  match ← Http.Session.OwnerLane.require laneSome with
  | .ok observed => checkEq failures "owner lane require some" tokenA observed
  | .error refusal => fail failures s!"owner lane require some refused: {repr refusal}"
  match ← Http.Session.OwnerLane.require laneNone with
  | .ok _ => fail failures "owner lane require none unexpectedly succeeded"
  | .error refusal => checkEq failures "owner lane require none" .unboundContext refusal

  let req := requestOf guardRequestUrl
  let openCount ← IO.mkRef (0 : Nat)
  let hooks ← Hooks.new
  let rc ← RawCounters.new
  let raw := makeRaw rc (.ok (some 11)) (.ok (responseOf 200 (utf8 "guarded")))
    (some (.ok (some (.piece (.data (utf8 "d"))))))
    (some (.ok ()))
  let transport := makeTransport hooks (some fun _ _ => do
    openCount.modify (· + 1)
    pure (.ok raw))
  let options : Http.Session.StreamOptions := { ownerGuard := .bound tokenA }

  -- Absent Config.ownerLane? refuses before submit.
  let absentSession := sessionOf hooks transport (makeConfig hooks (lane? := none))
  match ← Http.Session.Session.openStreamWith absentSession req
      (kind := .awaitOnly) (options := options) with
  | .ok _ => fail failures "owner open absent: unexpectedly succeeded"
  | .error failure =>
      checkEq failures "owner open absent: refusal"
        (policyRefusal .unboundContext) failure
  checkEq failures "owner open absent: no submit" 0 (← openCount.get)

  let laneRef ← IO.mkRef (none : Option Http.Session.OwnerToken)
  let lane : Http.Session.OwnerLane := { current? := laneRef.get }
  let laneSession := sessionOf hooks transport (makeConfig hooks (lane? := some lane))
  match ← Http.Session.Session.openStreamWith laneSession req
      (kind := .awaitOnly) (options := options) with
  | .ok _ => fail failures "owner open none: unexpectedly succeeded"
  | .error failure =>
      checkEq failures "owner open none: refusal"
        (policyRefusal .unboundContext) failure
  checkEq failures "owner open none: no submit" 0 (← openCount.get)
  laneRef.set (some tokenB)
  match ← Http.Session.Session.openStreamWith laneSession req
      (kind := .awaitOnly) (options := options) with
  | .ok _ => fail failures "owner open wrong: unexpectedly succeeded"
  | .error failure =>
      checkEq failures "owner open wrong: refusal"
        (policyRefusal .wrongWorker) failure
  checkEq failures "owner open wrong: no submit" 0 (← openCount.get)

  laneRef.set (some tokenA)
  match ← Http.Session.Session.openStreamWith laneSession req
      (kind := .awaitOnly) (options := options) with
  | .error failure => fail failures s!"owner open matching: refused: {repr failure}"
  | .ok stream => do
      checkEq failures "owner open matching: one submit" 1 (← openCount.get)
      -- Matching observations succeed and exercise each raw operation that is consulted.
      checkOkStreamId failures "owner matching streamId?" (some 11) (← stream.streamId?)
      checkNextOkNone failures "owner matching awaitOnly next?" (← stream.next?)
      checkResponseResult failures "owner matching await" (← stream.await) 200 (utf8 "guarded")
      checkOkUnit failures "owner matching complete" (← stream.complete)
      checkOkUnit failures "owner matching cancel" (← stream.cancel)
      checkOkUnit failures "owner matching deadline" (← stream.deadline)
      let baselineStreamIds ← rc.streamIdCalls.get
      let baselineAwaits ← rc.awaitCalls.get
      let baselineNexts ← rc.nextCalls.get
      let baselineCompletes ← rc.completeCalls.get
      let baselineCancels ← rc.cancelCalls.get
      let baselineDeadlines ← rc.deadlineCalls.get
      checkTrue failures "owner matching: raw streamId? called"
        s!"raw streamId? count was {baselineStreamIds}" (baselineStreamIds > 0)
      checkEq failures "owner matching: raw await called" 1 baselineAwaits
      checkEq failures "owner matching: await-only next? raw untouched" 0 baselineNexts
      checkEq failures "owner matching: await-only complete raw untouched" 0 baselineCompletes
      checkEq failures "owner matching: raw cancel called" 1 baselineCancels
      checkEq failures "owner matching: raw deadline called" 1 baselineDeadlines

      laneRef.set (some tokenB)
      checkFailureResult failures "owner wrong streamId? refuses"
        (← stream.streamId?) (.refusal .wrongWorker)
      checkFailureResult failures "owner wrong next? refuses"
        (← stream.next?) (.refusal .wrongWorker)
      checkFailureResult failures "owner wrong await refuses"
        (← stream.await) (.refusal .wrongWorker)
      checkFailureResult failures "owner wrong complete refuses"
        (← stream.complete) (.refusal .wrongWorker)
      checkFailureResult failures "owner wrong cancel refuses"
        (← stream.cancel) (.refusal .wrongWorker)
      checkFailureResult failures "owner wrong deadline refuses"
        (← stream.deadline) (.refusal .wrongWorker)
      checkEq failures "owner wrong: raw streamId? unchanged"
        baselineStreamIds (← rc.streamIdCalls.get)
      checkEq failures "owner wrong: raw await unchanged"
        baselineAwaits (← rc.awaitCalls.get)
      checkEq failures "owner wrong: raw next? unchanged"
        baselineNexts (← rc.nextCalls.get)
      checkEq failures "owner wrong: raw complete? unchanged"
        baselineCompletes (← rc.completeCalls.get)
      checkEq failures "owner wrong: raw cancel unchanged"
        baselineCancels (← rc.cancelCalls.get)
      checkEq failures "owner wrong: raw deadline unchanged"
        baselineDeadlines (← rc.deadlineCalls.get)

      -- Live controls for the two raw counters the await-only stream must not consult.
      laneRef.set (some tokenA)
      let duplexRc ← RawCounters.new
      let duplexRaw := makeRaw duplexRc (.ok (some 12)) (.ok (responseOf 200))
        (some (.ok (some (.piece (.data (utf8 "x")))))) none
      let duplexTransport := makeTransport hooks (some fun _ _ => pure (.ok duplexRaw))
      let duplexSession := sessionOf hooks duplexTransport (makeConfig hooks (lane? := some lane))
      match ← Http.Session.Session.openStreamWith duplexSession req
          (kind := .duplex) (options := options) with
      | .error failure => fail failures s!"owner duplex control: open refused: {repr failure}"
      | .ok duplex => do
          checkNextOkEvent failures "owner duplex control: raw next? live"
            (.piece (.data (utf8 "x"))) (← duplex.next?)
          let duplexBaseline ← duplexRc.nextCalls.get
          checkEq failures "owner duplex control: next? counter live" 1 duplexBaseline
          laneRef.set (some tokenB)
          checkFailureResult failures "owner duplex control: wrong next? refuses"
            (← duplex.next?) (.refusal .wrongWorker)
          checkEq failures "owner duplex control: raw next? unchanged"
            duplexBaseline (← duplexRc.nextCalls.get)
      laneRef.set (some tokenA)
      let subRc ← RawCounters.new
      let subRaw := makeRaw subRc (.ok (some 13)) (.ok (responseOf 200)) none (some (.ok ()))
      let subTransport := makeTransport hooks (some fun _ _ => pure (.ok subRaw))
      let subSession := sessionOf hooks subTransport (makeConfig hooks (lane? := some lane))
      match ← Http.Session.Session.openSubscription subSession req
          (fun _ => pure ()) (options := options) with
      | .error failure => fail failures s!"owner subscription control: open refused: {repr failure}"
      | .ok handle => do
          checkOkUnit failures "owner subscription control: raw complete? live"
            (← handle.complete)
          let subBaseline ← subRc.completeCalls.get
          checkEq failures "owner subscription control: complete? counter live" 1 subBaseline
          laneRef.set (some tokenB)
          checkFailureResult failures "owner subscription control: wrong complete refuses"
            (← handle.complete) (.refusal .wrongWorker)
          checkEq failures "owner subscription control: raw complete? unchanged"
            subBaseline (← subRc.completeCalls.get)

  failures.get

/-! ## Row `csp-unsupported-kind-and-raw-errors` -/

def unsupportedKindAndRawErrorsRow : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)
  let req := requestOf fallbackRequestUrl

  -- Capability fallback: only openStream? serves await-only; duplex and subscription refuse
  -- unsupportedKind before submit.
  let fallbackHooks ← Hooks.new
  let submitCount ← IO.mkRef (0 : Nat)
  let fallbackHandle : Http.Session.StreamHandle FixtureError :=
    { streamId? := pure (some 42)
      await := pure (.ok (responseOf 200 (utf8 "fallback-ok")))
      cancel := pure ()
      deadline := pure () }
  let fallbackTransport := makeTransport fallbackHooks none (some fun _ => do
    submitCount.modify (· + 1)
    pure (.ok fallbackHandle))
  let fallbackSession := sessionOf fallbackHooks fallbackTransport (makeConfig fallbackHooks)
  match ← Http.Session.Session.openStreamWith fallbackSession req
      (kind := .awaitOnly) (options := {}) with
  | .error failure => fail failures s!"fallback awaitOnly: open refused: {repr failure}"
  | .ok stream => do
      checkOkStreamId failures "fallback awaitOnly: stream id" (some 42) (← stream.streamId?)
      checkResponseResult failures "fallback awaitOnly: response" (← stream.await) 200
        (utf8 "fallback-ok")
  checkEq failures "fallback awaitOnly: submit called once" 1 (← submitCount.get)
  match ← Http.Session.Session.openStreamWith fallbackSession req
      (kind := .duplex) (options := {}) with
  | .ok _ => fail failures "fallback duplex: unexpectedly succeeded"
  | .error failure =>
      checkEq failures "fallback duplex: refusal"
        (policyRefusal (.unsupportedKind .duplex)) failure
  match ← Http.Session.Session.openStreamWith fallbackSession req
      (kind := .subscription) (options := {}) with
  | .ok _ => fail failures "fallback subscription: unexpectedly succeeded"
  | .error failure =>
      checkEq failures "fallback subscription: refusal"
        (policyRefusal (.unsupportedKind .subscription)) failure
  checkEq failures "fallback unsupported kinds: submit unchanged" 1 (← submitCount.get)

  -- Raw adapter typed refusals pass through unchanged on every operation.
  let passHooks ← Hooks.new
  let refusalId : Http.Session.StreamRefusal := .unsupportedLocation "raw-id"
  let refusalNext : Http.Session.StreamRefusal := .bodyTooLarge 9
  let refusalAwait : Http.Session.StreamRefusal := .unsupportedKind .subscription
  let refusalCancel : Http.Session.StreamRefusal := .unboundContext
  let refusalDeadline : Http.Session.StreamRefusal := .wrongWorker
  let refusalIdRc ← RawCounters.new
  let refusalIdRaw := makeRaw refusalIdRc (.error (.refusal refusalId)) (.ok (responseOf 200))
  let refusalIdTransport := makeTransport passHooks
    (some fun _ _ => pure (.ok refusalIdRaw))
  let refusalIdSession := sessionOf passHooks refusalIdTransport (makeConfig passHooks)
  match ← Http.Session.Session.openDuplex refusalIdSession req (options := {}) with
  | .error failure => fail failures s!"raw refusal streamId?: open refused: {repr failure}"
  | .ok stream =>
      checkFailureResult failures "raw refusal streamId? unchanged"
        (← stream.streamId?) (.refusal refusalId)
  let refusalRc ← RawCounters.new
  let refusalRaw := makeRaw refusalRc (.ok none) (.error (.refusal refusalAwait))
    (some (.error (.refusal refusalNext))) none
    (.error (.refusal refusalCancel)) (.error (.refusal refusalDeadline))
  let refusalTransport := makeTransport passHooks
    (some fun _ _ => pure (.ok refusalRaw))
  let refusalSession := sessionOf passHooks refusalTransport (makeConfig passHooks)
  match ← Http.Session.Session.openDuplex refusalSession req (options := {}) with
  | .error failure => fail failures s!"raw refusals: open refused: {repr failure}"
  | .ok stream => do
      checkFailureResult failures "raw refusal next? unchanged"
        (← stream.next?) (.refusal refusalNext)
      checkFailureResult failures "raw refusal await unchanged"
        (← stream.await) (.refusal refusalAwait)
      checkFailureResult failures "raw refusal cancel unchanged"
        (← stream.cancel) (.refusal refusalCancel)
      checkFailureResult failures "raw refusal deadline unchanged"
        (← stream.deadline) (.refusal refusalDeadline)
  let refusalComplete : Http.Session.StreamRefusal := .bodyTooLarge 7
  let refusalCompleteRc ← RawCounters.new
  let refusalCompleteRaw := makeRaw refusalCompleteRc (.ok none) (.ok (responseOf 200))
    none (some (.error (.refusal refusalComplete)))
  let refusalCompleteTransport := makeTransport passHooks
    (some fun _ _ => pure (.ok refusalCompleteRaw))
  let refusalCompleteSession := sessionOf passHooks refusalCompleteTransport
    (makeConfig passHooks)
  match ← Http.Session.Session.openSubscription refusalCompleteSession req
      (fun _ => pure ()) (options := {}) with
  | .error failure => fail failures s!"raw refusal complete?: open refused: {repr failure}"
  | .ok handle =>
      checkFailureResult failures "raw refusal complete? unchanged"
        (← handle.complete) (.refusal refusalComplete)

  -- Thrown raw operations map to `.stream (.adapterFailure detail)` on the unified route and stay
  -- never-refusal; the legacy openStream route keeps throwing the same IO.Error.
  let thrown : IO.Error := IO.userError "injected raw adapter failure"
  let detail := toString thrown
  let throwingRaw : Http.Session.RawStream FixtureError :=
    { streamId? := throw thrown
      await := throw thrown
      next? := some (throw thrown)
      complete? := some (throw thrown)
      cancel := throw thrown
      deadline := throw thrown }
  let throwingHooks ← Hooks.new
  let throwingTransport := makeTransport throwingHooks
    (some fun _ _ => pure (.ok throwingRaw))
  let throwingSession := sessionOf throwingHooks throwingTransport (makeConfig throwingHooks)
  match ← Http.Session.Session.openDuplex throwingSession req (options := {}) with
  | .error failure => fail failures s!"throwing duplex: open refused: {repr failure}"
  | .ok stream => do
      checkFailureResult failures "throwing streamId? adapterFailure"
        (← stream.streamId?) (.stream (.adapterFailure detail))
      checkFailureResult failures "throwing next? adapterFailure"
        (← stream.next?) (.stream (.adapterFailure detail))
      checkFailureResult failures "throwing await adapterFailure"
        (← stream.await) (.stream (.adapterFailure detail))
      checkFailureResult failures "throwing cancel adapterFailure"
        (← stream.cancel) (.stream (.adapterFailure detail))
      checkFailureResult failures "throwing deadline adapterFailure"
        (← stream.deadline) (.stream (.adapterFailure detail))
  match ← Http.Session.Session.openSubscription throwingSession req
      (fun _ => pure ()) (options := {}) with
  | .error failure => fail failures s!"throwing subscription: open refused: {repr failure}"
  | .ok handle =>
      checkFailureResult failures "throwing complete? adapterFailure"
        (← handle.complete) (.stream (.adapterFailure detail))
  match ← Http.Session.Session.openStream throwingSession req with
  | .error failure => fail failures s!"throwing legacy openStream refused: {repr failure}"
  | .ok legacy => do
      let checkThrown {α : Type} (label : String) (action : IO α) : IO Unit := do
        let outcome ← try
            let _ ← action
            pure "no exception was thrown"
          catch error =>
            pure (match error with
              | .userError message => message
              | _ => toString error)
        checkEq failures label "injected raw adapter failure" outcome
      checkThrown "legacy streamId? keeps throwing" legacy.streamId?
      checkThrown "legacy await keeps throwing" legacy.await
      checkThrown "legacy cancel keeps throwing" legacy.cancel
      checkThrown "legacy deadline keeps throwing" legacy.deadline

  -- `.awaitOnly` next?/complete never consult raw handlers, with live controls.
  let quietHooks ← Hooks.new
  let quietRc ← RawCounters.new
  let quietRaw := makeRaw quietRc (.ok (some 1)) (.ok (responseOf 200))
    (some (.ok (some (.message (utf8 "never")))))
    (some (.ok ()))
  let quietTransport := makeTransport quietHooks
    (some fun _ _ => pure (.ok quietRaw))
  let quietSession := sessionOf quietHooks quietTransport (makeConfig quietHooks)
  match ← Http.Session.Session.openStreamWith quietSession req
      (kind := .awaitOnly) (options := {}) with
  | .error failure => fail failures s!"quiet awaitOnly: open refused: {repr failure}"
  | .ok stream => do
      checkNextOkNone failures "quiet awaitOnly: next? returns none" (← stream.next?)
      checkOkUnit failures "quiet awaitOnly: complete returns ok" (← stream.complete)
      checkEq failures "quiet awaitOnly: raw next? untouched" 0 (← quietRc.nextCalls.get)
      checkEq failures "quiet awaitOnly: raw complete? untouched" 0
        (← quietRc.completeCalls.get)
  let quietDuplexRaw := makeRaw quietRc (.ok (some 2)) (.ok (responseOf 200))
    (some (.ok (some (.piece (.data (utf8 "q")))))) none
  let quietDuplexTransport := makeTransport quietHooks
    (some fun _ _ => pure (.ok quietDuplexRaw))
  let quietDuplexSession := sessionOf quietHooks quietDuplexTransport
    (makeConfig quietHooks)
  match ← Http.Session.Session.openStreamWith quietDuplexSession req
      (kind := .duplex) (options := {}) with
  | .error failure => fail failures s!"quiet duplex control: open refused: {repr failure}"
  | .ok stream =>
      checkNextOkEvent failures "quiet duplex control: raw next? live"
        (.piece (.data (utf8 "q"))) (← stream.next?)
  checkEq failures "quiet raw next? live control" 1 (← quietRc.nextCalls.get)
  let quietSubRaw := makeRaw quietRc (.ok (some 3)) (.ok (responseOf 200)) none (some (.ok ()))
  let quietSubTransport := makeTransport quietHooks
    (some fun _ _ => pure (.ok quietSubRaw))
  let quietSubSession := sessionOf quietHooks quietSubTransport (makeConfig quietHooks)
  match ← Http.Session.Session.openSubscription quietSubSession req
      (fun _ => pure ()) (options := {}) with
  | .error failure => fail failures s!"quiet subscription control: open refused: {repr failure}"
  | .ok handle =>
      checkOkUnit failures "quiet subscription control: raw complete? live"
        (← handle.complete)
  checkEq failures "quiet raw complete? live control" 1 (← quietRc.completeCalls.get)

  -- Raw duplex handle with next? := none refuses unsupportedKind after one best-effort cancel.
  let noNextHooks ← Hooks.new
  let noNextRc ← RawCounters.new
  let noNextRaw := makeRaw noNextRc (.ok (some 1)) (.ok (responseOf 200))
  let noNextTransport := makeTransport noNextHooks
    (some fun _ _ => pure (.ok noNextRaw))
  let noNextSession := sessionOf noNextHooks noNextTransport (makeConfig noNextHooks)
  match ← Http.Session.Session.openDuplex noNextSession req (options := {}) with
  | .error failure => fail failures s!"raw duplex missing next?: open refused: {repr failure}"
  | .ok stream => do
      checkFailureResult failures "raw duplex missing next?: refusal"
        (← stream.next?) (.refusal (.unsupportedKind .duplex))
      checkEq failures "raw duplex missing next?: one cancel" 1
        (← noNextRc.cancelCalls.get)

  failures.get

/-! ## Report and entry point -/

def run : IO UInt32 := do
  let rows : Array (String × IO (Array String)) := #[
    ("csp-unified-await-policy", awaitPolicyRow),
    ("csp-unified-duplex-policy", duplexPolicyRow),
    ("csp-unified-subscription-policy", subscriptionPolicyRow),
    ("csp-owner-guard-refusals", ownerGuardRow),
    ("csp-unsupported-kind-and-raw-errors", unsupportedKindAndRawErrorsRow)]
  let mut ok := true
  for (id, row) in rows do
    let failures ← row
    if failures.isEmpty then
      IO.println s!"PASS {id}"
    else
      IO.println s!"FAIL {id}: {String.intercalate "; " failures.toList}"
      ok := false
  pure (if ok then (0 : UInt32) else 1)

end ClientStreamPolicyContract

def main : IO UInt32 := ClientStreamPolicyContract.run
