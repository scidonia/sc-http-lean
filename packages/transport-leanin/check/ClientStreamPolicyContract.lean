/-
  Behavior contract for the unified session stream policy: await-only, duplex, and subscription
  streams through the public `Http.Session.Session` stream entry points, and for the pinned HTTP/2
  outbound and pool adapters that carry them.

  Actor: an in-process Lean caller and carrier-loop owner thread. The session, pool, and owner-lane
  rows run in process: a caller of `Http.Session.Session.openStreamWith`,
  `Http.Session.Session.openDuplex`, and `Http.Session.Session.openSubscription` over in-memory
  `Transport`/`RawStream` fixtures, a caller of `Http.Session.Pool.openStreamRaw`,
  `Http.Session.Pool.openStream`, `Http.Session.Pool.sweep`, and
  `Http.Session.Pool.connectionState?` over in-memory `Pool.Carrier`/`Pool.Multiplex` fixtures with
  `Config` hooks and an injected deterministic `Config.now` clock, and the carrier-loop owner
  thread calling `TransportLeanin.H2.currentOwnerLane?`, `TransportLeanin.H2.ownerLane`, and
  `TransportLeanin.H2.h2Pool` with a live LeanIn executor and carrier loop. The loopback rows run
  the carrier-loop owner thread inside `Runtime.withCarrierLoop`, calling
  `TransportLeanin.H2.Outbound.connect`, `Outbound.sessionTransport`, the pure
  `Http.Session.Session` stream entry points over that transport, and `Outbound.Session.close`
  against compiled loopback peer executables bound to `127.0.0.1`.

  Boundary: the public session stream entry points and the returned `PolicyStream` and
  `SubscriptionHandle` operations (`streamId?`, `next?`, `await`, `complete`, `cancel`, `deadline`),
  the pure owner-lane values (`OwnerToken.ofWorker`, `OwnerGuard.check`, `OwnerLane.require`), the
  session's observable seams (`Config.sleep`, `Config.trace`, `Config.streamTrace`,
  `Config.ownerLane?`, `StreamOptions`), the public pool entry points and seams
  (`Pool.openStream`, `Pool.openStreamRaw`, `Pool.sweep`, `Pool.connectionState?`,
  `Pool.toTransport`, an in-memory `Pool.Carrier`/`Pool.Multiplex`, and the injected deterministic
  `Config.now` clock), the loopback adapter boundary (`Outbound.connect`, `Outbound.sessionTransport`,
  `Outbound.Session.close`, and the peers' wire reports over `127.0.0.1`), and the live owner-lane
  boundary (`TransportLeanin.H2.currentOwnerLane?`, `TransportLeanin.H2.ownerLane`,
  `TransportLeanin.H2.h2Pool`, and `Http.Session.Pool.Config.ownerLane?`).

  Rows:
  * `csp-unified-await-policy`: retry with per-attempt stream trace, one cross-origin redirect with
    credential stripping and rejection of credential headers, zero retry budget before submit,
    completed-response body bound, and await-only incremental operations that never consult the
    raw adapter.
  * `csp-unified-duplex-policy`: ordered piece delivery before await, terminal behaviour after a
    delivered piece, running body bound with best-effort cancel, redirect follow versus blocked
    redirect after delivery, missing raw `next?`, cancel recording `.cancelled` and preventing a
    pending replay, and duplex `complete` without the raw adapter.
  * `csp-unified-streaming-policy`: ordered head/data/trailers/end pass-through for
    `Session.openStreamWith kind := .streaming`, running body-bound refusal on data, typed
    cancel/deadline pass-through and replay prevention, missing raw `next?` refusal, and head
    delivery blocking redirect follow and replay with non-delivery controls.
  * `csp-unified-subscription-policy`: ordered message delivery and matching assembled response,
    raw `complete?` delegation, throwing callback containment reporting the typed delivery failure
    while cancel remains usable, message body bound before delivery, and owner guard before the raw
    handle or worker.
  * `csp-subscription-delivery-failure`: callback throw after a first message records one typed
    delivery failure and stops further next?/callback calls with best-effort cancel, await and
    complete report that recorded failure over a raw success response, raw next? owner-refusal and
    transport failures pass through await unchanged with no callback, a missing raw next? records
    `.refusal (.unsupportedKind .subscription)` reported by await and complete with one best-effort
    cancel and no callback, a thrown raw next? is converted into `.deliveryFailed` reported by await
    and complete with one best-effort cancel, a typed or thrown cancellation failure after a raw
    next? stream failure preserves that primary failure with one cancel, the first failure wins,
    and a normal subscription still returns its response and completes; every no-callback case is
    checked against the same shared callback log detector the live control records its ordered
    messages into.
  * `csp-owner-guard-refusals`: pure owner-guard decisions and open-time/post-open typed refusals
    before any raw call, with live-path affirmative controls.
  * `csp-unsupported-kind-and-raw-errors`: capability fallback, typed refusal pass-through, thrown
    raw operations mapped to `adapterFailure` on the unified route while the legacy route keeps
    throwing, await-only non-consultation, and missing duplex `next?`.
  * `csp-pool-owner-single-connection`: per-owner keying gives one connection per observed owner
    token per origin, with one connection total for shared mode, the implicit session owner when
    no lane is configured, coalesced concurrent opens on one gated acquire, and one lazy
    replacement after an active-zero connection closes.
  * `csp-pool-owner-handle-refusal`: owner-bound pool handles refuse a changed or unobserved lane
    at every operation before the scripted raw callback runs, including session streams over
    `Pool.toTransport`, while shared-mode handles admit a token change and `connectionState?`
    refuses an unobserved per-owner lane.
  * `csp-pool-idle-eviction-no-reconnect`: `muxIdleTtlMs` retains an active-zero connection until
    its lifetime ends, reuses it within the lifetime, closes it gracefully on `sweep` or lazy
    reuse without a background reconnect, never sweeps an active connection, falls back to plain
    `close` without a graceful operation, and keeps immediate close for `muxIdleTtlMs := 0`.
  * `csp-pool-goaway-vs-loss`: a typed GOAWAY or graceful connection end retires the connection
    gracefully and re-admits queued streams on one lazily opened replacement after the old close,
    transport loss fails queued handles with the typed error and closes plainly with no reconnect
    until a later request, and an unprocessed retry happens only when the handle's `unprocessed?`
    allows it.
  * `csp-pool-closure-drain`: a graceful connection end with an active stream marks closing
    without closing until active streams drain and queues a new request until the close completes
    and the queued request re-admits on one lazily opened replacement; a sweep racing a new request
    closes once after the gate, transfers the queued request to the replacement, and a later
    request after the closed transition lazily opens; a transport loss racing a new request retires
    it with the typed transport failure, keeps a pre-admission cancel usable without replacing
    that failure, acquires nothing during the loss close, and lets a later request lazily open
    once.
  * `csp-pool-duplex-and-unsupported-kind`: a carrier's `exchangeStream` serves ordered duplex
    pieces and an assembled response under the existing reuse/close disposition with owner-bound
    handles, unsupported kinds refuse before any acquire, and a multiplexer's `openPolicyStream?`
    serves duplex and subscription events through the pool handle.
  * `csp-loopback-duplex-unified-policy`: the outbound dispatcher's session transport serves a
    gated duplex request body and a sibling await-only stream through the pure session policy,
    releasing the source after the first response piece and delivering each stream's own response.
  * `csp-loopback-subscription-unified-policy`: the outbound dispatcher's session transport serves
    two subscriptions through the pure session policy, delivering each stream's pushed payloads to
    its own off-owner callback and returning each assembled response.
  * `csp-loopback-owner-guard`: the outbound dispatcher's session transport enforces a bound owner
    guard over a mutable owner-lane observation, refusing mismatched and unbound contexts before
    touching the peer or the handle.
  * `csp-h2pool-owner-lane`: the pinned HTTP/2 pool observes the carrier-loop owner and injects
    that observation into pools built from a configuration without an owner lane while preserving
    an explicit custom lane.
  * `csp-pool-policy-stream-limit`: a per-origin configuration limit or peer stream limit of one
    keeps a duplex policy stream pending behind an active await stream and queues an await stream
    behind it, admits the policy stream first when the await stream completes, admits the await
    stream when the policy stream terminates, retires a cancelled queued policy request typed
    cancelled without opening it, and a limit of two admits both immediately.

  Why: a unified stream policy must apply retry, redirect, trace, body bound, owner affinity, and
  typed refusals consistently at one public boundary, and must not hide adapter failures behind a
  refusal or silently touch operations an adapter does not serve.

  Each row prints `PASS <row-id>` or `FAIL <row-id>: <details>`, and the executable exits nonzero
  when any row has a failure. The pure session and pool rows use in-memory fixtures; the loopback
  rows drive the tracked peer executables over `127.0.0.1` and the pool owner-lane row uses a live
  LeanIn executor and carrier loop. No public network, wall-clock assertion, sleep, or model is used.

  Focused command from the repository root (compiles the three peers into a temporary directory
  outside the repository and passes them as positional arguments `[duplexPeer, profilePeer, h2Peer]`):

      nix develop "path:$PWD" -c bash -c '
        cd packages/transport-leanin &&
        lake build TransportLeanin &&
        artifacts=$(mktemp -d /tmp/transport-leanin-client-stream-policy.XXXXXX) &&
        trap "rm -rf \"$artifacts\"" EXIT &&
        cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/duplex-peer" check/H2OutboundDuplexPeer.c &&
        cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/profile-peer" check/H2OutboundProfilePeer.c &&
        cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto &&
        timeout --kill-after=1s 60s lake env lean \
          --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
          --run check/ClientStreamPolicyContract.lean "$artifacts/duplex-peer" "$artifacts/profile-peer" "$artifacts/h2-peer"'

  The pure rows (the thirteen in-memory session and pool rows and `csp-h2pool-owner-lane`) always
  run regardless of peer arguments. Each missing loopback peer argument fails its row with a named
  `setup:` failure and makes the executable exit nonzero.
-/
import Http.Session
import Http.Session.Pool
import Http.Value
import Http.Wire.Types
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.H2.Outbound
import TransportLeanin.H2.Pool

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
  | some (.head response) => s!"head status={response.status.code}"
  | some (.data bytes) => s!"data {repr bytes.toList}"
  | some (.trailers fields) => s!"trailers ({fields.size} fields)"
  | some .end => "end"

def streamEventEq (a b : Http.Session.StreamEvent) : Bool :=
  match a, b with
  | .piece (.data x), .piece (.data y) => bytesEq x y
  | .piece (.trailers x), .piece (.trailers y) => x.toList == y.toList
  | .message x, .message y => bytesEq x y
  | .head x, .head y => x == y
  | .data x, .data y => bytesEq x y
  | .trailers x, .trailers y => x.toList == y.toList
  | .end, .end => true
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

/-- Build a raw stream whose `next?` is a scripted IO action, counting every raw call. -/
def makeScriptedRaw (rc : RawCounters)
    (streamIdResult : Except (Http.Session.StreamPolicyFailure FixtureError) (Option UInt32))
    (awaitResult : Except (Http.Session.StreamPolicyFailure FixtureError) Response)
    (nextResult : Option (IO (Except (Http.Session.StreamPolicyFailure FixtureError)
      (Option Http.Session.StreamEvent))))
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
    next? := nextResult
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
    (some (.ok none)) (some (.ok ()))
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
    (some (.ok none)) (some (.ok ()))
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
    (some (.ok none)) (some (.error completeError))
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
  let callbackError : IO.Error := IO.userError "subscription callback failed"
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
        throw callbackError
      pure ()) (options := {}) with
  | .error failure => fail failures s!"subscription throw: open refused: {repr failure}"
  | .ok handle => do
      let _ ← IO.wait threw.result?
      checkFailureResult failures "subscription throw: await reports typed delivery failure"
        (← handle.await) (.deliveryFailed (toString callbackError))
      checkEq failures "subscription throw: best-effort raw cancel once" 1
        (← throwRc.cancelCalls.get)
      checkOkUnit failures "subscription throw: cancel remains usable" (← handle.cancel)
      checkEq failures "subscription throw: explicit cancel forwarded to raw" 2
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
  let guardWorkerNext ← (IO.Promise.new : IO (IO.Promise Unit))
  let guardRaw :=
    { (makeRaw guardRc (.ok (some 1)) (.ok (responseOf 200 (utf8 "sub")))
        none (some (.ok ()))) with
      next? := some do
        guardRc.nextCalls.modify (· + 1)
        IO.Promise.resolve () guardWorkerNext
        pure (.ok none) }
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
      let _ ← IO.wait guardWorkerNext.result?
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
      let subRaw := makeRaw subRc (.ok (some 13)) (.ok (responseOf 200))
        (some (.ok none)) (some (.ok ()))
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
    (some (.ok none)) (some (.error (.refusal refusalComplete)))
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
  let quietSubRaw := makeRaw quietRc (.ok (some 3)) (.ok (responseOf 200))
    (some (.ok none)) (some (.ok ()))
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

/-! ## Pool fixtures -/

structure PoolEvents where
  events : IO.Ref (Array String)
  acquires : IO.Ref Nat
  acquiredIds : IO.Ref (Array Nat)
  closeCalls : IO.Ref (Array Nat)
  gracefulCloseCalls : IO.Ref (Array Nat)
  live : IO.Ref (Array Nat)
  maxLive : IO.Ref Nat

def PoolEvents.new : IO PoolEvents := do
  let events ← IO.mkRef (#[] : Array String)
  let acquires ← IO.mkRef (0 : Nat)
  let acquiredIds ← IO.mkRef (#[] : Array Nat)
  let closeCalls ← IO.mkRef (#[] : Array Nat)
  let gracefulCloseCalls ← IO.mkRef (#[] : Array Nat)
  let live ← IO.mkRef (#[] : Array Nat)
  let maxLive ← IO.mkRef (0 : Nat)
  pure { events, acquires, acquiredIds, closeCalls, gracefulCloseCalls, live, maxLive }

def PoolEvents.log (poolEvents : PoolEvents) (message : String) : IO Unit :=
  poolEvents.events.modify (·.push message)

def PoolEvents.markLive (poolEvents : PoolEvents) (connection : Nat) : IO Unit := do
  poolEvents.live.modify (·.push connection)
  let current ← poolEvents.live.get
  poolEvents.maxLive.modify fun maximum => Nat.max maximum current.size

def PoolEvents.markClosed (poolEvents : PoolEvents) (connection : Nat) : IO Unit :=
  poolEvents.live.modify fun connections => connections.filter (· != connection)

/-- One in-memory pool carrier over numbered fake connections. Acquisitions, plain closes, graceful
closes, and observed connection ends are recorded in the event log, and the live-connection set
tracks the maximum number of connections open at once. -/
def makePoolCarrier
    (poolEvents : PoolEvents) (nextConnection : IO.Ref Nat)
    (multiplex? : Option (Http.Session.Pool.Multiplex Nat FixtureError) := none)
    (exchangeStream? : Option (Nat → Request → IO (Except FixtureError
      (Http.Session.Pool.CarrierStream FixtureError))) := none)
    (exchange? : Option (Nat → Request → IO (Except FixtureError Response)) := none)
    (reusable : Nat → IO (Except FixtureError Bool) := fun _ => pure (.ok true))
    (graceful? : Option (Nat → IO (Option FixtureError)) := none)
    (ending? : Option (Nat → IO (Option (Http.Session.Pool.ConnectionEnd FixtureError))) := none)
    (acquireHook? : Option (Nat → Request → IO Unit) := none)
    (closeHook? : Option (Nat → IO Unit) := none) :
    Http.Session.Pool.Carrier Nat FixtureError :=
  { acquire := fun request => do
      let connection ← nextConnection.modifyGet fun current => (current + 1, current + 1)
      poolEvents.acquires.modify (· + 1)
      poolEvents.acquiredIds.modify (·.push connection)
      poolEvents.markLive connection
      poolEvents.log s!"acquire:{connection}"
      match acquireHook? with
      | some hook => hook connection request
      | none => pure ()
      pure (.ok connection)
    exchange := fun connection request =>
      match exchange? with
      | some exchange => exchange connection request
      | none => pure (.error (.permanent "exchange route not scripted"))
    reusable? := reusable
    close := fun connection => do
      poolEvents.closeCalls.modify (·.push connection)
      poolEvents.log s!"close:{connection}"
      poolEvents.markClosed connection
      match closeHook? with
      | some hook => hook connection
      | none => pure ()
      pure none
    exchangeStream :=
      match exchangeStream? with
      | some exchangeStream => some (fun connection request => do
          poolEvents.log s!"exchangeStream:{connection}:{request.url.path}"
          exchangeStream connection request)
      | none => none
    multiplex? := multiplex?
    closeGracefully? :=
      match graceful? with
      | some closeGracefully => some (fun connection => do
          poolEvents.gracefulCloseCalls.modify (·.push connection)
          poolEvents.log s!"closeGracefully:{connection}"
          poolEvents.markClosed connection
          closeGracefully connection)
      | none => none
    connectionEnd? :=
      match ending? with
      | some connectionEnd => some (fun connection => do
          let ending ← connectionEnd connection
          let label :=
            match ending with
            | none => "none"
            | some ended =>
                match ended with
                | .graceful => "graceful"
                | .goAway lastStreamId => s!"goAway:{lastStreamId}"
                | .transportLost error => s!"transportLost:{repr error}"
          poolEvents.log s!"connectionEnd:{connection}:{label}"
          pure ending)
      | none => none }

/-- One in-memory multiplexer that records every legacy and policy stream open in the event log. -/
def makeMultiplex (poolEvents : PoolEvents)
    (peerMaxStreams? : Nat → IO (Option Nat) := fun _ => pure none)
    (openLegacy : Nat → Request → IO (Except FixtureError
      (Http.Session.StreamHandle FixtureError)))
    (openPolicy? : Option (Nat → Request → Http.Session.StreamKind →
      IO (Except (Http.Session.StreamPolicyFailure FixtureError)
        (Http.Session.RawStream FixtureError))) := none) :
    Http.Session.Pool.Multiplex Nat FixtureError :=
  { maxConcurrentStreams? := peerMaxStreams?
    openStream := fun connection request => do
      poolEvents.log s!"openStream:{connection}:{request.url.path}"
      openLegacy connection request
    openPolicyStream? :=
      match openPolicy? with
      | some openPolicy => some (fun connection request kind => do
          let kindName :=
            match kind with
            | .awaitOnly => "awaitOnly"
            | .duplex => "duplex"
            | .subscription => "subscription"
            | .streaming => "streaming"
          poolEvents.log s!"openPolicyStream:{connection}:{kindName}:{request.url.path}"
          openPolicy connection request kind)
      | none => none }

def fixedHandle (response : Response) (streamId : Option UInt32 := some 1)
    (unprocessedAnswer : FixtureError → Bool := fun _ => false) :
    Http.Session.StreamHandle FixtureError :=
  { streamId? := pure streamId
    await := pure (.ok response)
    cancel := pure ()
    deadline := pure ()
    unprocessed? := unprocessedAnswer }

def scriptedCarrierStream (head : Http.StreamResponse)
    (pieces : Array Http.StreamPiece)
    (readCount : IO.Ref Nat) (closeCount : IO.Ref Nat) :
    IO (Except FixtureError (Http.Session.Pool.CarrierStream FixtureError)) := do
  let index ← IO.mkRef (0 : Nat)
  pure (.ok
    { head := head
      read? := do
        readCount.modify (· + 1)
        let current ← index.get
        index.set (current + 1)
        match pieces[current]? with
        | some piece => pure (.ok (some piece))
        | none => pure (.ok none)
      close := do
        closeCount.modify (· + 1)
        pure () })

def makePoolConfig (clock : IO.Ref Nat) (maxIdlePerOrigin : Nat := 0)
    (ownership : Http.Session.Pool.OwnershipMode := .perOwner)
    (lane? : Option Http.Session.OwnerLane := none)
    (muxIdleTtlMs : Nat := 0)
    (maxConcurrentStreamsPerOrigin : Option Nat := none)
    (idleTtlMs : Nat := 30_000) :
    Http.Session.Pool.Config FixtureError :=
  { maxIdlePerOrigin := maxIdlePerOrigin
    idleTtlMs := idleTtlMs
    now := clock.get
    maxConcurrentStreamsPerOrigin := maxConcurrentStreamsPerOrigin
    ownership := ownership
    ownerLane? := lane?
    muxIdleTtlMs := muxIdleTtlMs }

def checkConnectionState (failures : IO.Ref (Array String)) (label : String)
    (expected : Option Http.Session.Pool.ConnectionState)
    (result : Except Http.Session.OwnerRefusal
      (Option Http.Session.Pool.ConnectionState)) : IO Unit := do
  match result with
  | .ok actual => checkEq failures label expected actual
  | .error refusal =>
      fail failures s!"{label}: expected .ok {repr expected}, got .error {repr refusal}"

def expectRawOk (failures : IO.Ref (Array String)) (label : String)
    (result : Except (Http.Session.StreamPolicyFailure FixtureError)
      (Http.Session.RawStream FixtureError)) :
    IO (Option (Http.Session.RawStream FixtureError)) := do
  match result with
  | .ok raw => pure (some raw)
  | .error failure =>
      fail failures s!"{label}: expected raw stream, got .error {repr failure}"
      pure none

def rawNextAction (failures : IO.Ref (Array String)) (label : String)
    (raw : Http.Session.RawStream FixtureError) :
    IO (Except (Http.Session.StreamPolicyFailure FixtureError)
      (Option Http.Session.StreamEvent)) := do
  match raw.next? with
  | some action => action
  | none =>
      fail failures s!"{label}: raw stream has no next? operation"
      pure (.ok none)

def rawCompleteAction (failures : IO.Ref (Array String)) (label : String)
    (raw : Http.Session.RawStream FixtureError) :
    IO (Except (Http.Session.StreamPolicyFailure FixtureError) Unit) := do
  match raw.complete? with
  | some action => action
  | none =>
      fail failures s!"{label}: raw stream has no complete? operation"
      pure (.ok ())

def openAwaitChecked (failures : IO.Ref (Array String)) (label : String)
    (pool : Http.Session.Pool Nat FixtureError) (request : Request) :
    IO (Except (Http.Session.StreamPolicyFailure FixtureError) Response) := do
  match ← Http.Session.Pool.openStreamRaw pool request .awaitOnly with
  | .error failure =>
      fail failures s!"{label}: open refused: {repr failure}"
      pure (.error failure)
  | .ok raw => raw.await

def poolDuplexUrl : Url := { scheme := "http", host := "pool.example", path := "/duplex" }
def poolDuplexNextUrl : Url :=
  { scheme := "http", host := "pool.example", path := "/duplex-next" }
def poolMuxSubUrl : Url := { scheme := "http", host := "pool.example", path := "/sub" }

/-! ## Row `csp-pool-owner-single-connection` -/

def poolOwnerSingleConnectionRow : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)
  let tokenA := Http.Session.OwnerToken.ofWorker 3 1
  let tokenB := Http.Session.OwnerToken.ofWorker 3 2

  -- Two observed owners acquire one connection each, and each connection's opened paths belong
  -- only to its owning token.
  let events ← PoolEvents.new
  let nextConnection ← IO.mkRef (0 : Nat)
  let clock ← IO.mkRef (0 : Nat)
  let laneRef ← IO.mkRef (none : Option Http.Session.OwnerToken)
  let lane : Http.Session.OwnerLane := { current? := laneRef.get }
  let mux := makeMultiplex events (fun _ => pure none) fun connection request =>
    pure (.ok (fixedHandle (responseOf 200 (utf8 s!"{connection}:{request.url.path}"))
      (some 1)))
  let carrier := makePoolCarrier events nextConnection (multiplex? := some mux)
  let pool ← Http.Session.Pool.new
    (makePoolConfig clock (lane? := some lane)) carrier
  let openOf (url : Url) : IO (Option (Http.Session.RawStream FixtureError)) := do
    match ← expectRawOk failures "owner single: open"
        (← Http.Session.Pool.openStreamRaw pool (requestOf url) .awaitOnly) with
    | some raw => pure (some raw)
    | none => pure none
  laneRef.set (some tokenA)
  let _ ← openOf { scheme := "http", host := "owner.example", path := "/a1" }
  laneRef.set (some tokenB)
  let _ ← openOf { scheme := "http", host := "owner.example", path := "/b1" }
  laneRef.set (some tokenA)
  let _ ← openOf { scheme := "http", host := "owner.example", path := "/a2" }
  laneRef.set (some tokenB)
  let _ ← openOf { scheme := "http", host := "owner.example", path := "/b2" }
  checkEq failures "owner single: acquires" 2 (← events.acquires.get)
  checkEq failures "owner single: acquired ids" #[1, 2] (← events.acquiredIds.get)
  checkEq failures "owner single: connection paths bind to owning token"
    #["acquire:1", "openStream:1:/a1", "acquire:2", "openStream:2:/b1",
      "openStream:1:/a2", "openStream:2:/b2"]
    (← events.events.get)

  -- Two concurrent opens by one observed owner share one gated acquire and start on one
  -- connection.
  let gateEvents ← PoolEvents.new
  let gateNext ← IO.mkRef (0 : Nat)
  let gateClock ← IO.mkRef (0 : Nat)
  let acquireEntered ← (IO.Promise.new : IO (IO.Promise Unit))
  let releaseAcquire ← (IO.Promise.new : IO (IO.Promise Unit))
  let firstGate ← IO.mkRef true
  let acquireHook : Nat → Request → IO Unit := fun _ _ => do
    let first ← firstGate.modifyGet fun flag => (flag, false)
    if first then do
      IO.Promise.resolve () acquireEntered
      let _ ← IO.wait releaseAcquire.result?
      pure ()
    else pure ()
  let laneSeen ← IO.mkRef (0 : Nat)
  let secondObserved ← (IO.Promise.new : IO (IO.Promise Unit))
  let gateLane : Http.Session.OwnerLane :=
    { current? := do
        let seen ← laneSeen.modifyGet fun count => (count, count + 1)
        if seen == 1 then
          IO.Promise.resolve () secondObserved
        pure (some tokenA) }
  let gateMux := makeMultiplex gateEvents (fun _ => pure none) fun connection request =>
    pure (.ok (fixedHandle (responseOf 200 (utf8 s!"{connection}:{request.url.path}"))
      (some 1)))
  let gateCarrier := makePoolCarrier gateEvents gateNext (multiplex? := some gateMux)
    (acquireHook? := some acquireHook)
  let gatePool ← Http.Session.Pool.new
    (makePoolConfig gateClock (lane? := some gateLane)) gateCarrier
  let gateReq1 : Request := requestOf
    { scheme := "http", host := "owner.example", path := "/c1" }
  let gateReq2 : Request := requestOf
    { scheme := "http", host := "owner.example", path := "/c2" }
  let task1 ← IO.asTask (Http.Session.Pool.openStreamRaw gatePool gateReq1 .awaitOnly)
  let _ ← IO.wait acquireEntered.result?
  let task2 ← IO.asTask (Http.Session.Pool.openStreamRaw gatePool gateReq2 .awaitOnly)
  let _ ← IO.wait secondObserved.result?
  checkConnectionState failures "owner concurrent: coalesced acquire observes opening"
    (some .opening)
    (← Http.Session.Pool.connectionState? gatePool gateReq1)
  IO.Promise.resolve () releaseAcquire
  let result1 ← IO.wait task1
  let result2 ← IO.wait task2
  match result1 with
  | .error error => fail failures s!"owner concurrent: first task threw: {error}"
  | .ok (.ok _) => pure ()
  | .ok (.error failure) => fail failures s!"owner concurrent: first open refused: {repr failure}"
  match result2 with
  | .error error => fail failures s!"owner concurrent: second task threw: {error}"
  | .ok (.ok _) => pure ()
  | .ok (.error failure) => fail failures s!"owner concurrent: second open refused: {repr failure}"
  checkEq failures "owner concurrent: one acquire" 1 (← gateEvents.acquires.get)
  checkEq failures "owner concurrent: acquired id" #[1] (← gateEvents.acquiredIds.get)
  let concurrentOpens :=
    (← gateEvents.events.get).filter fun event => event.startsWith "openStream:"
  checkEq failures "owner concurrent: two opens" 2 concurrentOpens.size
  checkTrue failures "owner concurrent: both opens on connection 1"
    s!"open events were {concurrentOpens}"
    (concurrentOpens.all fun event => event.startsWith "openStream:1:")
  checkTrue failures "owner concurrent: both request paths opened"
    s!"open events were {concurrentOpens}"
    (concurrentOpens.any (·.endsWith ":/c1") && concurrentOpens.any (·.endsWith ":/c2"))
  checkEq failures "owner concurrent: one live connection" 1 (← gateEvents.maxLive.get)

  -- After an active-zero connection closes with `muxIdleTtlMs := 0`, a fresh request lazily
  -- acquires one replacement and the old connection is closed before the replacement starts.
  let lazyEvents ← PoolEvents.new
  let lazyNext ← IO.mkRef (0 : Nat)
  let lazyClock ← IO.mkRef (0 : Nat)
  let lazyMux := makeMultiplex lazyEvents (fun _ => pure none) fun connection _ =>
    pure (.ok (fixedHandle (responseOf 200 (utf8 s!"{connection}")) (some 1)))
  let lazyCarrier := makePoolCarrier lazyEvents lazyNext (multiplex? := some lazyMux)
  let lazyPool ← Http.Session.Pool.new
    (makePoolConfig lazyClock (muxIdleTtlMs := 0)) lazyCarrier
  let lazyReq1 : Request := requestOf
    { scheme := "http", host := "owner.example", path := "/l1" }
  let lazyReq2 : Request := requestOf
    { scheme := "http", host := "owner.example", path := "/l2" }
  checkResponseResult failures "owner lazy: first response" (← openAwaitChecked failures
    "owner lazy: first" lazyPool lazyReq1) 200 (utf8 "1")
  checkEq failures "owner lazy: first acquire" 1 (← lazyEvents.acquires.get)
  checkEq failures "owner lazy: first close" #[1] (← lazyEvents.closeCalls.get)
  checkConnectionState failures "owner lazy: no tombstone after immediate close" none
    (← Http.Session.Pool.connectionState? lazyPool lazyReq1)
  checkResponseResult failures "owner lazy: fresh response" (← openAwaitChecked failures
    "owner lazy: fresh" lazyPool lazyReq2) 200 (utf8 "2")
  checkEq failures "owner lazy: two acquires" 2 (← lazyEvents.acquires.get)
  checkEq failures "owner lazy: acquired ids" #[1, 2] (← lazyEvents.acquiredIds.get)
  checkEq failures "owner lazy: close before replacement acquire"
    #["acquire:1", "openStream:1:/l1", "close:1", "acquire:2", "openStream:2:/l2",
      "close:2"]
    (← lazyEvents.events.get)
  checkEq failures "owner lazy: both connections closed" #[1, 2]
    (← lazyEvents.closeCalls.get)
  checkEq failures "owner lazy: one live connection at a time" 1
    (← lazyEvents.maxLive.get)

  -- Shared ownership puts two observed owners on one connection and one acquire.
  let sharedEvents ← PoolEvents.new
  let sharedNext ← IO.mkRef (0 : Nat)
  let sharedClock ← IO.mkRef (0 : Nat)
  let sharedLaneRef ← IO.mkRef (none : Option Http.Session.OwnerToken)
  let sharedLane : Http.Session.OwnerLane := { current? := sharedLaneRef.get }
  let sharedMux := makeMultiplex sharedEvents (fun _ => pure none) fun connection _ =>
    pure (.ok (fixedHandle (responseOf 200 (utf8 s!"{connection}")) (some 1)))
  let sharedCarrier := makePoolCarrier sharedEvents sharedNext (multiplex? := some sharedMux)
  let sharedPool ← Http.Session.Pool.new
    (makePoolConfig sharedClock (ownership := .shared) (lane? := some sharedLane)) sharedCarrier
  sharedLaneRef.set (some tokenA)
  let _ ← expectRawOk failures "owner shared: first open"
    (← Http.Session.Pool.openStreamRaw sharedPool
      (requestOf { scheme := "http", host := "owner.example", path := "/sh1" }) .awaitOnly)
  sharedLaneRef.set (some tokenB)
  let _ ← expectRawOk failures "owner shared: second open"
    (← Http.Session.Pool.openStreamRaw sharedPool
      (requestOf { scheme := "http", host := "owner.example", path := "/sh2" }) .awaitOnly)
  checkEq failures "owner shared: one acquire" 1 (← sharedEvents.acquires.get)
  checkEq failures "owner shared: acquired id" #[1] (← sharedEvents.acquiredIds.get)
  checkEq failures "owner shared: both streams on one connection"
    #["acquire:1", "openStream:1:/sh1", "openStream:1:/sh2"]
    (← sharedEvents.events.get)

  -- A config literal with no `ownerLane?` uses the single implicit session-owner key.
  let implicitEvents ← PoolEvents.new
  let implicitNext ← IO.mkRef (0 : Nat)
  let implicitClock ← IO.mkRef (0 : Nat)
  let implicitMux := makeMultiplex implicitEvents (fun _ => pure none) fun connection _ =>
    pure (.ok (fixedHandle (responseOf 200 (utf8 s!"{connection}")) (some 1)))
  let implicitCarrier := makePoolCarrier implicitEvents implicitNext
    (multiplex? := some implicitMux)
  let implicitPool ← Http.Session.Pool.new (makePoolConfig implicitClock) implicitCarrier
  let _ ← expectRawOk failures "owner implicit: first open"
    (← Http.Session.Pool.openStreamRaw implicitPool
      (requestOf { scheme := "http", host := "owner.example", path := "/im1" }) .awaitOnly)
  let _ ← expectRawOk failures "owner implicit: second open"
    (← Http.Session.Pool.openStreamRaw implicitPool
      (requestOf { scheme := "http", host := "owner.example", path := "/im2" }) .awaitOnly)
  checkEq failures "owner implicit: one acquire" 1 (← implicitEvents.acquires.get)
  checkEq failures "owner implicit: acquired id" #[1] (← implicitEvents.acquiredIds.get)
  checkEq failures "owner implicit: both streams on one connection"
    #["acquire:1", "openStream:1:/im1", "openStream:1:/im2"]
    (← implicitEvents.events.get)

  failures.get

/-! ## Row `csp-pool-owner-handle-refusal` -/

def poolOwnerHandleRefusalRow : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)
  let tokenA := Http.Session.OwnerToken.ofWorker 4 1
  let tokenB := Http.Session.OwnerToken.ofWorker 4 2

  -- An unobserved per-owner lane refuses the open before any acquire; a matching lane opens once.
  let unboundEvents ← PoolEvents.new
  let unboundNext ← IO.mkRef (0 : Nat)
  let unboundClock ← IO.mkRef (0 : Nat)
  let unboundLaneRef ← IO.mkRef (none : Option Http.Session.OwnerToken)
  let unboundLane : Http.Session.OwnerLane := { current? := unboundLaneRef.get }
  let unboundMux := makeMultiplex unboundEvents (fun _ => pure none) fun _ _ =>
    pure (.ok (fixedHandle (responseOf 200 (utf8 "live")) (some 1)))
  let unboundCarrier := makePoolCarrier unboundEvents unboundNext
    (multiplex? := some unboundMux)
  let unboundPool ← Http.Session.Pool.new
    (makePoolConfig unboundClock (lane? := some unboundLane)) unboundCarrier
  let unboundReq : Request := requestOf
    { scheme := "http", host := "guard.example", path := "/unbound" }
  checkFailureResult failures "owner handle: unbound open refuses"
    (← Http.Session.Pool.openStreamRaw unboundPool unboundReq .awaitOnly)
    (.refusal .unboundContext)
  checkEq failures "owner handle: unbound open acquires nothing" 0
    (← unboundEvents.acquires.get)
  unboundLaneRef.set (some tokenA)
  match ← expectRawOk failures "owner handle: matching open control"
      (← Http.Session.Pool.openStreamRaw unboundPool unboundReq .awaitOnly) with
  | some raw =>
      checkResponseResult failures "owner handle: matching control await"
        (← raw.await) 200 (utf8 "live")
  | none => pure ()
  checkEq failures "owner handle: matching control acquires once" 1
    (← unboundEvents.acquires.get)

  -- Every operation on a successful per-owner handle refuses a changed or unobserved lane before
  -- the scripted raw callback runs, with matching-token live controls on the same counters.
  let events ← PoolEvents.new
  let nextConnection ← IO.mkRef (0 : Nat)
  let clock ← IO.mkRef (0 : Nat)
  let laneRef ← IO.mkRef (none : Option Http.Session.OwnerToken)
  let lane : Http.Session.OwnerLane := { current? := laneRef.get }
  let rc ← RawCounters.new
  let scriptedRaw := makeRaw rc (.ok (some 7)) (.ok (responseOf 200 (utf8 "raw-ok")))
    (some (.ok (some (.piece (.data (utf8 "x"))))))
    (some (.ok ()))
  let mux := makeMultiplex events (fun _ => pure none)
    (fun _ _ => pure (.error (.permanent "legacy open not expected")))
    (some fun _ _ _ => pure (.ok scriptedRaw))
  let carrier := makePoolCarrier events nextConnection (multiplex? := some mux)
  let pool ← Http.Session.Pool.new
    (makePoolConfig clock (lane? := some lane)) carrier
  laneRef.set (some tokenA)
  match ← expectRawOk failures "owner handle: duplex open"
      (← Http.Session.Pool.openStreamRaw pool
        (requestOf { scheme := "http", host := "guard.example", path := "/ops" }) .duplex) with
  | none => pure ()
  | some raw => do
      checkOkStreamId failures "owner handle: matching streamId?" (some 7) (← raw.streamId?)
      checkNextOkEvent failures "owner handle: matching next?"
        (.piece (.data (utf8 "x"))) (← rawNextAction failures "owner handle: matching next?" raw)
      checkResponseResult failures "owner handle: matching await"
        (← raw.await) 200 (utf8 "raw-ok")
      checkOkUnit failures "owner handle: matching complete?"
        (← rawCompleteAction failures "owner handle: matching complete?" raw)
      checkOkUnit failures "owner handle: matching cancel" (← raw.cancel)
      checkOkUnit failures "owner handle: matching deadline" (← raw.deadline)
      let baseStreamId ← rc.streamIdCalls.get
      let baseAwait ← rc.awaitCalls.get
      let baseNext ← rc.nextCalls.get
      let baseComplete ← rc.completeCalls.get
      let baseCancel ← rc.cancelCalls.get
      let baseDeadline ← rc.deadlineCalls.get
      checkEq failures "owner handle: live streamId? counter" 1 baseStreamId
      checkEq failures "owner handle: live await counter" 1 baseAwait
      checkEq failures "owner handle: live next? counter" 1 baseNext
      checkEq failures "owner handle: live complete? counter" 1 baseComplete
      checkEq failures "owner handle: live cancel counter" 1 baseCancel
      checkEq failures "owner handle: live deadline counter" 1 baseDeadline
      laneRef.set (some tokenB)
      checkFailureResult failures "owner handle: wrong streamId? refuses"
        (← raw.streamId?) (.refusal .wrongWorker)
      checkEq failures "owner handle: wrong streamId? raw untouched"
        baseStreamId (← rc.streamIdCalls.get)
      checkFailureResult failures "owner handle: wrong next? refuses"
        (← rawNextAction failures "owner handle: wrong next?" raw) (.refusal .wrongWorker)
      checkEq failures "owner handle: wrong next? raw untouched" baseNext
        (← rc.nextCalls.get)
      checkFailureResult failures "owner handle: wrong await refuses"
        (← raw.await) (.refusal .wrongWorker)
      checkEq failures "owner handle: wrong await raw untouched" baseAwait
        (← rc.awaitCalls.get)
      checkFailureResult failures "owner handle: wrong complete? refuses"
        (← rawCompleteAction failures "owner handle: wrong complete?" raw)
        (.refusal .wrongWorker)
      checkEq failures "owner handle: wrong complete? raw untouched" baseComplete
        (← rc.completeCalls.get)
      checkFailureResult failures "owner handle: wrong cancel refuses"
        (← raw.cancel) (.refusal .wrongWorker)
      checkEq failures "owner handle: wrong cancel raw untouched" baseCancel
        (← rc.cancelCalls.get)
      checkFailureResult failures "owner handle: wrong deadline refuses"
        (← raw.deadline) (.refusal .wrongWorker)
      checkEq failures "owner handle: wrong deadline raw untouched" baseDeadline
        (← rc.deadlineCalls.get)
      laneRef.set (none : Option Http.Session.OwnerToken)
      checkFailureResult failures "owner handle: none streamId? refuses"
        (← raw.streamId?) (.refusal .unboundContext)
      checkFailureResult failures "owner handle: none next? refuses"
        (← rawNextAction failures "owner handle: none next?" raw) (.refusal .unboundContext)
      checkFailureResult failures "owner handle: none await refuses"
        (← raw.await) (.refusal .unboundContext)
      checkFailureResult failures "owner handle: none complete? refuses"
        (← rawCompleteAction failures "owner handle: none complete?" raw)
        (.refusal .unboundContext)
      checkFailureResult failures "owner handle: none cancel refuses"
        (← raw.cancel) (.refusal .unboundContext)
      checkFailureResult failures "owner handle: none deadline refuses"
        (← raw.deadline) (.refusal .unboundContext)
      checkEq failures "owner handle: none streamId? raw untouched" baseStreamId
        (← rc.streamIdCalls.get)
      checkEq failures "owner handle: none await raw untouched" baseAwait
        (← rc.awaitCalls.get)
      checkEq failures "owner handle: none next? raw untouched" baseNext
        (← rc.nextCalls.get)
      checkEq failures "owner handle: none complete? raw untouched" baseComplete
        (← rc.completeCalls.get)
      checkEq failures "owner handle: none cancel raw untouched" baseCancel
        (← rc.cancelCalls.get)
      checkEq failures "owner handle: none deadline raw untouched" baseDeadline
        (← rc.deadlineCalls.get)

  -- A session stream over `Pool.toTransport` is owner-bound through the pool handle without
  -- contacting the transport handle on cross-owner operations.
  let sessionEvents ← PoolEvents.new
  let sessionNext ← IO.mkRef (0 : Nat)
  let sessionClock ← IO.mkRef (0 : Nat)
  let sessionLaneRef ← IO.mkRef (none : Option Http.Session.OwnerToken)
  let sessionLane : Http.Session.OwnerLane := { current? := sessionLaneRef.get }
  let handleAwaitCalls ← IO.mkRef (0 : Nat)
  let handleCancelCalls ← IO.mkRef (0 : Nat)
  let handleDeadlineCalls ← IO.mkRef (0 : Nat)
  let sessionHandle : Http.Session.StreamHandle FixtureError :=
    { streamId? := pure (some 5)
      await := do
        handleAwaitCalls.modify (· + 1)
        pure (.ok (responseOf 200 (utf8 "session-ok")))
      cancel := handleCancelCalls.modify (· + 1)
      deadline := handleDeadlineCalls.modify (· + 1) }
  let sessionMux := makeMultiplex sessionEvents (fun _ => pure none)
    (fun _ _ => pure (.ok sessionHandle))
  let sessionCarrier := makePoolCarrier sessionEvents sessionNext
    (multiplex? := some sessionMux)
  let sessionPool ← Http.Session.Pool.new
    (makePoolConfig sessionClock (lane? := some sessionLane)) sessionCarrier
  let hooks ← Hooks.new
  let session := sessionOf hooks (Http.Session.Pool.toTransport sessionPool)
    (makeConfig hooks (basePolicy 3 25) (lane? := some sessionLane))
  let sessionReq : Request := requestOf
    { scheme := "http", host := "guard.example", path := "/session" }
  sessionLaneRef.set (some tokenA)
  match ← Http.Session.Session.openStreamWith session sessionReq
      (kind := .awaitOnly) (options := {}) with
  | .error failure => fail failures s!"owner session: open refused: {repr failure}"
  | .ok stream => do
      checkEq failures "owner session: open acquired once" 1
        (← sessionEvents.acquires.get)
      checkEq failures "owner session: raw handle untouched at open" 0
        (← handleAwaitCalls.get)
      sessionLaneRef.set (some tokenB)
      checkFailureResult failures "owner session: cross-owner await refuses"
        (← stream.await) (.refusal .wrongWorker)
      checkFailureResult failures "owner session: cross-owner cancel refuses"
        (← stream.cancel) (.refusal .wrongWorker)
      checkFailureResult failures "owner session: cross-owner deadline refuses"
        (← stream.deadline) (.refusal .wrongWorker)
      checkEq failures "owner session: refused await raw untouched" 0
        (← handleAwaitCalls.get)
      checkEq failures "owner session: refused cancel raw untouched" 0
        (← handleCancelCalls.get)
      checkEq failures "owner session: refused deadline raw untouched" 0
        (← handleDeadlineCalls.get)
      sessionLaneRef.set (some tokenA)
      checkResponseResult failures "owner session: matching await succeeds"
        (← stream.await) 200 (utf8 "session-ok")
      checkOkUnit failures "owner session: matching cancel succeeds" (← stream.cancel)
      checkOkUnit failures "owner session: matching deadline succeeds" (← stream.deadline)
      checkEq failures "owner session: matching await raw called" 1
        (← handleAwaitCalls.get)
      checkEq failures "owner session: matching cancel raw called" 1
        (← handleCancelCalls.get)
      checkEq failures "owner session: matching deadline raw called" 1
        (← handleDeadlineCalls.get)

  -- Shared ownership handles admit a token change and an unobserved lane.
  let sharedEvents ← PoolEvents.new
  let sharedNext ← IO.mkRef (0 : Nat)
  let sharedClock ← IO.mkRef (0 : Nat)
  let sharedLaneRef ← IO.mkRef (none : Option Http.Session.OwnerToken)
  let sharedLane : Http.Session.OwnerLane := { current? := sharedLaneRef.get }
  let sharedRc ← RawCounters.new
  let sharedRaw := makeRaw sharedRc (.ok (some 9)) (.ok (responseOf 200 (utf8 "shared-ok")))
    (some (.ok (some (.piece (.data (utf8 "s"))))))
    (some (.ok ()))
  let sharedMux := makeMultiplex sharedEvents (fun _ => pure none)
    (fun _ _ => pure (.error (.permanent "legacy open not expected")))
    (some fun _ _ _ => pure (.ok sharedRaw))
  let sharedCarrier := makePoolCarrier sharedEvents sharedNext
    (multiplex? := some sharedMux)
  let sharedPool ← Http.Session.Pool.new
    (makePoolConfig sharedClock (ownership := .shared) (lane? := some sharedLane)) sharedCarrier
  let sharedReq : Request := requestOf
    { scheme := "http", host := "guard.example", path := "/shared" }
  sharedLaneRef.set (some tokenA)
  match ← expectRawOk failures "owner shared handle: open"
      (← Http.Session.Pool.openStreamRaw sharedPool sharedReq .duplex) with
  | none => pure ()
  | some raw => do
      sharedLaneRef.set (some tokenB)
      checkOkStreamId failures "owner shared handle: token change streamId?" (some 9)
        (← raw.streamId?)
      checkNextOkEvent failures "owner shared handle: token change next?"
        (.piece (.data (utf8 "s"))) (← rawNextAction failures "owner shared: next?" raw)
      checkResponseResult failures "owner shared handle: token change await"
        (← raw.await) 200 (utf8 "shared-ok")
      checkOkUnit failures "owner shared handle: token change complete?"
        (← rawCompleteAction failures "owner shared: complete?" raw)
      checkOkUnit failures "owner shared handle: token change cancel" (← raw.cancel)
      checkOkUnit failures "owner shared handle: token change deadline" (← raw.deadline)
      sharedLaneRef.set (none : Option Http.Session.OwnerToken)
      checkOkUnit failures "owner shared handle: unobserved lane deadline" (← raw.deadline)
      checkEq failures "owner shared handle: deadline calls" 2 (← sharedRc.deadlineCalls.get)
      checkEq failures "owner shared handle: one acquire" 1 (← sharedEvents.acquires.get)

  -- `connectionState?` refuses an unobserved per-owner lane and reports the active connection
  -- once the lane is observed.
  let stateEvents ← PoolEvents.new
  let stateNext ← IO.mkRef (0 : Nat)
  let stateClock ← IO.mkRef (0 : Nat)
  let stateLaneRef ← IO.mkRef (none : Option Http.Session.OwnerToken)
  let stateLane : Http.Session.OwnerLane := { current? := stateLaneRef.get }
  let stateMux := makeMultiplex stateEvents (fun _ => pure none)
    (fun _ _ => pure (.ok (fixedHandle (responseOf 200 (utf8 "active")) (some 1))))
  let stateCarrier := makePoolCarrier stateEvents stateNext
    (multiplex? := some stateMux)
  let statePool ← Http.Session.Pool.new
    (makePoolConfig stateClock (lane? := some stateLane)) stateCarrier
  let stateReq : Request := requestOf
    { scheme := "http", host := "guard.example", path := "/state" }
  match ← Http.Session.Pool.connectionState? statePool stateReq with
  | .error refusal =>
      checkEq failures "owner state: unobserved lane refuses" .unboundContext refusal
  | .ok state? =>
      fail failures s!"owner state: expected .error .unboundContext, got .ok {repr state?}"
  stateLaneRef.set (some tokenA)
  let _ ← expectRawOk failures "owner state: open control"
    (← Http.Session.Pool.openStreamRaw statePool stateReq .awaitOnly)
  checkConnectionState failures "owner state: observed lane reports active"
    (some .active) (← Http.Session.Pool.connectionState? statePool stateReq)
  stateLaneRef.set (none : Option Http.Session.OwnerToken)
  match ← Http.Session.Pool.connectionState? statePool stateReq with
  | .error refusal =>
      checkEq failures "owner state: lane loss refuses" .unboundContext refusal
  | .ok state? =>
      fail failures s!"owner state: expected .error .unboundContext, got .ok {repr state?}"

  failures.get

/-! ## Row `csp-pool-idle-eviction-no-reconnect` -/

def poolIdleEvictionNoReconnectRow : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)

  -- Retained idle connection reused within its lifetime, swept after expiry with zero acquires
  -- and a closed tombstone, then lazily replaced once by the next request.
  let events ← PoolEvents.new
  let nextConnection ← IO.mkRef (0 : Nat)
  let clock ← IO.mkRef (0 : Nat)
  let mux := makeMultiplex events (fun _ => pure none) fun connection _ =>
    pure (.ok (fixedHandle (responseOf 200 (utf8 s!"{connection}")) (some 1)))
  let carrier := makePoolCarrier events nextConnection (multiplex? := some mux)
    (graceful? := some fun _ => pure none)
  let pool ← Http.Session.Pool.new
    (makePoolConfig clock (muxIdleTtlMs := 10)) carrier
  let req1 : Request := requestOf { scheme := "http", host := "idle.example", path := "/one" }
  let req2 : Request := requestOf { scheme := "http", host := "idle.example", path := "/two" }
  let req3 : Request := requestOf { scheme := "http", host := "idle.example", path := "/three" }
  clock.set 0
  checkResponseResult failures "idle sweep: first response"
    (← openAwaitChecked failures "idle sweep: first" pool req1) 200 (utf8 "1")
  checkEq failures "idle sweep: one acquire after first" 1 (← events.acquires.get)
  checkEq failures "idle sweep: no graceful close after first" #[]
    (← events.gracefulCloseCalls.get)
  checkEq failures "idle sweep: no plain close after first" #[] (← events.closeCalls.get)
  checkConnectionState failures "idle sweep: retained idle" (some .idle)
    (← Http.Session.Pool.connectionState? pool req1)
  clock.set 9
  checkResponseResult failures "idle sweep: reuse within ttl"
    (← openAwaitChecked failures "idle sweep: reuse" pool req2) 200 (utf8 "1")
  checkEq failures "idle sweep: still one acquire after reuse" 1
    (← events.acquires.get)
  checkEq failures "idle sweep: no close after reuse" #[] (← events.gracefulCloseCalls.get)
  clock.set 19
  Http.Session.Pool.sweep pool
  checkEq failures "idle sweep: graceful close once" #[1]
    (← events.gracefulCloseCalls.get)
  checkEq failures "idle sweep: no plain close on sweep" #[] (← events.closeCalls.get)
  checkEq failures "idle sweep: zero acquires during sweep" 1 (← events.acquires.get)
  checkConnectionState failures "idle sweep: closed tombstone" (some .closed)
    (← Http.Session.Pool.connectionState? pool req1)
  checkResponseResult failures "idle sweep: fresh request replaces"
    (← openAwaitChecked failures "idle sweep: replacement" pool req3) 200 (utf8 "2")
  checkEq failures "idle sweep: one replacement acquire" 2 (← events.acquires.get)
  checkEq failures "idle sweep: acquired ids" #[1, 2] (← events.acquiredIds.get)
  checkEq failures "idle sweep: close grace before lazy acquire"
    #["acquire:1", "openStream:1:/one", "openStream:1:/two",
      "closeGracefully:1", "acquire:2", "openStream:2:/three"]
    (← events.events.get)

  -- Without `sweep`, lazy reuse records the graceful close before the fresh acquire.
  let lazyEvents ← PoolEvents.new
  let lazyNext ← IO.mkRef (0 : Nat)
  let lazyClock ← IO.mkRef (0 : Nat)
  let lazyMux := makeMultiplex lazyEvents (fun _ => pure none) fun connection _ =>
    pure (.ok (fixedHandle (responseOf 200 (utf8 s!"{connection}")) (some 1)))
  let lazyCarrier := makePoolCarrier lazyEvents lazyNext (multiplex? := some lazyMux)
    (graceful? := some fun _ => pure none)
  let lazyPool ← Http.Session.Pool.new
    (makePoolConfig lazyClock (muxIdleTtlMs := 10)) lazyCarrier
  let lazyReq1 : Request := requestOf
    { scheme := "http", host := "idle.example", path := "/one" }
  let lazyReq2 : Request := requestOf
    { scheme := "http", host := "idle.example", path := "/two" }
  lazyClock.set 0
  checkResponseResult failures "idle lazy: first response"
    (← openAwaitChecked failures "idle lazy: first" lazyPool lazyReq1) 200 (utf8 "1")
  lazyClock.set 10
  checkResponseResult failures "idle lazy: replacement response"
    (← openAwaitChecked failures "idle lazy: second" lazyPool lazyReq2) 200 (utf8 "2")
  checkEq failures "idle lazy: two acquires" 2 (← lazyEvents.acquires.get)
  checkEq failures "idle lazy: graceful close before acquire"
    #["acquire:1", "openStream:1:/one", "closeGracefully:1",
      "acquire:2", "openStream:2:/two"]
    (← lazyEvents.events.get)

  -- An active connection is never swept even past the TTL; it is evicted only after its stream
  -- terminates and a later sweep sees the expired idle stamp.
  let activeEvents ← PoolEvents.new
  let activeNext ← IO.mkRef (0 : Nat)
  let activeClock ← IO.mkRef (0 : Nat)
  let activeMux := makeMultiplex activeEvents (fun _ => pure none) fun connection _ =>
    pure (.ok (fixedHandle (responseOf 200 (utf8 s!"{connection}")) (some 1)))
  let activeCarrier := makePoolCarrier activeEvents activeNext (multiplex? := some activeMux)
    (graceful? := some fun _ => pure none)
  let activePool ← Http.Session.Pool.new
    (makePoolConfig activeClock (muxIdleTtlMs := 10)) activeCarrier
  let activeReq : Request := requestOf
    { scheme := "http", host := "idle.example", path := "/active" }
  activeClock.set 0
  match ← expectRawOk failures "idle active: open"
      (← Http.Session.Pool.openStreamRaw activePool activeReq .awaitOnly) with
  | none => pure ()
  | some raw => do
      activeClock.set 100
      Http.Session.Pool.sweep activePool
      checkEq failures "idle active: not swept while active" #[]
        (← activeEvents.gracefulCloseCalls.get)
      checkEq failures "idle active: sweep acquires nothing" 1
        (← activeEvents.acquires.get)
      checkConnectionState failures "idle active: remains active" (some .active)
        (← Http.Session.Pool.connectionState? activePool activeReq)
      checkResponseResult failures "idle active: terminal observation"
        (← raw.await) 200 (utf8 "1")
      checkConnectionState failures "idle active: idle after terminal" (some .idle)
        (← Http.Session.Pool.connectionState? activePool activeReq)
      Http.Session.Pool.sweep activePool
      checkEq failures "idle active: fresh stamp not yet expired" #[]
        (← activeEvents.gracefulCloseCalls.get)
      activeClock.set 110
      Http.Session.Pool.sweep activePool
      checkEq failures "idle active: evicted after later sweep" #[1]
        (← activeEvents.gracefulCloseCalls.get)
      checkEq failures "idle active: eviction acquires nothing" 1
        (← activeEvents.acquires.get)
      checkConnectionState failures "idle active: closed after sweep" (some .closed)
        (← Http.Session.Pool.connectionState? activePool activeReq)

  -- A carrier without `closeGracefully?` falls back to plain `close` once; the same fixture with
  -- a graceful operation shows the live graceful path.
  let plainEvents ← PoolEvents.new
  let plainNext ← IO.mkRef (0 : Nat)
  let plainClock ← IO.mkRef (0 : Nat)
  let plainMux := makeMultiplex plainEvents (fun _ => pure none) fun connection _ =>
    pure (.ok (fixedHandle (responseOf 200 (utf8 s!"{connection}")) (some 1)))
  let plainCarrier := makePoolCarrier plainEvents plainNext (multiplex? := some plainMux)
  let plainPool ← Http.Session.Pool.new
    (makePoolConfig plainClock (muxIdleTtlMs := 10)) plainCarrier
  let plainReq : Request := requestOf
    { scheme := "http", host := "idle.example", path := "/plain" }
  plainClock.set 0
  checkResponseResult failures "idle fallback: first response"
    (← openAwaitChecked failures "idle fallback: first" plainPool plainReq) 200 (utf8 "1")
  plainClock.set 20
  Http.Session.Pool.sweep plainPool
  checkEq failures "idle fallback: plain close once" #[1] (← plainEvents.closeCalls.get)
  checkEq failures "idle fallback: no graceful calls" #[]
    (← plainEvents.gracefulCloseCalls.get)
  checkEq failures "idle fallback: zero acquires" 1 (← plainEvents.acquires.get)
  checkConnectionState failures "idle fallback: closed" (some .closed)
    (← Http.Session.Pool.connectionState? plainPool plainReq)

  let gracefulEvents ← PoolEvents.new
  let gracefulNext ← IO.mkRef (0 : Nat)
  let gracefulClock ← IO.mkRef (0 : Nat)
  let gracefulMux := makeMultiplex gracefulEvents (fun _ => pure none) fun connection _ =>
    pure (.ok (fixedHandle (responseOf 200 (utf8 s!"{connection}")) (some 1)))
  let gracefulCarrier := makePoolCarrier gracefulEvents gracefulNext
    (multiplex? := some gracefulMux) (graceful? := some fun _ => pure none)
  let gracefulPool ← Http.Session.Pool.new
    (makePoolConfig gracefulClock (muxIdleTtlMs := 10)) gracefulCarrier
  gracefulClock.set 0
  checkResponseResult failures "idle graceful control: first response"
    (← openAwaitChecked failures "idle graceful control: first" gracefulPool plainReq)
    200 (utf8 "1")
  gracefulClock.set 20
  Http.Session.Pool.sweep gracefulPool
  checkEq failures "idle graceful control: graceful close once" #[1]
    (← gracefulEvents.gracefulCloseCalls.get)
  checkEq failures "idle graceful control: no plain close" #[]
    (← gracefulEvents.closeCalls.get)

  -- `muxIdleTtlMs := 0` keeps the immediate remove-and-plain-close behaviour.
  let zeroEvents ← PoolEvents.new
  let zeroNext ← IO.mkRef (0 : Nat)
  let zeroClock ← IO.mkRef (0 : Nat)
  let zeroMux := makeMultiplex zeroEvents (fun _ => pure none) fun connection _ =>
    pure (.ok (fixedHandle (responseOf 200 (utf8 s!"{connection}")) (some 1)))
  let zeroCarrier := makePoolCarrier zeroEvents zeroNext (multiplex? := some zeroMux)
    (graceful? := some fun _ => pure none)
  let zeroPool ← Http.Session.Pool.new
    (makePoolConfig zeroClock (muxIdleTtlMs := 0)) zeroCarrier
  zeroClock.set 0
  checkResponseResult failures "idle zero: immediate response"
    (← openAwaitChecked failures "idle zero: first" zeroPool plainReq) 200 (utf8 "1")
  checkEq failures "idle zero: plain close once" #[1] (← zeroEvents.closeCalls.get)
  checkEq failures "idle zero: no graceful close" #[]
    (← zeroEvents.gracefulCloseCalls.get)
  checkEq failures "idle zero: one acquire" 1 (← zeroEvents.acquires.get)
  checkConnectionState failures "idle zero: no retained idle entry" none
    (← Http.Session.Pool.connectionState? zeroPool plainReq)

  failures.get

/-! ## Row `csp-pool-goaway-vs-loss` -/

def poolGoawayVsLossRow : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)

  -- GOAWAY graceful retirement: queued stream B moves to one lazily opened connection 2 after
  -- connection 1 closes gracefully; no two connections coexist and no further acquire happens.
  let events ← PoolEvents.new
  let nextConnection ← IO.mkRef (0 : Nat)
  let clock ← IO.mkRef (0 : Nat)
  let armed ← IO.mkRef false
  let ending : Nat → IO (Option (Http.Session.Pool.ConnectionEnd FixtureError)) :=
    fun connection => do
      if connection == 1 then
        if ← armed.get then pure (some (.goAway 1)) else pure none
      else pure none
  let mux := makeMultiplex events (fun _ => pure none) fun connection request =>
    pure (.ok (fixedHandle
      (responseOf 200 (utf8 s!"{connection}:{request.url.path}"))
      (some (if connection == 1 then (1 : UInt32) else 3))))
  let carrier := makePoolCarrier events nextConnection (multiplex? := some mux)
    (graceful? := some fun _ => pure none) (ending? := some ending)
  let pool ← Http.Session.Pool.new
    (makePoolConfig clock (maxConcurrentStreamsPerOrigin := some 1)) carrier
  let reqA : Request := requestOf { scheme := "http", host := "goaway.example", path := "/a" }
  let reqB : Request := requestOf { scheme := "http", host := "goaway.example", path := "/b" }
  match ← expectRawOk failures "goaway: open A"
      (← Http.Session.Pool.openStreamRaw pool reqA .awaitOnly) with
  | none => pure ()
  | some rawA =>
    checkConnectionState failures "goaway: A active" (some .active)
      (← Http.Session.Pool.connectionState? pool reqA)
    match ← expectRawOk failures "goaway: open B"
        (← Http.Session.Pool.openStreamRaw pool reqB .awaitOnly) with
    | none => pure ()
    | some rawB => do
        checkOkStreamId failures "goaway: queued B has no stream id" none
          (← rawB.streamId?)
        checkEq failures "goaway: one acquire while B queued" 1
          (← events.acquires.get)
        checkEq failures "goaway: events before retirement"
          #["acquire:1", "openStream:1:/a", "connectionEnd:1:none"]
          (← events.events.get)
        armed.set true
        checkResponseResult failures "goaway: A terminal response"
          (← rawA.await) 200 (utf8 "1:/a")
        checkEq failures "goaway: close 1 before acquire 2"
          #["acquire:1", "openStream:1:/a", "connectionEnd:1:none",
            "connectionEnd:1:goAway:1", "closeGracefully:1",
            "acquire:2", "openStream:2:/b"]
          (← events.events.get)
        checkEq failures "goaway: one live connection at a time" 1
          (← events.maxLive.get)
        checkEq failures "goaway: two acquires total" 2 (← events.acquires.get)
        checkEq failures "goaway: acquired ids" #[1, 2] (← events.acquiredIds.get)
        checkEq failures "goaway: graceful close is connection 1" #[1]
          (← events.gracefulCloseCalls.get)
        checkEq failures "goaway: no plain close yet" #[]
          (← events.closeCalls.get)
        checkConnectionState failures "goaway: active on connection 2" (some .active)
          (← Http.Session.Pool.connectionState? pool reqA)
        checkResponseResult failures "goaway: B completes with its own response"
          (← rawB.await) 200 (utf8 "2:/b")
        checkEq failures "goaway: no additional acquire" 2 (← events.acquires.get)
        checkEq failures "goaway: final event order"
          #["acquire:1", "openStream:1:/a", "connectionEnd:1:none",
            "connectionEnd:1:goAway:1", "closeGracefully:1",
            "acquire:2", "openStream:2:/b", "connectionEnd:2:none", "close:2"]
          (← events.events.get)
        checkEq failures "goaway: connection 2 plain closed once" #[2]
          (← events.closeCalls.get)
        checkConnectionState failures "goaway: no entry after B completes" none
          (← Http.Session.Pool.connectionState? pool reqA)

  -- Unprocessed retry: a POST with an unprocessed failure is retried once on the replacement
  -- connection; the same permanent failure without the unprocessed proof is not retried.
  let runRetryCase (label : String) (unprocessed : Bool) : IO Unit := do
    let retryEvents ← PoolEvents.new
    let retryNext ← IO.mkRef (0 : Nat)
    let retryClock ← IO.mkRef (0 : Nat)
    let error := FixtureError.permanent "connection-lost"
    let retryEnding : Nat → IO (Option (Http.Session.Pool.ConnectionEnd FixtureError)) :=
      fun connection => do
        if connection == 1 then pure (some (.goAway 0)) else pure none
    let retryMux := makeMultiplex retryEvents (fun _ => pure none) fun connection _ => do
      let handle : Http.Session.StreamHandle FixtureError :=
        if connection == 1 then
          { streamId? := pure (some 1)
            await := do pure (.error (.transport error))
            cancel := pure ()
            deadline := pure ()
            unprocessed? := fun _ => unprocessed }
        else
          { streamId? := pure (some 3)
            await := do pure (.ok (responseOf 200 (utf8 "retry-ok")))
            cancel := pure ()
            deadline := pure ()
            unprocessed? := fun _ => false }
      pure (.ok handle)
    let retryCarrier := makePoolCarrier retryEvents retryNext
      (multiplex? := some retryMux)
      (graceful? := some fun _ => pure none)
      (ending? := some retryEnding)
    let retryPool ← Http.Session.Pool.new (makePoolConfig retryClock) retryCarrier
    let hooks ← Hooks.new
    let session := sessionOf hooks (Http.Session.Pool.toTransport retryPool)
      (makeConfig hooks (basePolicy 2 25) (lane? := none))
    let postReq : Request :=
      { (requestOf { scheme := "http", host := "retry.example", path := "/post" }) with
          method := .post }
    let openResult ← Http.Session.Session.openStreamWith session postReq
      (kind := .awaitOnly) (options := {})
    match openResult with
    | .error failure =>
        fail failures s!"{label}: open refused: {repr failure}"
    | .ok stream =>
        if unprocessed then
          checkResponseResult failures label (← stream.await) 200 (utf8 "retry-ok")
          checkEq failures s!"{label}: two acquires" 2 (← retryEvents.acquires.get)
          checkEq failures s!"{label}: acquired ids" #[1, 2]
            (← retryEvents.acquiredIds.get)
          checkEq failures s!"{label}: one live connection at a time" 1
            (← retryEvents.maxLive.get)
          checkEq failures s!"{label}: retry delay" #[25] (← hooks.sleeps.get)
          checkEq failures s!"{label}: event order"
            #["acquire:1", "openStream:1:/post", "connectionEnd:1:goAway:0",
              "closeGracefully:1", "acquire:2", "openStream:2:/post",
              "connectionEnd:2:none", "close:2"]
            (← retryEvents.events.get)
        else
          checkFailureResult failures label (← stream.await) (.stream (.transport error))
          checkEq failures s!"{label}: one acquire" 1 (← retryEvents.acquires.get)
          checkEq failures s!"{label}: acquired id" #[1] (← retryEvents.acquiredIds.get)
          checkEq failures s!"{label}: no retry sleep" #[] (← hooks.sleeps.get)
          checkEq failures s!"{label}: event order"
            #["acquire:1", "openStream:1:/post", "connectionEnd:1:goAway:0",
              "closeGracefully:1"]
            (← retryEvents.events.get)
  runRetryCase "retry unprocessed: POST retried" true
  runRetryCase "retry permanent: POST not retried" false

  -- Transport loss: the queued handle fails typed with the adapter error, the active handle
  -- returns its scripted response, connection 1 closes plainly, the entry is closed, and no
  -- acquire happens until a later request lazily replaces it once.
  let lossEvents ← PoolEvents.new
  let lossNext ← IO.mkRef (0 : Nat)
  let lossClock ← IO.mkRef (0 : Nat)
  let lossArmed ← IO.mkRef false
  let lossError := FixtureError.permanent "lost"
  let lossEnding : Nat → IO (Option (Http.Session.Pool.ConnectionEnd FixtureError)) :=
    fun connection => do
      if connection == 1 then
        if ← lossArmed.get then pure (some (.transportLost lossError)) else pure none
      else pure none
  let lossMux := makeMultiplex lossEvents (fun _ => pure none) fun connection request =>
    pure (.ok (fixedHandle
      (responseOf 200 (utf8 s!"{connection}:{request.url.path}"))
      (some (if connection == 1 then (1 : UInt32) else 3))))
  let lossCarrier := makePoolCarrier lossEvents lossNext (multiplex? := some lossMux)
    (graceful? := some fun _ => pure none) (ending? := some lossEnding)
  let lossPool ← Http.Session.Pool.new
    (makePoolConfig lossClock (maxConcurrentStreamsPerOrigin := some 1)) lossCarrier
  let lossReqA : Request := requestOf
    { scheme := "http", host := "loss.example", path := "/a" }
  let lossReqB : Request := requestOf
    { scheme := "http", host := "loss.example", path := "/b" }
  let lossReqC : Request := requestOf
    { scheme := "http", host := "loss.example", path := "/c" }
  match ← expectRawOk failures "loss: open A"
      (← Http.Session.Pool.openStreamRaw lossPool lossReqA .awaitOnly) with
  | none => pure ()
  | some rawA =>
    match ← expectRawOk failures "loss: open B"
        (← Http.Session.Pool.openStreamRaw lossPool lossReqB .awaitOnly) with
    | none => pure ()
    | some rawB => do
        checkOkStreamId failures "loss: queued B has no stream id" none
          (← rawB.streamId?)
        lossArmed.set true
        checkResponseResult failures "loss: active handle outcome"
          (← rawA.await) 200 (utf8 "1:/a")
        let expectedLossEvent := s!"connectionEnd:1:transportLost:{repr lossError}"
        checkEq failures "loss: events after active terminal"
          #["acquire:1", "openStream:1:/a", "connectionEnd:1:none",
            expectedLossEvent, "close:1"]
          (← lossEvents.events.get)
        checkEq failures "loss: plain close once" #[1] (← lossEvents.closeCalls.get)
        checkEq failures "loss: no graceful close" #[]
          (← lossEvents.gracefulCloseCalls.get)
        checkEq failures "loss: one acquire before later request" 1
          (← lossEvents.acquires.get)
        checkConnectionState failures "loss: closed tombstone" (some .closed)
          (← Http.Session.Pool.connectionState? lossPool lossReqA)
        checkFailureResult failures "loss: queued handle fails typed"
          (← rawB.await) (.stream (.transport lossError))
        checkEq failures "loss: still one acquire after queued failure" 1
          (← lossEvents.acquires.get)
        checkConnectionState failures "loss: still closed after queued failure" (some .closed)
          (← Http.Session.Pool.connectionState? lossPool lossReqA)
        match ← expectRawOk failures "loss: later request open"
            (← Http.Session.Pool.openStreamRaw lossPool lossReqC .awaitOnly) with
        | none => pure ()
        | some rawC => do
            checkEq failures "loss: later request acquires once" 2
              (← lossEvents.acquires.get)
            checkEq failures "loss: later request acquired id" #[1, 2]
              (← lossEvents.acquiredIds.get)
            checkResponseResult failures "loss: later request completes"
              (← rawC.await) 200 (utf8 "2:/c")
            checkEq failures "loss: final event order"
              #["acquire:1", "openStream:1:/a", "connectionEnd:1:none",
                expectedLossEvent, "close:1", "acquire:2", "openStream:2:/c",
                "connectionEnd:2:none", "close:2"]
              (← lossEvents.events.get)
            checkEq failures "loss: one live connection at a time" 1
              (← lossEvents.maxLive.get)
            checkEq failures "loss: both plain closes" #[1, 2]
              (← lossEvents.closeCalls.get)
            checkEq failures "loss: never graceful" #[]
              (← lossEvents.gracefulCloseCalls.get)

  -- A `.graceful` end closes gracefully and opens nothing until a later request, which lazily
  -- opens once and completes.
  let gracefulEvents ← PoolEvents.new
  let gracefulNext ← IO.mkRef (0 : Nat)
  let gracefulClock ← IO.mkRef (0 : Nat)
  let gracefulEnding : Nat → IO (Option (Http.Session.Pool.ConnectionEnd FixtureError)) :=
    fun connection => do
      if connection == 1 then pure (some (.graceful)) else pure none
  let gracefulMux := makeMultiplex gracefulEvents (fun _ => pure none) fun connection request =>
    pure (.ok (fixedHandle
      (responseOf 200 (utf8 s!"{connection}:{request.url.path}"))
      (some (if connection == 1 then (1 : UInt32) else 3))))
  let gracefulCarrier := makePoolCarrier gracefulEvents gracefulNext
    (multiplex? := some gracefulMux)
    (graceful? := some fun _ => pure none)
    (ending? := some gracefulEnding)
  let gracefulPool ← Http.Session.Pool.new (makePoolConfig gracefulClock) gracefulCarrier
  let gracefulReqA : Request := requestOf
    { scheme := "http", host := "graceful.example", path := "/a" }
  let gracefulReqB : Request := requestOf
    { scheme := "http", host := "graceful.example", path := "/b" }
  match ← expectRawOk failures "graceful end: open A"
      (← Http.Session.Pool.openStreamRaw gracefulPool gracefulReqA .awaitOnly) with
  | none => pure ()
  | some rawA => do
      checkResponseResult failures "graceful end: A response"
        (← rawA.await) 200 (utf8 "1:/a")
      checkEq failures "graceful end: close gracefully with no acquire"
        #["acquire:1", "openStream:1:/a", "connectionEnd:1:graceful",
          "closeGracefully:1"]
        (← gracefulEvents.events.get)
      checkEq failures "graceful end: one acquire" 1 (← gracefulEvents.acquires.get)
      checkConnectionState failures "graceful end: closed tombstone" (some .closed)
        (← Http.Session.Pool.connectionState? gracefulPool gracefulReqA)
      match ← expectRawOk failures "graceful end: later open B"
          (← Http.Session.Pool.openStreamRaw gracefulPool gracefulReqB .awaitOnly) with
      | none => pure ()
      | some rawB => do
          checkEq failures "graceful end: later request lazy acquire" 2
            (← gracefulEvents.acquires.get)
          checkEq failures "graceful end: acquired ids" #[1, 2]
            (← gracefulEvents.acquiredIds.get)
          checkResponseResult failures "graceful end: later request completes"
            (← rawB.await) 200 (utf8 "2:/b")
          checkEq failures "graceful end: final event order"
            #["acquire:1", "openStream:1:/a", "connectionEnd:1:graceful",
              "closeGracefully:1", "acquire:2", "openStream:2:/b",
              "connectionEnd:2:none", "close:2"]
            (← gracefulEvents.events.get)

  failures.get

/-! ## Row `csp-pool-duplex-and-unsupported-kind` -/

def poolDuplexAndUnsupportedKindRow : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)

  -- A carrier with `exchangeStream` serves ordered duplex pieces and an assembled response over
  -- `Session.openDuplex` through `Pool.toTransport`, retains the carrier for reuse, and the
  -- second request uses the same carrier without another acquire.
  let events ← PoolEvents.new
  let nextConnection ← IO.mkRef (0 : Nat)
  let clock ← IO.mkRef (0 : Nat)
  let readCount ← IO.mkRef (0 : Nat)
  let closeStreamCount ← IO.mkRef (0 : Nat)
  let trailerFields : Array Header := #[Header.ofValid "X-Trail" "done" (by decide)]
  let head : Http.StreamResponse :=
    { status := { code := 201 }
      headers := #[Header.ofValid "Content-Length" "4" (by decide),
        Header.ofValid "X-Head" "yes" (by decide)] }
  let pieces : Array Http.StreamPiece := #[
    .data (utf8 "ab"), .data (utf8 "cd"), .trailers trailerFields]
  let carrier := makePoolCarrier events nextConnection
    (exchangeStream? := some fun _ _ => scriptedCarrierStream head pieces readCount
      closeStreamCount)
  let pool ← Http.Session.Pool.new
    (makePoolConfig clock (maxIdlePerOrigin := 1)) carrier
  let hooks ← Hooks.new
  let session := sessionOf hooks (Http.Session.Pool.toTransport pool)
    (makeConfig hooks (basePolicy 3 25) (lane? := none))
  match ← Http.Session.Session.openDuplex session (requestOf poolDuplexUrl) (options := {}) with
  | .error failure => fail failures s!"duplex carrier: open refused: {repr failure}"
  | .ok stream => do
      checkNextOkEvent failures "duplex carrier: first data piece"
        (.piece (.data (utf8 "ab"))) (← stream.next?)
      checkNextOkEvent failures "duplex carrier: second data piece"
        (.piece (.data (utf8 "cd"))) (← stream.next?)
      checkNextOkEvent failures "duplex carrier: trailers piece"
        (.piece (.trailers trailerFields)) (← stream.next?)
      checkNextOkNone failures "duplex carrier: next? ends" (← stream.next?)
      checkEq failures "duplex carrier: pieces read" 4 (← readCount.get)
      checkEq failures "duplex carrier: one acquire" 1 (← events.acquires.get)
      checkEq failures "duplex carrier: completion retains carrier" #[]
        (← events.closeCalls.get)
      match ← stream.await with
      | .error failure => fail failures s!"duplex carrier: await error {repr failure}"
      | .ok response => do
          checkEq failures "duplex carrier: await status" 201 response.status.code
          checkBytes failures "duplex carrier: await body" (utf8 "abcd") response.body
          checkEq failures "duplex carrier: await headers"
            head.headers.toList response.headers.toList
      checkEq failures "duplex carrier: events"
        #["acquire:1", "exchangeStream:1:/duplex"] (← events.events.get)
  match ← expectRawOk failures "duplex carrier: second open"
      (← Http.Session.Pool.openStreamRaw pool (requestOf poolDuplexNextUrl) .duplex) with
  | none => pure ()
  | some raw2 => do
      checkResponseResult failures "duplex carrier: reused response"
        (← raw2.await) 201 (utf8 "abcd")
      checkEq failures "duplex carrier: reuse keeps one acquire" 1
        (← events.acquires.get)
      checkEq failures "duplex carrier: both exchanges on connection 1"
        #["acquire:1", "exchangeStream:1:/duplex",
          "exchangeStream:1:/duplex-next"]
        (← events.events.get)
      checkEq failures "duplex carrier: no closes across reusable exchanges" #[]
        (← events.closeCalls.get)

  -- A reusable? veto closes the completed carrier without retaining it.
  let vetoEvents ← PoolEvents.new
  let vetoNext ← IO.mkRef (0 : Nat)
  let vetoClock ← IO.mkRef (0 : Nat)
  let vetoRead ← IO.mkRef (0 : Nat)
  let vetoCloseStream ← IO.mkRef (0 : Nat)
  let vetoReusableCalls ← IO.mkRef (0 : Nat)
  let vetoHead : Http.StreamResponse :=
    { status := { code := 200 }
      headers := #[Header.ofValid "Content-Length" "4" (by decide)] }
  let vetoCarrier := makePoolCarrier vetoEvents vetoNext
    (exchangeStream? := some fun _ _ => scriptedCarrierStream vetoHead
      #[.data (utf8 "abcd")] vetoRead vetoCloseStream)
    (reusable := fun _ => do
      vetoReusableCalls.modify (· + 1)
      pure (.ok false))
  let vetoPool ← Http.Session.Pool.new
    (makePoolConfig vetoClock (maxIdlePerOrigin := 1)) vetoCarrier
  match ← expectRawOk failures "duplex veto: open"
      (← Http.Session.Pool.openStreamRaw vetoPool (requestOf poolDuplexUrl) .duplex) with
  | none => pure ()
  | some raw => do
      checkResponseResult failures "duplex veto: completed response"
        (← raw.await) 200 (utf8 "abcd")
      checkEq failures "duplex veto: probe called" 1 (← vetoReusableCalls.get)
      checkEq failures "duplex veto: carrier closed once" #[1] (← vetoEvents.closeCalls.get)
      checkEq failures "duplex veto: one acquire" 1 (← vetoEvents.acquires.get)
  match ← expectRawOk failures "duplex veto: second open"
      (← Http.Session.Pool.openStreamRaw vetoPool (requestOf poolDuplexNextUrl) .duplex) with
  | none => pure ()
  | some raw2 => do
      checkResponseResult failures "duplex veto: second response"
        (← raw2.await) 200 (utf8 "abcd")
      checkEq failures "duplex veto: not retained" #[1, 2]
        (← vetoEvents.acquiredIds.get)
      checkEq failures "duplex veto: both carriers closed" #[1, 2]
        (← vetoEvents.closeCalls.get)

  -- maxIdlePerOrigin := 0 closes a reusable completion instead of retaining it.
  let boundEvents ← PoolEvents.new
  let boundNext ← IO.mkRef (0 : Nat)
  let boundClock ← IO.mkRef (0 : Nat)
  let boundRead ← IO.mkRef (0 : Nat)
  let boundCloseStream ← IO.mkRef (0 : Nat)
  let boundReusableCalls ← IO.mkRef (0 : Nat)
  let boundHead : Http.StreamResponse :=
    { status := { code := 200 }
      headers := #[Header.ofValid "Content-Length" "4" (by decide)] }
  let boundCarrier := makePoolCarrier boundEvents boundNext
    (exchangeStream? := some fun _ _ => scriptedCarrierStream boundHead
      #[.data (utf8 "abcd")] boundRead boundCloseStream)
    (reusable := fun _ => do
      boundReusableCalls.modify (· + 1)
      pure (.ok true))
  let boundPool ← Http.Session.Pool.new
    (makePoolConfig boundClock (maxIdlePerOrigin := 0)) boundCarrier
  match ← expectRawOk failures "duplex bound: open"
      (← Http.Session.Pool.openStreamRaw boundPool (requestOf poolDuplexUrl) .duplex) with
  | none => pure ()
  | some raw => do
      checkResponseResult failures "duplex bound: completed response"
        (← raw.await) 200 (utf8 "abcd")
      checkEq failures "duplex bound: probe called" 1 (← boundReusableCalls.get)
      checkEq failures "duplex bound: carrier closed once" #[1]
        (← boundEvents.closeCalls.get)
      checkEq failures "duplex bound: one acquire" 1 (← boundEvents.acquires.get)
  match ← expectRawOk failures "duplex bound: second open"
      (← Http.Session.Pool.openStreamRaw boundPool (requestOf poolDuplexNextUrl) .duplex) with
  | none => pure ()
  | some _ => do
      checkEq failures "duplex bound: not retained" #[1, 2]
        (← boundEvents.acquiredIds.get)

  -- A `Connection: close` response closes without retaining and without consulting reusable?.
  let closeEvents ← PoolEvents.new
  let closeNext ← IO.mkRef (0 : Nat)
  let closeClock ← IO.mkRef (0 : Nat)
  let closeRead ← IO.mkRef (0 : Nat)
  let closeCloseStream ← IO.mkRef (0 : Nat)
  let closeReusableCalls ← IO.mkRef (0 : Nat)
  let closeHead : Http.StreamResponse :=
    { status := { code := 200 }
      headers := #[Header.ofValid "Content-Length" "4" (by decide),
        Header.ofValid "Connection" "close" (by decide)] }
  let closeCarrier := makePoolCarrier closeEvents closeNext
    (exchangeStream? := some fun _ _ => scriptedCarrierStream closeHead
      #[.data (utf8 "abcd")] closeRead closeCloseStream)
    (reusable := fun _ => do
      closeReusableCalls.modify (· + 1)
      pure (.ok true))
  let closePool ← Http.Session.Pool.new
    (makePoolConfig closeClock (maxIdlePerOrigin := 1)) closeCarrier
  match ← expectRawOk failures "duplex connection close: open"
      (← Http.Session.Pool.openStreamRaw closePool (requestOf poolDuplexUrl) .duplex) with
  | none => pure ()
  | some raw => do
      checkResponseResult failures "duplex connection close: response"
        (← raw.await) 200 (utf8 "abcd")
      checkEq failures "duplex connection close: reusable? not consulted" 0
        (← closeReusableCalls.get)
      checkEq failures "duplex connection close: carrier closed once" #[1]
        (← closeEvents.closeCalls.get)
      checkEq failures "duplex connection close: one acquire" 1
        (← closeEvents.acquires.get)
  match ← expectRawOk failures "duplex connection close: second open"
      (← Http.Session.Pool.openStreamRaw closePool (requestOf poolDuplexNextUrl) .duplex) with
  | none => pure ()
  | some _ => do
      checkEq failures "duplex connection close: not retained" #[1, 2]
        (← closeEvents.acquiredIds.get)

  -- Cross-owner handle operations on a carrier duplex stream refuse before any raw piece pull.
  let guardEvents ← PoolEvents.new
  let guardNext ← IO.mkRef (0 : Nat)
  let guardClock ← IO.mkRef (0 : Nat)
  let guardRead ← IO.mkRef (0 : Nat)
  let guardCloseStream ← IO.mkRef (0 : Nat)
  let guardLaneRef ← IO.mkRef (none : Option Http.Session.OwnerToken)
  let guardLane : Http.Session.OwnerLane := { current? := guardLaneRef.get }
  let guardHead : Http.StreamResponse :=
    { status := { code := 200 }
      headers := #[Header.ofValid "Content-Length" "4" (by decide)] }
  let guardCarrier := makePoolCarrier guardEvents guardNext
    (exchangeStream? := some fun _ _ => scriptedCarrierStream guardHead
      #[.data (utf8 "ab"), .data (utf8 "cd")] guardRead guardCloseStream)
  let guardPool ← Http.Session.Pool.new
    (makePoolConfig guardClock (lane? := some guardLane)) guardCarrier
  let guardTokenA := Http.Session.OwnerToken.ofWorker 5 1
  let guardTokenB := Http.Session.OwnerToken.ofWorker 5 2
  guardLaneRef.set (some guardTokenA)
  match ← expectRawOk failures "duplex guard: open"
      (← Http.Session.Pool.openStreamRaw guardPool (requestOf poolDuplexUrl) .duplex) with
  | none => pure ()
  | some raw => do
      checkEq failures "duplex guard: one acquire" 1 (← guardEvents.acquires.get)
      checkEq failures "duplex guard: exchange opened on connection 1"
        #["acquire:1", "exchangeStream:1:/duplex"] (← guardEvents.events.get)
      checkEq failures "duplex guard: no piece pulled yet" 0 (← guardRead.get)
      guardLaneRef.set (some guardTokenB)
      checkFailureResult failures "duplex guard: wrong next? refuses"
        (← rawNextAction failures "duplex guard: wrong next?" raw) (.refusal .wrongWorker)
      checkFailureResult failures "duplex guard: wrong await refuses"
        (← raw.await) (.refusal .wrongWorker)
      checkEq failures "duplex guard: refusal before any raw piece pull" 0
        (← guardRead.get)
      guardLaneRef.set (some guardTokenA)
      checkNextOkEvent failures "duplex guard: matching next? live"
        (.piece (.data (utf8 "ab")))
        (← rawNextAction failures "duplex guard: matching next?" raw)
      checkEq failures "duplex guard: live pull increments" 1 (← guardRead.get)
      checkResponseResult failures "duplex guard: matching await live"
        (← raw.await) 200 (utf8 "abcd")
      checkEq failures "duplex guard: live completion reads remaining pieces" 3
        (← guardRead.get)

  -- A multiplexer with no policy stream and no carrier exchangeStream refuses duplex and
  -- subscription before any acquire; await-only still acquires once on the same fixture.
  let unsupportedEvents ← PoolEvents.new
  let unsupportedNext ← IO.mkRef (0 : Nat)
  let unsupportedClock ← IO.mkRef (0 : Nat)
  let unsupportedMux := makeMultiplex unsupportedEvents (fun _ => pure none)
    (fun _ _ => pure (.ok (fixedHandle (responseOf 200 (utf8 "await-live")) (some 2))))
  let unsupportedCarrier := makePoolCarrier unsupportedEvents unsupportedNext
    (multiplex? := some unsupportedMux)
  let unsupportedPool ← Http.Session.Pool.new
    (makePoolConfig unsupportedClock) unsupportedCarrier
  checkFailureResult failures "duplex unsupported: mux refusal before acquire"
    (← Http.Session.Pool.openStreamRaw unsupportedPool (requestOf poolDuplexUrl) .duplex)
    (.refusal (.unsupportedKind .duplex))
  checkEq failures "duplex unsupported: no acquire" 0
    (← unsupportedEvents.acquires.get)
  checkFailureResult failures "subscription unsupported: mux refusal before acquire"
    (← Http.Session.Pool.openStreamRaw unsupportedPool (requestOf poolMuxSubUrl) .subscription)
    (.refusal (.unsupportedKind .subscription))
  checkEq failures "subscription unsupported: no acquire" 0
    (← unsupportedEvents.acquires.get)
  checkEq failures "unsupported kinds: no events" #[] (← unsupportedEvents.events.get)
  match ← expectRawOk failures "unsupported kinds: await-only live control"
      (← Http.Session.Pool.openStreamRaw unsupportedPool (requestOf poolDuplexUrl) .awaitOnly) with
  | none => pure ()
  | some raw => do
      checkEq failures "unsupported kinds control: one acquire" 1
        (← unsupportedEvents.acquires.get)
      checkEq failures "unsupported kinds control: acquired id" #[1]
        (← unsupportedEvents.acquiredIds.get)
      checkEq failures "unsupported kinds control: open event"
        #["acquire:1", "openStream:1:/duplex"] (← unsupportedEvents.events.get)
      checkResponseResult failures "unsupported kinds control: await completes"
        (← raw.await) 200 (utf8 "await-live")

  -- A multiplexer with openPolicyStream? serves duplex and subscription raw events through the
  -- pool handle for its connection.
  let muxDuplexEvents ← PoolEvents.new
  let muxDuplexNext ← IO.mkRef (0 : Nat)
  let muxDuplexClock ← IO.mkRef (0 : Nat)
  let muxDuplexRc ← RawCounters.new
  let muxDuplexRaw := makeRaw muxDuplexRc (.ok (some 21))
    (.ok (responseOf 200 (utf8 "mux-duplex")))
    (some (.ok (some (.piece (.data (utf8 "mux-piece"))))))
    (some (.ok ())) (.ok ()) (.ok ())
  let muxDuplex := makeMultiplex muxDuplexEvents (fun _ => pure none)
    (fun _ _ => pure (.error (.permanent "legacy open not expected")))
    (some fun _ _ _ => pure (.ok muxDuplexRaw))
  let muxDuplexCarrier := makePoolCarrier muxDuplexEvents muxDuplexNext
    (multiplex? := some muxDuplex)
  let muxDuplexPool ← Http.Session.Pool.new
    (makePoolConfig muxDuplexClock) muxDuplexCarrier
  match ← expectRawOk failures "duplex policy mux: open"
      (← Http.Session.Pool.openStreamRaw muxDuplexPool (requestOf poolDuplexUrl) .duplex) with
  | none => pure ()
  | some raw => do
      checkEq failures "duplex policy mux: open event"
        #["acquire:1", "openPolicyStream:1:duplex:/duplex"]
        (← muxDuplexEvents.events.get)
      checkOkStreamId failures "duplex policy mux: stream id" (some 21) (← raw.streamId?)
      checkNextOkEvent failures "duplex policy mux: raw piece"
        (.piece (.data (utf8 "mux-piece")))
        (← rawNextAction failures "duplex policy mux: next?" raw)
      checkResponseResult failures "duplex policy mux: await response"
        (← raw.await) 200 (utf8 "mux-duplex")
      checkEq failures "duplex policy mux: one acquire" 1
        (← muxDuplexEvents.acquires.get)

  let muxSubEvents ← PoolEvents.new
  let muxSubNext ← IO.mkRef (0 : Nat)
  let muxSubClock ← IO.mkRef (0 : Nat)
  let muxSubRc ← RawCounters.new
  let muxSubRaw := makeRaw muxSubRc (.ok (some 22))
    (.ok (responseOf 200 (utf8 "mux-sub")))
    (some (.ok (some (.message (utf8 "mux-message")))))
    (some (.ok ())) (.ok ()) (.ok ())
  let muxSub := makeMultiplex muxSubEvents (fun _ => pure none)
    (fun _ _ => pure (.error (.permanent "legacy open not expected")))
    (some fun _ _ _ => pure (.ok muxSubRaw))
  let muxSubCarrier := makePoolCarrier muxSubEvents muxSubNext
    (multiplex? := some muxSub)
  let muxSubPool ← Http.Session.Pool.new (makePoolConfig muxSubClock) muxSubCarrier
  match ← expectRawOk failures "subscription policy mux: open"
      (← Http.Session.Pool.openStreamRaw muxSubPool (requestOf poolMuxSubUrl) .subscription) with
  | none => pure ()
  | some raw => do
      checkEq failures "subscription policy mux: open event"
        #["acquire:1", "openPolicyStream:1:subscription:/sub"]
        (← muxSubEvents.events.get)
      checkOkStreamId failures "subscription policy mux: stream id" (some 22)
        (← raw.streamId?)
      checkNextOkEvent failures "subscription policy mux: raw message"
        (.message (utf8 "mux-message"))
        (← rawNextAction failures "subscription policy mux: next?" raw)
      checkResponseResult failures "subscription policy mux: await response"
        (← raw.await) 200 (utf8 "mux-sub")
      checkOkUnit failures "subscription policy mux: complete"
        (← rawCompleteAction failures "subscription policy mux: complete?" raw)
      checkEq failures "subscription policy mux: one acquire" 1
        (← muxSubEvents.acquires.get)

  -- A carrier with only `exchange` and no multiplex or exchangeStream refuses duplex typed
  -- unsupportedKind before any acquire, while its exchange route still acquires once.
  let exchangeEvents ← PoolEvents.new
  let exchangeNext ← IO.mkRef (0 : Nat)
  let exchangeClock ← IO.mkRef (0 : Nat)
  let exchangeCarrier := makePoolCarrier exchangeEvents exchangeNext
    (exchange? := some fun _ _ => pure (.ok (responseOf 200 (utf8 "legacy"))))
  let exchangePool ← Http.Session.Pool.new
    (makePoolConfig exchangeClock) exchangeCarrier
  checkFailureResult failures "exchange-only duplex refuses"
    (← Http.Session.Pool.openStreamRaw exchangePool (requestOf poolDuplexUrl) .duplex)
    (.refusal (.unsupportedKind .duplex))
  checkEq failures "exchange-only refusal acquires nothing" 0
    (← exchangeEvents.acquires.get)
  checkEq failures "exchange-only refusal logs nothing" #[]
    (← exchangeEvents.events.get)
  match ← Http.Session.Pool.send exchangePool (requestOf poolDuplexUrl) with
  | .error error => fail failures s!"exchange-only live control refused: {repr error}"
  | .ok response => do
      checkEq failures "exchange-only live control status" 200 response.status.code
      checkBytes failures "exchange-only live control body" (utf8 "legacy") response.body
      checkEq failures "exchange-only live control acquires once" 1
        (← exchangeEvents.acquires.get)
      checkEq failures "exchange-only live control acquired id" #[1]
        (← exchangeEvents.acquiredIds.get)

  failures.get

/-! ## Policy-stream capacity fixtures -/

/-- Track the fixture's currently active multiplexed streams and the maximum open at once.
Opening one returns an idempotent release action for that stream's terminal observation. -/
structure MuxActivity where
  active : IO.Ref Nat
  maxActive : IO.Ref Nat

def MuxActivity.new : IO MuxActivity := do
  let active ← IO.mkRef (0 : Nat)
  let maxActive ← IO.mkRef (0 : Nat)
  pure { active, maxActive }

def MuxActivity.open (activity : MuxActivity) : IO (IO Unit) := do
  let current ← activity.active.modifyGet fun count => (count + 1, count + 1)
  activity.maxActive.modify fun maximum => Nat.max maximum current
  let released ← IO.mkRef false
  pure do
    if ← released.modifyGet fun done => (!done, true) then
      activity.active.modify fun count => count - 1

/-- A gated await handle: opening it marks one stream active, and `await` publishes `entered`
then waits for `release` before retiring the stream and returning its response. -/
def gatedAwaitHandle (activity : MuxActivity) (entered release : IO.Promise Unit)
    (streamId : UInt32) (response : Response) :
    IO (Http.Session.StreamHandle FixtureError) := do
  let retire ← activity.open
  pure
    { streamId? := pure (some streamId)
      await := do
        IO.Promise.resolve () entered
        let _ ← IO.wait release.result?
        retire
        pure (.ok response)
      cancel := do
        retire
        pure ()
      deadline := do
        retire
        pure ()
      unprocessed? := fun _ => false }

/-- An await handle that retires its stream and returns its response on the first `await`. -/
def immediateAwaitHandle (activity : MuxActivity) (streamId : UInt32)
    (response : Response) :
    IO (Http.Session.StreamHandle FixtureError) := do
  let retire ← activity.open
  pure
    { streamId? := pure (some streamId)
      await := do
        retire
        pure (.ok response)
      cancel := do
        retire
        pure ()
      deadline := do
        retire
        pure ()
      unprocessed? := fun _ => false }

/-- A scripted policy raw stream: opening it marks one stream active, `next?` serves the given
events then retires the stream on its terminal `none`, and every terminal observation retires
it at most once. -/
def scriptedPolicyRaw (activity : MuxActivity) (streamId : UInt32)
    (response : Response)
    (events : Array Http.Session.StreamEvent := #[]) :
    IO (Http.Session.RawStream FixtureError) := do
  let retire ← activity.open
  let nextIndex ← IO.mkRef (0 : Nat)
  pure
    { streamId? := pure (.ok (some streamId))
      await := do
        retire
        pure (.ok response)
      next? := some do
        let index ← nextIndex.modifyGet fun current => (current, current + 1)
        match events[index]? with
        | some event => pure (.ok (some event))
        | none => do
            retire
            pure (.ok none)
      complete? := some do
        retire
        pure (.ok ())
      cancel := do
        retire
        pure (.ok ())
      deadline := do
        retire
        pure (.ok ())
      unprocessed? := fun _ => false }

/-! ## Row `csp-pool-policy-stream-limit` -/

def poolPolicyStreamLimitRow : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)
  let reqA : Request := requestOf { scheme := "http", host := "limit.example", path := "/a" }
  let reqB : Request := requestOf { scheme := "http", host := "limit.example", path := "/b" }
  let reqC : Request := requestOf { scheme := "http", host := "limit.example", path := "/c" }

  -- Capacity one from the configuration and then from the peer's MAX_CONCURRENT_STREAMS: an
  -- await stream holds the only slot, a duplex policy stream issued next stays pending without
  -- opening, an await stream queues behind it, releasing the first admits the policy stream
  -- before the await stream, and the policy stream's terminal response admits the await stream.
  let runCapacityOne (label : String) (configLimit : Option Nat) (peerLimit : Option Nat) :
      IO Unit := do
    let events ← PoolEvents.new
    let nextConnection ← IO.mkRef (0 : Nat)
    let clock ← IO.mkRef (0 : Nat)
    let activity ← MuxActivity.new
    let enteredA ← (IO.Promise.new : IO (IO.Promise Unit))
    let releaseA ← (IO.Promise.new : IO (IO.Promise Unit))
    let mux := makeMultiplex events (fun _ => pure peerLimit)
      (fun connection request => do
        if connection != 1 then
          pure (.error (.permanent s!"unexpected connection {connection}"))
        else if request.url.path == "/a" then
          let handle ← gatedAwaitHandle activity enteredA releaseA 10
            (responseOf 200 (utf8 "a"))
          pure (.ok handle)
        else if request.url.path == "/c" then
          let handle ← immediateAwaitHandle activity 30 (responseOf 200 (utf8 "c"))
          pure (.ok handle)
        else
          pure (.error (.permanent s!"unexpected legacy open {request.url.path}")))
      (some fun connection request kind => do
        if connection == 1 && request.url.path == "/b" && kind == .duplex then
          let raw ← scriptedPolicyRaw activity 20 (responseOf 200 (utf8 "b"))
          pure (.ok raw)
        else
          pure (.error (.stream (.adapterFailure
            s!"unexpected policy open {connection}:{request.url.path}"))))
    let carrier := makePoolCarrier events nextConnection (multiplex? := some mux)
    let pool ← Http.Session.Pool.new
      (makePoolConfig clock (maxConcurrentStreamsPerOrigin := configLimit)) carrier
    match ← expectRawOk failures s!"{label}: open A"
        (← Http.Session.Pool.openStreamRaw pool reqA .awaitOnly) with
    | none => pure ()
    | some rawA => do
        checkOkStreamId failures s!"{label}: A allocated id" (some 10) (← rawA.streamId?)
        checkEq failures s!"{label}: events after A"
          #["acquire:1", "openStream:1:/a"] (← events.events.get)
        checkEq failures s!"{label}: one active after A" 1 (← activity.active.get)
        let aTask ← IO.asTask rawA.await
        let _ ← IO.wait enteredA.result?
        checkEq failures s!"{label}: A awaiting keeps one active" 1
          (← activity.active.get)
        match ← expectRawOk failures s!"{label}: open B"
            (← Http.Session.Pool.openStreamRaw pool reqB .duplex) with
        | none => pure ()
        | some rawB => do
            checkOkStreamId failures s!"{label}: B pending has no stream id" none
              (← rawB.streamId?)
            checkEq failures s!"{label}: no policy open while A active"
              #["acquire:1", "openStream:1:/a"] (← events.events.get)
            checkEq failures s!"{label}: one active while B pending" 1
              (← activity.active.get)
            match ← expectRawOk failures s!"{label}: open C"
                (← Http.Session.Pool.openStreamRaw pool reqC .awaitOnly) with
            | none => pure ()
            | some rawC => do
                checkOkStreamId failures s!"{label}: C queued has no stream id" none
                  (← rawC.streamId?)
                checkEq failures s!"{label}: C queues behind B"
                  #["acquire:1", "openStream:1:/a"] (← events.events.get)
                checkEq failures s!"{label}: still one active with B and C queued" 1
                  (← activity.active.get)
                IO.Promise.resolve () releaseA
                match ← IO.wait aTask with
                | .error error => fail failures s!"{label}: A await task threw: {error}"
                | .ok result =>
                    checkResponseResult failures s!"{label}: A terminal response" result
                      200 (utf8 "a")
                checkEq failures s!"{label}: B opens after A release in order"
                  #["acquire:1", "openStream:1:/a", "openPolicyStream:1:duplex:/b"]
                  (← events.events.get)
                checkOkStreamId failures s!"{label}: B allocated id after admission"
                  (some 20) (← rawB.streamId?)
                checkOkStreamId failures s!"{label}: C still queued after B admission"
                  none (← rawC.streamId?)
                checkEq failures s!"{label}: C still has no open event" false
                  ((← events.events.get).any fun event => event == "openStream:1:/c")
                checkEq failures s!"{label}: one active after B admission" 1
                  (← activity.active.get)
                checkResponseResult failures s!"{label}: B terminal response"
                  (← rawB.await) 200 (utf8 "b")
                checkEq failures s!"{label}: C admits after B terminal"
                  #["acquire:1", "openStream:1:/a", "openPolicyStream:1:duplex:/b",
                    "openStream:1:/c"] (← events.events.get)
                checkOkStreamId failures s!"{label}: C allocated id after admission"
                  (some 30) (← rawC.streamId?)
                checkEq failures s!"{label}: one active after C admission" 1
                  (← activity.active.get)
                checkResponseResult failures s!"{label}: C terminal response"
                  (← rawC.await) 200 (utf8 "c")
                checkEq failures s!"{label}: final open event order"
                  #["acquire:1", "openStream:1:/a", "openPolicyStream:1:duplex:/b",
                    "openStream:1:/c", "close:1"] (← events.events.get)
                checkEq failures s!"{label}: one acquire" 1 (← events.acquires.get)
                checkEq failures s!"{label}: never more than one active stream" 1
                  (← activity.maxActive.get)
                checkEq failures s!"{label}: no active stream at end" 0
                  (← activity.active.get)

  runCapacityOne "config limit" (some 1) none
  runCapacityOne "peer limit" none (some 1)

  -- Pre-admission cancel retires a queued duplex policy request typed cancelled without opening
  -- it, and the queued subscription policy request behind it admits when capacity frees.
  let cancelEvents ← PoolEvents.new
  let cancelNext ← IO.mkRef (0 : Nat)
  let cancelClock ← IO.mkRef (0 : Nat)
  let cancelActivity ← MuxActivity.new
  let cancelMux := makeMultiplex cancelEvents (fun _ => pure none)
    (fun connection request => do
      if connection == 1 && request.url.path == "/a" then
        let handle ← immediateAwaitHandle cancelActivity 10 (responseOf 200 (utf8 "a"))
        pure (.ok handle)
      else
        pure (.error (.permanent s!"unexpected legacy open {request.url.path}")))
    (some fun connection request kind => do
      if connection == 1 && request.url.path == "/b" && kind == .duplex then
        let raw ← scriptedPolicyRaw cancelActivity 20 (responseOf 200 (utf8 "b"))
        pure (.ok raw)
      else if connection == 1 && request.url.path == "/c" && kind == .subscription then
        let raw ← scriptedPolicyRaw cancelActivity 30 (responseOf 200 (utf8 "c"))
        pure (.ok raw)
      else
        pure (.error (.stream (.adapterFailure
          s!"unexpected policy open {connection}:{request.url.path}"))))
  let cancelCarrier := makePoolCarrier cancelEvents cancelNext (multiplex? := some cancelMux)
  let cancelPool ← Http.Session.Pool.new
    (makePoolConfig cancelClock (maxConcurrentStreamsPerOrigin := some 1)) cancelCarrier
  match ← expectRawOk failures "cancel: open A"
      (← Http.Session.Pool.openStreamRaw cancelPool reqA .awaitOnly) with
  | none => pure ()
  | some rawA =>
    match ← expectRawOk failures "cancel: open queued duplex B"
        (← Http.Session.Pool.openStreamRaw cancelPool reqB .duplex) with
    | none => pure ()
    | some rawB => do
        checkOkStreamId failures "cancel: B pending has no stream id" none
          (← rawB.streamId?)
        match ← expectRawOk failures "cancel: open queued subscription C"
            (← Http.Session.Pool.openStreamRaw cancelPool reqC .subscription) with
        | none => pure ()
        | some rawC => do
            checkOkStreamId failures "cancel: C pending has no stream id" none
              (← rawC.streamId?)
            checkEq failures "cancel: no policy open before capacity release"
              #["acquire:1", "openStream:1:/a"] (← cancelEvents.events.get)
            match ← rawB.cancel with
            | .ok () => pure ()
            | .error (.stream .cancelled) => pure ()
            | other =>
                fail failures
                  s!"cancel: queued B cancel: expected .ok () or .error (.stream .cancelled), got {repr other}"
            checkOkStreamId failures "cancel: B stays pending after cancel" none
              (← rawB.streamId?)
            checkFailureResult failures "cancel: queued B terminal observation cancelled"
              (← rawB.await) (.stream .cancelled)
            checkEq failures "cancel: no policy open after cancel"
              #["acquire:1", "openStream:1:/a"] (← cancelEvents.events.get)
            checkEq failures "cancel: no active increment for cancelled request" 1
              (← cancelActivity.active.get)
            checkResponseResult failures "cancel: A terminal response"
              (← rawA.await) 200 (utf8 "a")
            checkOkStreamId failures "cancel: queued subscription C admits next"
              (some 30) (← rawC.streamId?)
            checkEq failures "cancel: C admits only after B retired"
              #["acquire:1", "openStream:1:/a",
                "openPolicyStream:1:subscription:/c"] (← cancelEvents.events.get)
            checkResponseResult failures "cancel: C response"
              (← rawC.await) 200 (utf8 "c")
            checkEq failures "cancel: final events"
              #["acquire:1", "openStream:1:/a",
                "openPolicyStream:1:subscription:/c", "close:1"]
              (← cancelEvents.events.get)
            checkEq failures "cancel: never more than one active stream" 1
              (← cancelActivity.maxActive.get)
            checkEq failures "cancel: no B policy open recorded" false
              ((← cancelEvents.events.get).any fun event =>
                event.startsWith "openPolicyStream:1:duplex:/b")

  -- A terminal next? none on an admitted policy stream releases its slot and admits the queued
  -- await stream; a piece observation keeps the slot.
  let nextEvents ← PoolEvents.new
  let nextNext ← IO.mkRef (0 : Nat)
  let nextClock ← IO.mkRef (0 : Nat)
  let nextActivity ← MuxActivity.new
  let nextMux := makeMultiplex nextEvents (fun _ => pure none)
    (fun connection request => do
      if connection == 1 && request.url.path == "/c" then
        let handle ← immediateAwaitHandle nextActivity 30 (responseOf 200 (utf8 "c"))
        pure (.ok handle)
      else
        pure (.error (.permanent s!"unexpected legacy open {request.url.path}")))
    (some fun connection request kind => do
      if connection == 1 && request.url.path == "/b" && kind == .duplex then
        let raw ← scriptedPolicyRaw nextActivity 20 (responseOf 200 (utf8 "b"))
          #[.piece (.data (utf8 "b1"))]
        pure (.ok raw)
      else
        pure (.error (.stream (.adapterFailure
          s!"unexpected policy open {connection}:{request.url.path}"))))
  let nextCarrier := makePoolCarrier nextEvents nextNext (multiplex? := some nextMux)
  let nextPool ← Http.Session.Pool.new
    (makePoolConfig nextClock (maxConcurrentStreamsPerOrigin := some 1)) nextCarrier
  match ← expectRawOk failures "next terminal: open policy B"
      (← Http.Session.Pool.openStreamRaw nextPool reqB .duplex) with
  | none => pure ()
  | some rawB => do
      checkOkStreamId failures "next terminal: B allocated id" (some 20)
        (← rawB.streamId?)
      checkEq failures "next terminal: B opens first"
        #["acquire:1", "openPolicyStream:1:duplex:/b"] (← nextEvents.events.get)
      match ← expectRawOk failures "next terminal: open queued await C"
          (← Http.Session.Pool.openStreamRaw nextPool reqC .awaitOnly) with
      | none => pure ()
      | some rawC => do
          checkOkStreamId failures "next terminal: C pending has no stream id" none
            (← rawC.streamId?)
          checkEq failures "next terminal: C queues behind B"
            #["acquire:1", "openPolicyStream:1:duplex:/b"] (← nextEvents.events.get)
          checkEq failures "next terminal: one active with C queued" 1
            (← nextActivity.active.get)
          checkNextOkEvent failures "next terminal: policy stream first piece"
            (.piece (.data (utf8 "b1")))
            (← rawNextAction failures "next terminal: first next?" rawB)
          checkOkStreamId failures "next terminal: C still pending after a piece" none
            (← rawC.streamId?)
          checkEq failures "next terminal: C still has no open event after a piece"
            #["acquire:1", "openPolicyStream:1:duplex:/b"] (← nextEvents.events.get)
          checkEq failures "next terminal: one active after a piece" 1
            (← nextActivity.active.get)
          checkNextOkNone failures "next terminal: policy stream next? ends"
            (← rawNextAction failures "next terminal: terminal next?" rawB)
          checkOkStreamId failures "next terminal: C admits after terminal next?"
            (some 30) (← rawC.streamId?)
          checkEq failures "next terminal: C open event after terminal next?"
            #["acquire:1", "openPolicyStream:1:duplex:/b", "openStream:1:/c"]
            (← nextEvents.events.get)
          checkResponseResult failures "next terminal: C response"
            (← rawC.await) 200 (utf8 "c")
          checkEq failures "next terminal: final events"
            #["acquire:1", "openPolicyStream:1:duplex:/b", "openStream:1:/c",
              "close:1"] (← nextEvents.events.get)
          checkEq failures "next terminal: never more than one active stream" 1
            (← nextActivity.maxActive.get)
          checkEq failures "next terminal: no active stream at end" 0
            (← nextActivity.active.get)

  -- Live control: a configured limit of two admits both the await stream and the duplex policy
  -- stream immediately, without queueing either.
  let twoEvents ← PoolEvents.new
  let twoNext ← IO.mkRef (0 : Nat)
  let twoClock ← IO.mkRef (0 : Nat)
  let twoActivity ← MuxActivity.new
  let twoMux := makeMultiplex twoEvents (fun _ => pure none)
    (fun connection request => do
      if connection == 1 && request.url.path == "/a" then
        let handle ← immediateAwaitHandle twoActivity 10 (responseOf 200 (utf8 "a"))
        pure (.ok handle)
      else
        pure (.error (.permanent s!"unexpected legacy open {request.url.path}")))
    (some fun connection request kind => do
      if connection == 1 && request.url.path == "/b" && kind == .duplex then
        let raw ← scriptedPolicyRaw twoActivity 20 (responseOf 200 (utf8 "b"))
        pure (.ok raw)
      else
        pure (.error (.stream (.adapterFailure
          s!"unexpected policy open {connection}:{request.url.path}"))))
  let twoCarrier := makePoolCarrier twoEvents twoNext (multiplex? := some twoMux)
  let twoPool ← Http.Session.Pool.new
    (makePoolConfig twoClock (maxConcurrentStreamsPerOrigin := some 2)) twoCarrier
  match ← expectRawOk failures "live control: open A"
      (← Http.Session.Pool.openStreamRaw twoPool reqA .awaitOnly) with
  | none => pure ()
  | some rawA => do
      checkOkStreamId failures "live control: A allocated id" (some 10)
        (← rawA.streamId?)
      match ← expectRawOk failures "live control: open B without queueing"
          (← Http.Session.Pool.openStreamRaw twoPool reqB .duplex) with
      | none => pure ()
      | some rawB => do
          checkOkStreamId failures "live control: B admitted immediately" (some 20)
            (← rawB.streamId?)
          checkEq failures "live control: both opens happen before any completion"
            #["acquire:1", "openStream:1:/a", "openPolicyStream:1:duplex:/b"]
            (← twoEvents.events.get)
          checkEq failures "live control: two active streams" 2
            (← twoActivity.active.get)
          checkResponseResult failures "live control: A response"
            (← rawA.await) 200 (utf8 "a")
          checkEq failures "live control: events unchanged after A response"
            #["acquire:1", "openStream:1:/a", "openPolicyStream:1:duplex:/b"]
            (← twoEvents.events.get)
          checkEq failures "live control: one active after A response" 1
            (← twoActivity.active.get)
          checkResponseResult failures "live control: B response"
            (← rawB.await) 200 (utf8 "b")
          checkEq failures "live control: final events"
            #["acquire:1", "openStream:1:/a", "openPolicyStream:1:duplex:/b", "close:1"]
            (← twoEvents.events.get)
          checkEq failures "live control: maximum two active streams" 2
            (← twoActivity.maxActive.get)
          checkEq failures "live control: no active stream at end" 0
            (← twoActivity.active.get)

  failures.get

/-! ## Loopback and owner-lane fixtures -/

abbrev LoopbackExecutor := LeanIn.Runtime.Executor 256

def loopbackPolicy : Http.Policy.Retry.Policy Nat :=
  { maxAttempts := 1
    initialDelayMs := 0
    maxDelayMs := 0
    multiplier := 1
    jitterCapMs := 0 }

def loopbackPureConfig (lane? : Option Http.Session.OwnerLane := none) :
    Http.Session.Config TransportLeanin.Error :=
  { classify := fun _ => .permanent
    policy := loopbackPolicy
    ownerLane? := lane? }

def loopbackPolicyRefusal (refusal : Http.Session.StreamRefusal) :
    Http.Session.StreamPolicyFailure TransportLeanin.Error :=
  .refusal refusal

def checkLoopbackPolicyFailureResult {α : Type} (failures : IO.Ref (Array String))
    (label : String)
    (result : Except (Http.Session.StreamPolicyFailure TransportLeanin.Error) α)
    (expected : Http.Session.StreamPolicyFailure TransportLeanin.Error) : IO Unit := do
  match result with
  | .error actual => checkEq failures label expected actual
  | .ok _ => fail failures s!"{label}: expected .error {repr expected}, got .ok"

def checkLoopbackPolicyOkUnit (failures : IO.Ref (Array String)) (label : String)
    (result : Except (Http.Session.StreamPolicyFailure TransportLeanin.Error) Unit) :
    IO Unit := do
  match result with
  | .ok () => pure ()
  | .error failure => fail failures s!"{label}: expected .ok (), got .error {repr failure}"

def checkLoopbackResponse (failures : IO.Ref (Array String)) (label : String)
    (result : Except (Http.Session.StreamPolicyFailure TransportLeanin.Error) Response)
    (status : Nat) (body : ByteArray) : IO Unit := do
  match result with
  | .error failure =>
      fail failures
        s!"{label}: expected response {status} body {repr body.toList}, got .error {repr failure}"
  | .ok response => do
      checkEq failures s!"{label}: status" status response.status.code
      checkBytes failures s!"{label}: body" body response.body
      checkEq failures s!"{label}: version major" 2 response.version.major

def loopbackAddress (port : Nat) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat port }

def loopbackRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def freshLoopbackControls (executor : LoopbackExecutor) : IO TransportLeanin.Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
  TransportLeanin.Controls.withoutStop hooks clock

structure LoopbackBodyState where
  released : Bool := false
  finished : Bool := false
  pulls : Nat := 0

structure LoopbackBodyControl where
  state : Std.Mutex LoopbackBodyState
  ready : Std.Condvar

def LoopbackBodyControl.new : IO LoopbackBodyControl := do
  pure { state := ← Std.Mutex.new ({} : LoopbackBodyState), ready := ← Std.Condvar.new }

def LoopbackBodyControl.release (control : LoopbackBodyControl) : IO Unit := do
  control.state.atomically do
    set { (← get) with released := true }
  control.ready.notifyAll

def LoopbackBodyControl.snapshot (control : LoopbackBodyControl) : IO LoopbackBodyState :=
  control.state.atomically do pure (← get)

def LoopbackBodyControl.source (control : LoopbackBodyControl) : BodySource :=
  { length := none
    openReader := do
      pure { next := do
        let index ← control.state.atomically do
          let st ← get
          set { st with pulls := st.pulls + 1 }
          pure st.pulls
        match index with
        | 0 => pure (.piece (utf8 "alpha"))
        | 1 => do
            control.state.atomicallyOnce control.ready
              (pred := do return (← get).released)
              (k := pure ())
            pure (.piece (utf8 "beta"))
        | _ => do
            control.state.atomically do
              set { (← get) with finished := true }
            pure .end } }

structure LoopbackDelivery where
  payload : ByteArray
  tid : Nat

structure LoopbackRegisterState where
  deliveries : List LoopbackDelivery := []

structure LoopbackRegister where
  label : String
  state : Std.Mutex LoopbackRegisterState
  delivered : Std.Condvar

def LoopbackRegister.new (label : String) : IO LoopbackRegister := do
  pure { label := label
         state := ← Std.Mutex.new ({} : LoopbackRegisterState)
         delivered := ← Std.Condvar.new }

def LoopbackRegister.record (reg : LoopbackRegister) (payload : ByteArray) : IO Unit := do
  let tid := (← IO.getTID).toNat
  reg.state.atomically do
    let st ← get
    set { st with deliveries :=
      st.deliveries ++ [({ payload := payload, tid := tid } : LoopbackDelivery)] }
  reg.delivered.notifyAll

def LoopbackRegister.onMessage (reg : LoopbackRegister) : ByteArray → IO Unit :=
  fun payload => reg.record payload

def LoopbackRegister.snapshot (reg : LoopbackRegister) : IO (List LoopbackDelivery) :=
  reg.state.atomically do pure (← get).deliveries

def LoopbackRegister.awaitCount (reg : LoopbackRegister) (expected : Nat)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (executor : LoopbackExecutor) : IO Unit := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let reached ← (IO.Promise.new : IO (IO.Promise (Except IO.Error Unit)))
  let waiter ← IO.asTask (do
      let outcome : Except IO.Error Unit ←
        try
          reg.state.atomicallyOnce reg.delivered
            (pred := do return (← get).deliveries.length >= expected)
            (k := do pure ())
          pure (.ok ())
        catch error => pure (.error error)
      reached.resolve outcome) _root_.Task.Priority.dedicated
  let outcome : Except IO.Error Unit ←
    try LeanIn.Runtime.runOn lp executor (LeanIn.Runtime.Leaf.awaitPromiseE hooks reached)
    catch error => pure (.error error)
  let _ ← IO.wait waiter
  match outcome with
  | .ok () => pure ()
  | .error error =>
      throw (IO.userError
        s!"waiting for {expected} deliveries into {reg.label}: {error}")

structure LoopbackPeer where
  port : Nat
  waitExit : IO UInt32
  stop : IO Unit

def readLoopbackLine (handle : IO.FS.Handle) (limit : Nat) : IO String := do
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

def startLoopbackPeer (executable mode : String) : IO LoopbackPeer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[mode]
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let waited ← IO.mkRef (false : Bool)
  let exitCode ← IO.mkRef (0 : UInt32)
  let waitOnce : IO UInt32 := do
    if ← waited.get then
      pure (← exitCode.get)
    else do
      let code ← child.wait
      exitCode.set code
      waited.set true
      pure code
  let reap : IO Unit := do
    if ← waited.get then
      pure ()
    else do
      try child.kill catch _ => pure ()
      try
        let code ← child.wait
        exitCode.set code
        waited.set true
      catch _ => pure ()
  try
    let line ← readLoopbackLine child.stdout 128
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
            s!"the loopback peer reported port {port}, not a nonzero port in 1..65535")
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
          pure { port := port, waitExit := waitOnce, stop := stop }
    | none =>
        reap
        throw (IO.userError
          s!"the loopback peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

def withLoopbackPeer (executable mode : String)
    (failures : IO.Ref (Array String)) (body : LoopbackPeer → IO Unit) : IO Unit := do
  let peer? ←
    try pure (some (← startLoopbackPeer executable mode))
    catch error => do
      fail failures s!"setup: starting the loopback peer in mode {mode} failed: {error}"
      pure none
  match peer? with
  | none => pure ()
  | some peer => do
      try
        body peer
      catch error => fail failures s!"the scenario threw: {error}"
      peer.stop

def requireLoopbackPeerPath (failures : IO.Ref (Array String)) (rowLabel : String)
    (path? : Option String) : IO (Option String) := do
  match path? with
  | none =>
      fail failures s!"setup: missing the positional peer argument for {rowLabel}"
      pure none
  | some path =>
      if ← System.FilePath.pathExists path then
        pure (some path)
      else
        fail failures s!"setup: the peer executable for {rowLabel} is missing at {path}"
        pure none

def connectLoopbackSession (executor : LoopbackExecutor)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (failures : IO.Ref (Array String))
    (label : String) (port : Nat) :
    IO (Option TransportLeanin.H2.Outbound.Session) := do
  let controls ← freshLoopbackControls executor
  let config : TransportLeanin.Config := { clientKind := .pinned }
  match ← TransportLeanin.H2.Outbound.connect config executor lp
      (pure controls) (loopbackAddress port) with
  | .ok session => pure (some session)
  | .error error =>
      fail failures s!"{label}: Outbound.connect returned typed error {repr error}"
      pure none

/-! ## Row `csp-loopback-duplex-unified-policy` -/

def loopbackDuplexUnifiedPolicyRow (executor : LoopbackExecutor)
    (peerPath? : Option String) : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)
  let rowLabel := "csp-loopback-duplex-unified-policy"
  match ← requireLoopbackPeerPath failures rowLabel peerPath? with
  | none => pure ()
  | some executable => do
      try
        LeanIn.Runtime.withCarrierLoop fun lp => do
          withLoopbackPeer executable "duplex-interleave" failures fun peer => do
            match ← connectLoopbackSession executor lp failures rowLabel peer.port with
            | none => pure ()
            | some outboundSession => do
                let transport :=
                  TransportLeanin.H2.Outbound.sessionTransport outboundSession
                let pureSession : Http.Session.Session TransportLeanin.Error :=
                  { config := loopbackPureConfig, transport := transport }
                let control ← LoopbackBodyControl.new
                let duplexRequest : Request :=
                  { (loopbackRequest peer.port "/duplex") with
                    method := .post
                    bodySource := some (control.source) }
                let siblingRequest := loopbackRequest peer.port "/sibling"
                match ← Http.Session.Session.openDuplex pureSession duplexRequest
                    (options := {}) with
                | .error failure => do
                    fail failures
                      s!"duplex unified policy: Session.openDuplex refused stream A: {repr failure}"
                    let _ ← TransportLeanin.H2.Outbound.Session.close outboundSession
                | .ok aStream => do
                    match ← Http.Session.Session.openStreamWith pureSession siblingRequest
                        (kind := .awaitOnly) (options := {}) with
                    | .error failure => do
                        fail failures
                          s!"duplex unified policy: Session.openStreamWith .awaitOnly refused stream B: {repr failure}"
                        let _ ← TransportLeanin.H2.Outbound.Session.close outboundSession
                    | .ok bStream => do
                        match ← transport.send (loopbackRequest peer.port "/whole-response") with
                        | .error (.invalidUrl detail) =>
                            checkTrue failures
                              "duplex unified policy: sessionTransport send refuses as streams-only without a whole-response attempt"
                              s!"expected an invalidUrl detail naming the streams-only restriction, got {repr detail}"
                              ((detail.splitOn "streams only").length > 1)
                        | .error other =>
                            fail failures
                              s!"duplex unified policy: sessionTransport send expected an invalidUrl refusal, got {repr other}"
                        | .ok response =>
                            fail failures
                              s!"duplex unified policy: sessionTransport send expected an invalidUrl refusal, got .ok status {response.status.code}"
                        let mut pieces : Array ByteArray := #[]
                        match ← aStream.next? with
                        | .ok (some (.piece (.data bytes))) => do
                            checkBytes failures
                              "duplex unified policy: first next? piece is early while the source is mid-stream"
                              (utf8 "early") bytes
                            pieces := pieces.push bytes
                        | .ok other =>
                            fail failures
                              s!"duplex unified policy: first next? expected .ok (some (.piece (.data early))), got .ok {describeEvent? other}"
                        | .error failure =>
                            fail failures
                              s!"duplex unified policy: first next? failed: {repr failure}"
                        let snapshot ← control.snapshot
                        checkTrue failures
                          "duplex unified policy: first response piece arrived while the request body source was mid-stream"
                          s!"released={snapshot.released}, finished={snapshot.finished}, pulls={snapshot.pulls}"
                          (!snapshot.released && !snapshot.finished && snapshot.pulls >= 1)
                        control.release
                        let mut sawTrailers := false
                        let mut go := true
                        while go do
                          match ← aStream.next? with
                          | .ok none => go := false
                          | .ok (some (.piece (.data bytes))) =>
                              pieces := pieces.push bytes
                          | .ok (some (.piece (.trailers _))) =>
                              sawTrailers := true
                          | .ok (some (.message payload)) => do
                              fail failures
                                s!"duplex unified policy: next? delivered unexpected message {repr payload.toList}"
                              go := false
                          | .ok (some (.head response)) => do
                              fail failures
                                s!"duplex unified policy: next? delivered unexpected head status {response.status.code}"
                              go := false
                          | .ok (some (.data payload)) => do
                              fail failures
                                s!"duplex unified policy: next? delivered unexpected data {repr payload.toList}"
                              go := false
                          | .ok (some (.trailers fields)) => do
                              fail failures
                                s!"duplex unified policy: next? delivered unexpected trailers ({fields.size} fields)"
                              go := false
                          | .ok (some .end) => do
                              fail failures
                                "duplex unified policy: next? delivered unexpected end"
                              go := false
                          | .error failure => do
                              fail failures
                                s!"duplex unified policy: next? failed before the end: {repr failure}"
                              go := false
                        checkPayloads failures
                          "duplex unified policy: response pieces are early then late in wire order"
                          #[utf8 "early", utf8 "late"] pieces
                        checkTrue failures
                          "duplex unified policy: response pieces carry no trailers"
                          "expected no trailer pieces" (!sawTrailers)
                        checkLoopbackResponse failures
                          "duplex unified policy: A await returns its assembled response"
                          (← aStream.await) 200 (utf8 "earlylate")
                        checkLoopbackResponse failures
                          "duplex unified policy: B await returns its own response"
                          (← bStream.await) 200 (utf8 "ok")
                        match ← TransportLeanin.H2.Outbound.Session.close outboundSession with
                        | none =>
                            let code ← peer.waitExit
                            checkEq failures
                              "duplex unified policy: loopback peer exits 0 after validating the wire"
                              0 code
                        | some error =>
                            fail failures
                              s!"duplex unified policy: Outbound.Session.close expected none, got some {repr error}"
      catch error => fail failures s!"the scenario threw: {error}"
  failures.get

/-! ## Row `csp-loopback-subscription-unified-policy` -/

def loopbackSubscriptionUnifiedPolicyRow (executor : LoopbackExecutor)
    (peerPath? : Option String) : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)
  let rowLabel := "csp-loopback-subscription-unified-policy"
  match ← requireLoopbackPeerPath failures rowLabel peerPath? with
  | none => pure ()
  | some executable => do
      try
        LeanIn.Runtime.withCarrierLoop fun lp => do
          withLoopbackPeer executable "profile-routing" failures fun peer => do
            let ownerTid := (← IO.getTID).toNat
            match ← connectLoopbackSession executor lp failures rowLabel peer.port with
            | none => pure ()
            | some outboundSession => do
                let transport :=
                  TransportLeanin.H2.Outbound.sessionTransport outboundSession
                let pureSession : Http.Session.Session TransportLeanin.Error :=
                  { config := loopbackPureConfig, transport := transport }
                let aReg ← LoopbackRegister.new "A"
                let bReg ← LoopbackRegister.new "B"
                match ← Http.Session.Session.openSubscription pureSession
                    (loopbackRequest peer.port "/alpha") aReg.onMessage (options := {}) with
                | .error failure => do
                    fail failures
                      s!"subscription unified policy: Session.openSubscription refused A: {repr failure}"
                    let _ ← TransportLeanin.H2.Outbound.Session.close outboundSession
                | .ok aHandle => do
                    match ← Http.Session.Session.openSubscription pureSession
                        (loopbackRequest peer.port "/beta") bReg.onMessage (options := {}) with
                    | .error failure => do
                        fail failures
                          s!"subscription unified policy: Session.openSubscription refused B: {repr failure}"
                        let _ ← TransportLeanin.H2.Outbound.Session.close outboundSession
                    | .ok bHandle => do
                        aReg.awaitCount 3 lp executor
                        bReg.awaitCount 2 lp executor
                        let aDeliveries ← aReg.snapshot
                        let bDeliveries ← bReg.snapshot
                        let aPayloads := aDeliveries.map (·.payload)
                        let bPayloads := bDeliveries.map (·.payload)
                        let aTids := aDeliveries.map (·.tid)
                        let bTids := bDeliveries.map (·.tid)
                        let scriptedA : List ByteArray :=
                          [utf8 "alpha-one", utf8 "alpha-two", utf8 "alpha-three"]
                        let scriptedB : List ByteArray :=
                          [utf8 "beta-one", utf8 "beta-two"]
                        checkPayloads failures
                          "subscription unified policy: A callback holds its own stream's payloads in wire order"
                          scriptedA.toArray aPayloads.toArray
                        checkPayloads failures
                          "subscription unified policy: B callback holds its own stream's payloads in wire order"
                          scriptedB.toArray bPayloads.toArray
                        let aFromB := aPayloads.filter fun p =>
                          scriptedB.any fun q => bytesEq p q
                        let bFromA := bPayloads.filter fun p =>
                          scriptedA.any fun q => bytesEq p q
                        let allScripted := scriptedA ++ scriptedB
                        let aUnknown := aPayloads.filter fun p =>
                          !(allScripted.any fun q => bytesEq p q)
                        let bUnknown := bPayloads.filter fun p =>
                          !(allScripted.any fun q => bytesEq p q)
                        checkTrue failures
                          "subscription unified policy: no foreign or unpushed payload reaches either callback"
                          s!"A foreign={aFromB.length}, A unknown={aUnknown.length}, B foreign={bFromA.length}, B unknown={bUnknown.length}"
                          (aFromB.isEmpty && bFromA.isEmpty && aUnknown.isEmpty &&
                            bUnknown.isEmpty)
                        checkTrue failures
                          "subscription unified policy: every A callback runs off the owner thread"
                          s!"owner TID {ownerTid}, A delivery TIDs {repr aTids}"
                          (aDeliveries.all (fun d => d.tid != ownerTid) &&
                            !aDeliveries.isEmpty)
                        checkTrue failures
                          "subscription unified policy: every B callback runs off the owner thread"
                          s!"owner TID {ownerTid}, B delivery TIDs {repr bTids}"
                          (bDeliveries.all (fun d => d.tid != ownerTid) &&
                            !bDeliveries.isEmpty)
                        checkTrue failures
                          "subscription unified policy: callback registers are live with no callback exception"
                          s!"A deliveries={aDeliveries.length}, B deliveries={bDeliveries.length}"
                          (!aDeliveries.isEmpty && !bDeliveries.isEmpty)
                        checkLoopbackResponse failures
                          "subscription unified policy: A await returns its assembled response"
                          (← aHandle.await) 200
                          (utf8 "alpha-onealpha-twoalpha-three")
                        checkLoopbackResponse failures
                          "subscription unified policy: B await returns its assembled response"
                          (← bHandle.await) 200 (utf8 "beta-onebeta-two")
                        checkLoopbackPolicyOkUnit failures
                          "subscription unified policy: A complete returns .ok ()"
                          (← aHandle.complete)
                        checkLoopbackPolicyOkUnit failures
                          "subscription unified policy: B complete returns .ok ()"
                          (← bHandle.complete)
                        match ← TransportLeanin.H2.Outbound.Session.close outboundSession with
                        | none =>
                            let code ← peer.waitExit
                            checkEq failures
                              "subscription unified policy: loopback peer validates wiring and exits 0"
                              0 code
                        | some error =>
                            fail failures
                              s!"subscription unified policy: Outbound.Session.close expected none, got some {repr error}"
      catch error => fail failures s!"the scenario threw: {error}"
  failures.get

/-! ## Row `csp-loopback-owner-guard` -/

def loopbackOwnerGuardRow (executor : LoopbackExecutor)
    (peerPath? : Option String) : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)
  let rowLabel := "csp-loopback-owner-guard"
  match ← requireLoopbackPeerPath failures rowLabel peerPath? with
  | none => pure ()
  | some executable => do
      try
        let tokenA := Http.Session.OwnerToken.ofWorker 31 0
        let tokenB := Http.Session.OwnerToken.ofWorker 31 1
        let options : Http.Session.StreamOptions := { ownerGuard := .bound tokenA }
        LeanIn.Runtime.withCarrierLoop fun lp => do
          withLoopbackPeer executable "mux-single" failures fun peer => do
            let laneRef ← IO.mkRef (none : Option Http.Session.OwnerToken)
            let lane : Http.Session.OwnerLane := { current? := laneRef.get }
            let config := loopbackPureConfig (lane? := some lane)
            match ← connectLoopbackSession executor lp failures rowLabel peer.port with
            | none => pure ()
            | some outboundSession => do
                let pureSession : Http.Session.Session TransportLeanin.Error :=
                  { config := config
                    transport := TransportLeanin.H2.Outbound.sessionTransport outboundSession }
                let request := loopbackRequest peer.port "/guarded"
                laneRef.set (some tokenB)
                match ← Http.Session.Session.openStreamWith pureSession request
                    (kind := .awaitOnly) (options := options) with
                | .ok _ =>
                    fail failures
                      "owner guard: open under tokenB unexpectedly succeeded"
                | .error failure =>
                    checkEq failures "owner guard: open under tokenB refuses wrongWorker"
                      (loopbackPolicyRefusal .wrongWorker) failure
                laneRef.set (none : Option Http.Session.OwnerToken)
                match ← Http.Session.Session.openStreamWith pureSession request
                    (kind := .awaitOnly) (options := options) with
                | .ok _ =>
                    fail failures
                      "owner guard: open under unbound observation unexpectedly succeeded"
                | .error failure =>
                    checkEq failures "owner guard: open under unbound observation refuses unboundContext"
                      (loopbackPolicyRefusal .unboundContext) failure
                laneRef.set (some tokenA)
                match ← Http.Session.Session.openStreamWith pureSession request
                    (kind := .awaitOnly) (options := options) with
                | .error failure => do
                    fail failures
                      s!"owner guard: matching open refused: {repr failure}"
                    let _ ← TransportLeanin.H2.Outbound.Session.close outboundSession
                | .ok stream => do
                    match ← stream.next? with
                    | .ok none => pure ()
                    | .ok (some event) =>
                        fail failures
                          s!"owner guard: matching awaitOnly next? expected .ok none, got {describeEvent? (some event)}"
                    | .error failure =>
                        fail failures
                          s!"owner guard: matching awaitOnly next? refused: {repr failure}"
                    match ← stream.streamId? with
                    | .ok _ => pure ()
                    | .error failure =>
                        fail failures
                          s!"owner guard: matching streamId? refused: {repr failure}"
                    checkLoopbackPolicyOkUnit failures
                      "owner guard: matching awaitOnly complete returns .ok ()"
                      (← stream.complete)
                    checkLoopbackResponse failures
                      "owner guard: matching await returns 200/ok version major 2"
                      (← stream.await) 200 (utf8 "ok")
                    checkLoopbackPolicyOkUnit failures
                      "owner guard: matching cancel returns .ok ()"
                      (← stream.cancel)
                    checkLoopbackPolicyOkUnit failures
                      "owner guard: matching deadline returns .ok ()"
                      (← stream.deadline)
                    laneRef.set (some tokenB)
                    checkLoopbackPolicyFailureResult failures
                      "owner guard: wrongWorker streamId? refuses"
                      (← stream.streamId?) (loopbackPolicyRefusal .wrongWorker)
                    checkLoopbackPolicyFailureResult failures
                      "owner guard: wrongWorker next? refuses"
                      (← stream.next?) (loopbackPolicyRefusal .wrongWorker)
                    checkLoopbackPolicyFailureResult failures
                      "owner guard: wrongWorker await refuses"
                      (← stream.await) (loopbackPolicyRefusal .wrongWorker)
                    checkLoopbackPolicyFailureResult failures
                      "owner guard: wrongWorker complete refuses"
                      (← stream.complete) (loopbackPolicyRefusal .wrongWorker)
                    checkLoopbackPolicyFailureResult failures
                      "owner guard: wrongWorker cancel refuses"
                      (← stream.cancel) (loopbackPolicyRefusal .wrongWorker)
                    checkLoopbackPolicyFailureResult failures
                      "owner guard: wrongWorker deadline refuses"
                      (← stream.deadline) (loopbackPolicyRefusal .wrongWorker)
                    laneRef.set (none : Option Http.Session.OwnerToken)
                    checkLoopbackPolicyFailureResult failures
                      "owner guard: unboundContext streamId? refuses"
                      (← stream.streamId?) (loopbackPolicyRefusal .unboundContext)
                    checkLoopbackPolicyFailureResult failures
                      "owner guard: unboundContext next? refuses"
                      (← stream.next?) (loopbackPolicyRefusal .unboundContext)
                    checkLoopbackPolicyFailureResult failures
                      "owner guard: unboundContext await refuses"
                      (← stream.await) (loopbackPolicyRefusal .unboundContext)
                    checkLoopbackPolicyFailureResult failures
                      "owner guard: unboundContext complete refuses"
                      (← stream.complete) (loopbackPolicyRefusal .unboundContext)
                    checkLoopbackPolicyFailureResult failures
                      "owner guard: unboundContext cancel refuses"
                      (← stream.cancel) (loopbackPolicyRefusal .unboundContext)
                    checkLoopbackPolicyFailureResult failures
                      "owner guard: unboundContext deadline refuses"
                      (← stream.deadline) (loopbackPolicyRefusal .unboundContext)
                    laneRef.set (some tokenB)
                    match ← Http.Session.Session.openStreamWith pureSession request
                        (kind := .awaitOnly) (options := options) with
                    | .ok _ =>
                        fail failures
                          "owner guard: new open under tokenB unexpectedly succeeded"
                    | .error failure =>
                        checkEq failures
                          "owner guard: new open under tokenB refuses wrongWorker before a further request"
                          (loopbackPolicyRefusal .wrongWorker) failure
                    match ← TransportLeanin.H2.Outbound.Session.close outboundSession with
                    | none =>
                        let code ← peer.waitExit
                        checkEq failures
                          "owner guard: loopback peer exits 0 after serving exactly its single matching request"
                          0 code
                    | some error =>
                        fail failures
                          s!"owner guard: Outbound.Session.close expected none, got some {repr error}"
        LeanIn.Runtime.withCarrierLoop fun lp => do
          withLoopbackPeer executable "mux-single" failures fun peer => do
            let laneRef ← IO.mkRef (none : Option Http.Session.OwnerToken)
            let lane : Http.Session.OwnerLane := { current? := laneRef.get }
            let config := loopbackPureConfig (lane? := some lane)
            match ← connectLoopbackSession executor lp failures rowLabel peer.port with
            | none => pure ()
            | some outboundSession => do
                let pureSession : Http.Session.Session TransportLeanin.Error :=
                  { config := config
                    transport := TransportLeanin.H2.Outbound.sessionTransport outboundSession }
                let request := loopbackRequest peer.port "/restored"
                laneRef.set (some tokenB)
                match ← Http.Session.Session.openStreamWith pureSession request
                    (kind := .awaitOnly) (options := options) with
                | .ok _ =>
                    fail failures
                      "owner guard: restored-stream control open under tokenB unexpectedly succeeded"
                | .error failure =>
                    checkEq failures
                      "owner guard: restored-stream control open under tokenB refuses wrongWorker"
                      (loopbackPolicyRefusal .wrongWorker) failure
                laneRef.set (some tokenA)
                match ← Http.Session.Session.openStreamWith pureSession request
                    (kind := .awaitOnly) (options := options) with
                | .error failure => do
                    fail failures
                      s!"owner guard: restored tokenA fresh stream open refused: {repr failure}"
                    let _ ← TransportLeanin.H2.Outbound.Session.close outboundSession
                | .ok stream => do
                    checkLoopbackResponse failures
                      "owner guard: restored tokenA on a fresh stream allows its own response"
                      (← stream.await) 200 (utf8 "ok")
                    match ← TransportLeanin.H2.Outbound.Session.close outboundSession with
                    | none =>
                        let code ← peer.waitExit
                        checkEq failures
                          "owner guard: confirmed live control peer exits 0 after serving exactly its single request"
                          0 code
                    | some error =>
                        fail failures
                          s!"owner guard: live control close expected none, got some {repr error}"
      catch error => fail failures s!"the scenario threw: {error}"
  failures.get

/-! ## Row `csp-h2pool-owner-lane` -/

def h2PoolOwnerLaneRow (executor : LoopbackExecutor) : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)
  try
    LeanIn.Runtime.withCarrierLoop fun lp => do
      let instanceId := LeanIn.Sched.Executor.ownerInstanceId executor
      let ownerToken := Http.Session.OwnerToken.ofWorker instanceId 0
      checkEq failures
        "h2pool owner-lane: currentOwnerLane? on the owner thread returns the owner token"
        (some ownerToken) (← TransportLeanin.H2.currentOwnerLane? executor lp)
      let observedLane := TransportLeanin.H2.ownerLane executor lp
      checkEq failures
        "h2pool owner-lane: ownerLane.current? on the owner thread returns the owner token"
        (some ownerToken) (← observedLane.current?)
      let foreignTask ← IO.asTask (do
          let fromHelper ← TransportLeanin.H2.currentOwnerLane? executor lp
          let fromLane ← (TransportLeanin.H2.ownerLane executor lp).current?
          pure (fromHelper, fromLane)) _root_.Task.Priority.dedicated
      match ← IO.wait foreignTask with
      | .error error =>
          fail failures s!"h2pool owner-lane: foreign OS task threw: {error}"
      | .ok (foreignHelper, foreignLane) => do
          checkEq failures
            "h2pool owner-lane: currentOwnerLane? on a foreign OS task returns none"
            (none : Option Http.Session.OwnerToken) foreignHelper
          checkEq failures
            "h2pool owner-lane: ownerLane.current? on a foreign OS task returns none"
            (none : Option Http.Session.OwnerToken) foreignLane
      let hooks ← LeanIn.Runtime.Hooks.new
      let hc ← LeanIn.Runtime.HarnessClock.new
      let clock :=
        LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
      let controls ← TransportLeanin.Controls.withoutStop hooks clock
      let h2Config : TransportLeanin.Config := { clientKind := .pinned }
      let pool ← TransportLeanin.H2.h2Pool
        ({ maxIdlePerOrigin := 0 } : Http.Session.Pool.Config TransportLeanin.Error)
        h2Config executor lp (pure controls)
      match pool.config.ownerLane? with
      | none =>
          fail failures
            "h2pool owner-lane: h2Pool did not inject an ownerLane? observation when absent"
      | some injected => do
          checkEq failures
            "h2pool owner-lane: injected pool observation returns the owner-thread token"
            (some ownerToken) (← injected.current?)
          let foreignInjected ← IO.asTask injected.current? _root_.Task.Priority.dedicated
          match ← IO.wait foreignInjected with
          | .error error =>
              fail failures s!"h2pool owner-lane: foreign injected observation threw: {error}"
          | .ok observed =>
              checkEq failures
                "h2pool owner-lane: injected pool observation returns none off the loop"
                (none : Option Http.Session.OwnerToken) observed
      let transport := Http.Session.Pool.toTransport pool
      checkTrue failures
        "h2pool owner-lane: pool transport exposes openStream?"
        "Http.Session.Pool.toTransport pool has openStream? = none"
        transport.openStream?.isSome
      checkTrue failures
        "h2pool owner-lane: pool transport exposes openStreamPolicy?"
        "Http.Session.Pool.toTransport pool has openStreamPolicy? = none"
        transport.openStreamPolicy?.isSome
      let probeRequest := loopbackRequest 80 "/"
      checkLoopbackPolicyFailureResult failures
        "h2pool owner-lane: duplex refuses unsupportedKind before acquire"
        (← Http.Session.Pool.openStreamRaw pool probeRequest .duplex)
        (loopbackPolicyRefusal (.unsupportedKind .duplex))
      checkLoopbackPolicyFailureResult failures
        "h2pool owner-lane: subscription refuses unsupportedKind before acquire"
        (← Http.Session.Pool.openStreamRaw pool probeRequest .subscription)
        (loopbackPolicyRefusal (.unsupportedKind .subscription))
      checkConnectionState failures
        "h2pool owner-lane: unsupported-kind refusals open no connection"
        none (← Http.Session.Pool.connectionState? pool probeRequest)
      let customToken := Http.Session.OwnerToken.ofWorker (instanceId + 1) 5
      let customLane : Http.Session.OwnerLane := { current? := pure (some customToken) }
      let customPool ← TransportLeanin.H2.h2Pool
        ({ maxIdlePerOrigin := 0, ownerLane? := some customLane } :
          Http.Session.Pool.Config TransportLeanin.Error)
        h2Config executor lp (pure controls)
      match customPool.config.ownerLane? with
      | none =>
          fail failures
            "h2pool owner-lane: h2Pool dropped an explicit custom ownerLane?"
      | some preserved => do
          checkEq failures
            "h2pool owner-lane: explicit custom OwnerLane is preserved unchanged"
            (some customToken) (← preserved.current?)
  catch error => fail failures s!"the scenario threw: {error}"
  failures.get

/-! ## Subscription delivery fixtures -/

/-- One scripted `next?` call sequence that serves explicit outcomes before reporting `.ok none`,
counting each raw `next?` call on the fixture's own counter. -/
def scriptedSubscriptionNext (rc : RawCounters) (index : IO.Ref Nat)
    (steps : Array (Except (Http.Session.StreamPolicyFailure FixtureError)
      (Option Http.Session.StreamEvent))) :
    IO (Except (Http.Session.StreamPolicyFailure FixtureError)
      (Option Http.Session.StreamEvent)) := do
  rc.nextCalls.modify (· + 1)
  let i ← index.get
  index.set (i + 1)
  match steps[i]? with
  | some result => pure result
  | none => pure (.ok none)

/-! ## Row `csp-subscription-delivery-failure` -/

def subscriptionDeliveryFailureRow : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)
  let req := requestOf guardRequestUrl
  let callbackLog ← IO.mkRef (#[] : Array ByteArray)

  -- Normal delivery still returns the response and completes with .ok ().
  let liveHooks ← Hooks.new
  let liveRc ← RawCounters.new
  let liveIndex ← IO.mkRef (0 : Nat)
  let liveRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw liveRc (.ok (some 5))
        (.ok (responseOf 200 (utf8 "live-body")))
        none (some (.ok ()))) with
      next? := some (scriptedSubscriptionNext liveRc liveIndex #[
        .ok (some (.message (utf8 "m1"))),
        .ok (some (.message (utf8 "m2"))),
        .ok none]) }
  let liveTransport := makeTransport liveHooks (some fun _ _ => pure (.ok liveRaw))
  let liveSession := sessionOf liveHooks liveTransport (makeConfig liveHooks)
  let liveDone ← (IO.Promise.new : IO (IO.Promise Unit))
  match ← Http.Session.Session.openSubscription liveSession req (fun payload => do
      callbackLog.modify (·.push payload)
      if bytesEq payload (utf8 "m2") then
        IO.Promise.resolve () liveDone) (options := {}) with
  | .error failure => fail failures s!"subscription live control: open refused: {repr failure}"
  | .ok handle => do
      let _ ← IO.wait liveDone.result?
      checkPayloads failures
        "subscription live control: ordered messages delivered"
        #[utf8 "m1", utf8 "m2"] (← callbackLog.get)
      checkResponseResult failures
        "subscription live control: await returns response"
        (← handle.await) 200 (utf8 "live-body")
      checkOkUnit failures
        "subscription live control: complete returns ok" (← handle.complete)
      checkEq failures
        "subscription live control: no best-effort cancel" 0
        (← liveRc.cancelCalls.get)
  let knownPositiveCallbacks ← callbackLog.get

  -- Callback throw after a first message records one typed failure over a raw success response,
  -- stops delivery, cancels the raw stream best-effort, and is reported by await and complete.
  let throwHooks ← Hooks.new
  let throwRc ← RawCounters.new
  let throwIndex ← IO.mkRef (0 : Nat)
  let callbackError : IO.Error := IO.userError "subscription delivery boom"
  let afterError : IO.Error := IO.userError "subscription later callback boom"
  let throwRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw throwRc (.ok (some 1))
        (.ok (responseOf 200 (utf8 "throw-response")))
        none (some (.ok ()))) with
      next? := some (scriptedSubscriptionNext throwRc throwIndex #[
        .ok (some (.message (utf8 "first"))),
        .ok (some (.message (utf8 "boom"))),
        .ok (some (.message (utf8 "after"))),
        .ok none]) }
  let throwTransport := makeTransport throwHooks (some fun _ _ => pure (.ok throwRaw))
  let throwSession := sessionOf throwHooks throwTransport (makeConfig throwHooks)
  let throwDelivered ← IO.mkRef (#[] : Array ByteArray)
  let threw ← (IO.Promise.new : IO (IO.Promise Unit))
  match ← Http.Session.Session.openSubscription throwSession req (fun payload => do
      throwDelivered.modify (·.push payload)
      if bytesEq payload (utf8 "boom") then do
        IO.Promise.resolve () threw
        throw callbackError
      if bytesEq payload (utf8 "after") then
        throw afterError
      pure ()) (options := {}) with
  | .error failure => fail failures s!"subscription failure: open refused: {repr failure}"
  | .ok handle => do
      let _ ← IO.wait threw.result?
      checkFailureResult failures
        "subscription failure: await reports typed delivery failure"
        (← handle.await) (.deliveryFailed (toString callbackError))
      checkPayloads failures
        "subscription failure: messages delivered before worker stop"
        #[utf8 "first", utf8 "boom"] (← throwDelivered.get)
      checkEq failures
        "subscription failure: next? stops after callback throw" 2
        (← throwRc.nextCalls.get)
      checkEq failures
        "subscription failure: best-effort raw cancel" 1
        (← throwRc.cancelCalls.get)
      checkFailureResult failures
        "subscription failure: complete reports recorded failure"
        (← handle.complete) (.deliveryFailed (toString callbackError))
      checkOkUnit failures
        "subscription failure: cancel usable after failure" (← handle.cancel)
      checkEq failures
        "subscription failure: explicit cancel forwarded" 2
        (← throwRc.cancelCalls.get)

  -- A raw next? owner refusal is reported unchanged by await, with no callback.
  let refusalHooks ← Hooks.new
  let refusalRc ← RawCounters.new
  let refusalIndex ← IO.mkRef (0 : Nat)
  let refusalRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw refusalRc (.ok (some 2))
        (.ok (responseOf 200 (utf8 "refusal-response")))
        none (some (.ok ()))) with
      next? := some (scriptedSubscriptionNext refusalRc refusalIndex #[
        .error (.refusal .wrongWorker),
        .ok none]) }
  let refusalTransport := makeTransport refusalHooks (some fun _ _ => pure (.ok refusalRaw))
  let refusalSession := sessionOf refusalHooks refusalTransport (makeConfig refusalHooks)
  let refusalCallbacksBefore ← callbackLog.get
  checkPayloads failures
    "subscription refusal: callback log baseline is known-positive"
    knownPositiveCallbacks refusalCallbacksBefore
  match ← Http.Session.Session.openSubscription refusalSession req
      (fun payload => callbackLog.modify (·.push payload)) (options := {}) with
  | .error failure => fail failures s!"subscription refusal: open refused: {repr failure}"
  | .ok handle => do
      checkFailureResult failures
        "subscription refusal: await preserves raw wrongWorker refusal"
        (← handle.await) (.refusal .wrongWorker)
      checkPayloads failures
        "subscription refusal: callback log unchanged by next? failure"
        knownPositiveCallbacks (← callbackLog.get)

  -- A raw next? transport failure is reported unchanged by await, with no callback.
  let transportHooks ← Hooks.new
  let transportRc ← RawCounters.new
  let transportIndex ← IO.mkRef (0 : Nat)
  let transportFailure := FixtureError.permanent "subscription stream transport lost"
  let transportRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw transportRc (.ok (some 3))
        (.ok (responseOf 200 (utf8 "transport-response")))
        none (some (.ok ()))) with
      next? := some (scriptedSubscriptionNext transportRc transportIndex #[
        .error (.stream (.transport transportFailure)),
        .ok none]) }
  let transport := makeTransport transportHooks (some fun _ _ => pure (.ok transportRaw))
  let transportSession := sessionOf transportHooks transport (makeConfig transportHooks)
  let transportCallbacksBefore ← callbackLog.get
  checkPayloads failures
    "subscription transport failure: callback log baseline is known-positive"
    knownPositiveCallbacks transportCallbacksBefore
  match ← Http.Session.Session.openSubscription transportSession req
      (fun payload => callbackLog.modify (·.push payload)) (options := {}) with
  | .error failure => fail failures s!"subscription transport failure: open refused: {repr failure}"
  | .ok handle => do
      checkFailureResult failures
        "subscription transport failure: await preserves raw transport failure"
        (← handle.await) (.stream (.transport transportFailure))
      checkPayloads failures
        "subscription transport failure: callback log unchanged by next? failure"
        knownPositiveCallbacks (← callbackLog.get)

  -- A later callback throw does not replace the first recorded failure, and the worker stops.
  let firstHooks ← Hooks.new
  let firstRc ← RawCounters.new
  let firstIndex ← IO.mkRef (0 : Nat)
  let firstError : IO.Error := IO.userError "first subscription boom"
  let laterError : IO.Error := IO.userError "later subscription boom"
  let firstRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw firstRc (.ok (some 4))
        (.ok (responseOf 200 (utf8 "first-response")))
        none (some (.ok ()))) with
      next? := some (scriptedSubscriptionNext firstRc firstIndex #[
        .ok (some (.message (utf8 "boom-one"))),
        .ok (some (.message (utf8 "boom-two"))),
        .ok none]) }
  let firstTransport := makeTransport firstHooks (some fun _ _ => pure (.ok firstRaw))
  let firstSession := sessionOf firstHooks firstTransport (makeConfig firstHooks)
  let firstDelivered ← IO.mkRef (#[] : Array ByteArray)
  match ← Http.Session.Session.openSubscription firstSession req (fun payload => do
      firstDelivered.modify (·.push payload)
      if bytesEq payload (utf8 "boom-one") then
        throw firstError
      else
        throw laterError) (options := {}) with
  | .error failure => fail failures s!"subscription first failure: open refused: {repr failure}"
  | .ok handle => do
      checkFailureResult failures
        "subscription first failure: await preserves first recorded failure"
        (← handle.await) (.deliveryFailed (toString firstError))
      checkPayloads failures
        "subscription first failure: worker stops on first throw"
        #[utf8 "boom-one"] (← firstDelivered.get)
      checkEq failures
        "subscription first failure: one next? call" 1
        (← firstRc.nextCalls.get)

  -- A subscription raw without next? records the typed unsupportedKind refusal, reported by
  -- await and complete with one best-effort cancel and no callback.
  let missingHooks ← Hooks.new
  let missingRc ← RawCounters.new
  let missingRaw := makeRaw missingRc (.ok (some 6))
    (.ok (responseOf 200 (utf8 "missing-next-response")))
    none (some (.ok ()))
  let missingTransport := makeTransport missingHooks
    (some fun _ _ => pure (.ok missingRaw))
  let missingSession := sessionOf missingHooks missingTransport (makeConfig missingHooks)
  let missingCallbacksBefore ← callbackLog.get
  checkPayloads failures
    "subscription missing next?: callback log baseline is known-positive"
    knownPositiveCallbacks missingCallbacksBefore
  match ← Http.Session.Session.openSubscription missingSession req
      (fun payload => callbackLog.modify (·.push payload)) (options := {}) with
  | .error failure => fail failures s!"subscription missing next?: open refused: {repr failure}"
  | .ok handle => do
      checkFailureResult failures
        "subscription missing next?: await reports unsupportedKind refusal"
        (← handle.await) (.refusal (.unsupportedKind .subscription))
      checkPayloads failures
        "subscription missing next?: callback log unchanged without next?"
        knownPositiveCallbacks (← callbackLog.get)
      checkEq failures
        "subscription missing next?: one best-effort cancel" 1
        (← missingRc.cancelCalls.get)
      checkFailureResult failures
        "subscription missing next?: complete reports unsupportedKind refusal"
        (← handle.complete) (.refusal (.unsupportedKind .subscription))
      checkPayloads failures
        "subscription missing next?: callback log unchanged by complete"
        knownPositiveCallbacks (← callbackLog.get)

  -- A thrown raw next? is converted into a typed delivery failure, with one best-effort cancel
  -- from the inner failure path rather than only the worker catch, and the raw next? is unread.
  let thrownHooks ← Hooks.new
  let thrownRc ← RawCounters.new
  let thrownNext : IO.Error := IO.userError "subscription raw next? boom"
  let thrownToken := Http.Session.OwnerToken.ofWorker 11 1
  let thrownEntered ← (IO.Promise.new : IO (IO.Promise Unit))
  let thrownRelease ← (IO.Promise.new : IO (IO.Promise Unit))
  let thrownLaneCalls ← IO.mkRef (0 : Nat)
  let thrownLane : Http.Session.OwnerLane :=
    { current? := do
        let n ← thrownLaneCalls.modifyGet fun n => (n, n + 1)
        if n == 1 then do
          IO.Promise.resolve () thrownEntered
          let _ ← IO.wait thrownRelease.result?
          throw thrownNext
        else
          pure (some thrownToken) }
  let thrownRaw := makeRaw thrownRc (.ok (some 7))
    (.ok (responseOf 200 (utf8 "thrown-next-response")))
    (some (.ok none)) (some (.ok ()))
  let thrownTransport := makeTransport thrownHooks (some fun _ _ => pure (.ok thrownRaw))
  let thrownSession := sessionOf thrownHooks thrownTransport
    (makeConfig thrownHooks (lane? := some thrownLane))
  let thrownOptions : Http.Session.StreamOptions := { ownerGuard := .bound thrownToken }
  let thrownCallbacksBefore ← callbackLog.get
  checkPayloads failures
    "subscription thrown next?: callback log baseline is known-positive"
    knownPositiveCallbacks thrownCallbacksBefore
  match ← Http.Session.Session.openSubscription thrownSession req
      (fun payload => callbackLog.modify (·.push payload)) (options := thrownOptions) with
  | .error failure => fail failures s!"subscription thrown next?: open refused: {repr failure}"
  | .ok handle => do
      let _ ← IO.wait thrownEntered.result?
      IO.Promise.resolve () thrownRelease
      checkFailureResult failures
        "subscription thrown next?: await reports converted delivery failure"
        (← handle.await) (.deliveryFailed (toString thrownNext))
      checkEq failures
        "subscription thrown next?: inner best-effort cancel" 1
        (← thrownRc.cancelCalls.get)
      checkEq failures
        "subscription thrown next?: raw next? never called" 0
        (← thrownRc.nextCalls.get)
      checkPayloads failures
        "subscription thrown next?: callback log unchanged by await"
        knownPositiveCallbacks (← callbackLog.get)
      checkFailureResult failures
        "subscription thrown next?: complete reports recorded failure"
        (← handle.complete) (.deliveryFailed (toString thrownNext))
      checkPayloads failures
        "subscription thrown next?: callback log unchanged by complete"
        knownPositiveCallbacks (← callbackLog.get)

  -- A typed cancellation failure does not replace the primary raw next? stream failure.
  let typedCancelHooks ← Hooks.new
  let typedCancelRc ← RawCounters.new
  let primaryFailure := FixtureError.permanent "subscription primary stream failure"
  let cancelFailure := FixtureError.permanent "subscription cancellation refused"
  let typedCancelRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw typedCancelRc (.ok (some 8))
        (.ok (responseOf 200 (utf8 "typed-cancel-response")))
        none (some (.ok ()))) with
      next? := some do
        typedCancelRc.nextCalls.modify (· + 1)
        pure (.error (.stream (.transport primaryFailure)))
      cancel := do
        typedCancelRc.cancelCalls.modify (· + 1)
        pure (.error (.stream (.transport cancelFailure))) }
  let typedCancelTransport := makeTransport typedCancelHooks
    (some fun _ _ => pure (.ok typedCancelRaw))
  let typedCancelSession := sessionOf typedCancelHooks typedCancelTransport
    (makeConfig typedCancelHooks)
  let typedCancelCallbacksBefore ← callbackLog.get
  checkPayloads failures
    "subscription typed cancel failure: callback log baseline is known-positive"
    knownPositiveCallbacks typedCancelCallbacksBefore
  match ← Http.Session.Session.openSubscription typedCancelSession req
      (fun payload => callbackLog.modify (·.push payload)) (options := {}) with
  | .error failure => fail failures s!"subscription typed cancel failure: open refused: {repr failure}"
  | .ok handle => do
      checkFailureResult failures
        "subscription typed cancel failure: await preserves primary stream failure"
        (← handle.await) (.stream (.transport primaryFailure))
      checkEq failures
        "subscription typed cancel failure: one best-effort cancel" 1
        (← typedCancelRc.cancelCalls.get)
      checkEq failures
        "subscription typed cancel failure: one raw next? call" 1
        (← typedCancelRc.nextCalls.get)
      checkPayloads failures
        "subscription typed cancel failure: callback log unchanged"
        knownPositiveCallbacks (← callbackLog.get)

  -- A thrown cancellation failure does not replace the primary raw next? stream failure.
  let thrownCancelHooks ← Hooks.new
  let thrownCancelRc ← RawCounters.new
  let primaryFailure2 := FixtureError.permanent "subscription primary stream failure two"
  let cancelThrown : IO.Error := IO.userError "subscription raw cancel boom"
  let thrownCancelRaw : Http.Session.RawStream FixtureError :=
    { (makeRaw thrownCancelRc (.ok (some 9))
        (.ok (responseOf 200 (utf8 "thrown-cancel-response")))
        none (some (.ok ()))) with
      next? := some do
        thrownCancelRc.nextCalls.modify (· + 1)
        pure (.error (.stream (.transport primaryFailure2)))
      cancel := do
        thrownCancelRc.cancelCalls.modify (· + 1)
        throw cancelThrown }
  let thrownCancelTransport := makeTransport thrownCancelHooks
    (some fun _ _ => pure (.ok thrownCancelRaw))
  let thrownCancelSession := sessionOf thrownCancelHooks thrownCancelTransport
    (makeConfig thrownCancelHooks)
  let thrownCancelCallbacksBefore ← callbackLog.get
  checkPayloads failures
    "subscription thrown cancel failure: callback log baseline is known-positive"
    knownPositiveCallbacks thrownCancelCallbacksBefore
  match ← Http.Session.Session.openSubscription thrownCancelSession req
      (fun payload => callbackLog.modify (·.push payload)) (options := {}) with
  | .error failure => fail failures s!"subscription thrown cancel failure: open refused: {repr failure}"
  | .ok handle => do
      checkFailureResult failures
        "subscription thrown cancel failure: await preserves primary stream failure"
        (← handle.await) (.stream (.transport primaryFailure2))
      checkEq failures
        "subscription thrown cancel failure: one best-effort cancel" 1
        (← thrownCancelRc.cancelCalls.get)
      checkEq failures
        "subscription thrown cancel failure: one raw next? call" 1
        (← thrownCancelRc.nextCalls.get)
      checkPayloads failures
        "subscription thrown cancel failure: callback log unchanged"
        knownPositiveCallbacks (← callbackLog.get)

  failures.get

/-! ## Row `csp-pool-closure-drain` -/

def poolClosureDrainRow : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)

  -- Graceful end with an active stream marks closing, keeps the connection open while the active
  -- stream drains, queues a new request pending, then closes once and re-admits the queued request
  -- on one lazily opened replacement after the close.
  let gracefulEvents ← PoolEvents.new
  let gracefulNext ← IO.mkRef (0 : Nat)
  let gracefulClock ← IO.mkRef (0 : Nat)
  let gracefulEnding : Nat → IO (Option (Http.Session.Pool.ConnectionEnd FixtureError)) :=
    fun connection => do
      if connection == 1 then pure (some (.graceful)) else pure none
  let gracefulMux := makeMultiplex gracefulEvents (fun _ => pure none) fun connection request =>
    pure (.ok (fixedHandle
      (responseOf 200 (utf8 s!"{connection}:{request.url.path}"))
      (some (if connection == 1 then (1 : UInt32) else 3))))
  let gracefulCarrier := makePoolCarrier gracefulEvents gracefulNext
    (multiplex? := some gracefulMux)
    (graceful? := some fun _ => pure none)
    (ending? := some gracefulEnding)
  let gracefulPool ← Http.Session.Pool.new
    (makePoolConfig gracefulClock (maxConcurrentStreamsPerOrigin := some 1)) gracefulCarrier
  let gracefulReqA : Request := requestOf
    { scheme := "http", host := "drain.example", path := "/a" }
  let gracefulReqB : Request := requestOf
    { scheme := "http", host := "drain.example", path := "/b" }
  match ← expectRawOk failures "graceful drain: open A"
      (← Http.Session.Pool.openStreamRaw gracefulPool gracefulReqA .awaitOnly) with
  | none => pure ()
  | some rawA => do
      checkOkStreamId failures "graceful drain: A allocated id" (some 1)
        (← rawA.streamId?)
      checkConnectionState failures "graceful drain: connection active" (some .active)
        (← Http.Session.Pool.connectionState? gracefulPool gracefulReqA)
      match ← expectRawOk failures "graceful drain: open B while A active"
          (← Http.Session.Pool.openStreamRaw gracefulPool gracefulReqB .awaitOnly) with
      | none => pure ()
      | some rawB => do
          checkOkStreamId failures "graceful drain: B pending has no stream id" none
            (← rawB.streamId?)
          checkConnectionState failures "graceful drain: closing while A active" (some .closing)
            (← Http.Session.Pool.connectionState? gracefulPool gracefulReqA)
          checkEq failures "graceful drain: no graceful close while A active" #[]
            (← gracefulEvents.gracefulCloseCalls.get)
          checkEq failures "graceful drain: no plain close while A active" #[]
            (← gracefulEvents.closeCalls.get)
          checkEq failures "graceful drain: events while closing"
            #["acquire:1", "openStream:1:/a", "connectionEnd:1:graceful"]
            (← gracefulEvents.events.get)
          checkEq failures "graceful drain: one connection acquired" 1
            (← gracefulEvents.acquires.get)
          checkEq failures "graceful drain: one live connection" 1
            (← gracefulEvents.maxLive.get)
          checkResponseResult failures "graceful drain: A own response"
            (← rawA.await) 200 (utf8 "1:/a")
          checkEq failures "graceful drain: close before acquisition and B open"
            #["acquire:1", "openStream:1:/a", "connectionEnd:1:graceful",
              "closeGracefully:1", "acquire:2", "openStream:2:/b"]
            (← gracefulEvents.events.get)
          checkOkStreamId failures "graceful drain: B admitted on replacement" (some 3)
            (← rawB.streamId?)
          checkEq failures "graceful drain: graceful close once" #[1]
            (← gracefulEvents.gracefulCloseCalls.get)
          checkEq failures "graceful drain: acquired ids" #[1, 2]
            (← gracefulEvents.acquiredIds.get)
          checkEq failures "graceful drain: no extra acquire" 2
            (← gracefulEvents.acquires.get)
          checkEq failures "graceful drain: one live at a time" 1
            (← gracefulEvents.maxLive.get)
          checkResponseResult failures "graceful drain: B own response"
            (← rawB.await) 200 (utf8 "2:/b")
          checkEq failures "graceful drain: final events"
            #["acquire:1", "openStream:1:/a", "connectionEnd:1:graceful",
              "closeGracefully:1", "acquire:2", "openStream:2:/b",
              "connectionEnd:2:none", "close:2"]
            (← gracefulEvents.events.get)
          checkEq failures "graceful drain: plain close only replacement" #[2]
            (← gracefulEvents.closeCalls.get)
          checkConnectionState failures "graceful drain: no entry after B completes" none
            (← Http.Session.Pool.connectionState? gracefulPool gracefulReqA)

  -- Sweep racing a new request: the idle connection is selected and its graceful close is held;
  -- a request issued while the close is in flight queues on the closing entry; after release the
  -- old connection is closed once and the request is transferred to one lazily opened replacement;
  -- a later sweep closes that idle replacement and a request after the closed transition opens
  -- lazily once.
  let sweepEvents ← PoolEvents.new
  let sweepNext ← IO.mkRef (0 : Nat)
  let sweepClock ← IO.mkRef (0 : Nat)
  let closeEntered ← (IO.Promise.new : IO (IO.Promise Unit))
  let releaseClose ← (IO.Promise.new : IO (IO.Promise Unit))
  let gateClose ← IO.mkRef true
  let sweepMux := makeMultiplex sweepEvents (fun _ => pure none) fun connection request =>
    pure (.ok (fixedHandle
      (responseOf 200 (utf8 s!"{connection}:{request.url.path}"))
      (some (if connection == 1 then (1 : UInt32) else if connection == 2 then 3 else 5))))
  let sweepCarrier := makePoolCarrier sweepEvents sweepNext
    (multiplex? := some sweepMux)
    (graceful? := some fun _ => do
      let shouldGate ← gateClose.modifyGet fun active => (active, false)
      if shouldGate then do
        IO.Promise.resolve () closeEntered
        let _ ← IO.wait releaseClose.result?
        pure none
      else pure none)
  let sweepPool ← Http.Session.Pool.new
    (makePoolConfig sweepClock (muxIdleTtlMs := 100)
      (maxConcurrentStreamsPerOrigin := some 1)) sweepCarrier
  let sweepReqA : Request := requestOf
    { scheme := "http", host := "sweep.example", path := "/a" }
  let sweepReqB : Request := requestOf
    { scheme := "http", host := "sweep.example", path := "/b" }
  let sweepReqC : Request := requestOf
    { scheme := "http", host := "sweep.example", path := "/c" }
  match ← expectRawOk failures "sweep race: open A"
      (← Http.Session.Pool.openStreamRaw sweepPool sweepReqA .awaitOnly) with
  | none => pure ()
  | some rawA => do
      checkOkStreamId failures "sweep race: A allocated id" (some 1)
        (← rawA.streamId?)
      checkResponseResult failures "sweep race: A own response"
        (← rawA.await) 200 (utf8 "1:/a")
      checkConnectionState failures "sweep race: idle after A" (some .idle)
        (← Http.Session.Pool.connectionState? sweepPool sweepReqA)
      checkEq failures "sweep race: events after A"
        #["acquire:1", "openStream:1:/a"] (← sweepEvents.events.get)
      sweepClock.set 100
      let sweepTask ← IO.asTask (Http.Session.Pool.sweep sweepPool)
      let _ ← IO.wait closeEntered.result?
      checkEq failures "sweep race: close in flight events"
        #["acquire:1", "openStream:1:/a", "closeGracefully:1"]
        (← sweepEvents.events.get)
      checkEq failures "sweep race: graceful close selected" #[1]
        (← sweepEvents.gracefulCloseCalls.get)
      match ← expectRawOk failures "sweep race: open B while close in flight"
          (← Http.Session.Pool.openStreamRaw sweepPool sweepReqB .awaitOnly) with
      | none => pure ()
      | some rawB => do
          checkOkStreamId failures "sweep race: B pending has no stream id" none
            (← rawB.streamId?)
          checkEq failures "sweep race: zero acquires while close blocked" 1
            (← sweepEvents.acquires.get)
          checkEq failures "sweep race: no acquire event while close blocked"
            #["acquire:1", "openStream:1:/a", "closeGracefully:1"]
            (← sweepEvents.events.get)
          IO.Promise.resolve () releaseClose
          match ← IO.wait sweepTask with
          | .error error => fail failures s!"sweep race: sweep task threw: {error}"
          | .ok () => pure ()
          checkEq failures "sweep race: close before replacement acquire and B open"
            #["acquire:1", "openStream:1:/a", "closeGracefully:1",
              "acquire:2", "openStream:2:/b"]
            (← sweepEvents.events.get)
          checkEq failures "sweep race: old close once" #[1]
            (← sweepEvents.gracefulCloseCalls.get)
          checkEq failures "sweep race: acquired ids" #[1, 2]
            (← sweepEvents.acquiredIds.get)
          checkEq failures "sweep race: two acquires" 2
            (← sweepEvents.acquires.get)
          checkEq failures "sweep race: one live at a time" 1
            (← sweepEvents.maxLive.get)
          checkOkStreamId failures "sweep race: B admitted on replacement" (some 3)
            (← rawB.streamId?)
          checkResponseResult failures "sweep race: B own response"
            (← rawB.await) 200 (utf8 "2:/b")
          checkConnectionState failures "sweep race: replacement idle after B" (some .idle)
            (← Http.Session.Pool.connectionState? sweepPool sweepReqA)
          sweepClock.set 200
          Http.Session.Pool.sweep sweepPool
          checkEq failures "sweep race: second idle close" #[1, 2]
            (← sweepEvents.gracefulCloseCalls.get)
          checkConnectionState failures "sweep race: closed after idle sweep" (some .closed)
            (← Http.Session.Pool.connectionState? sweepPool sweepReqA)
          checkEq failures "sweep race: no acquire during idle sweep" 2
            (← sweepEvents.acquires.get)
          match ← expectRawOk failures "sweep race: later request after closed"
              (← Http.Session.Pool.openStreamRaw sweepPool sweepReqC .awaitOnly) with
          | none => pure ()
          | some rawC => do
              checkEq failures "sweep race: later request acquires one" 3
                (← sweepEvents.acquires.get)
              checkEq failures "sweep race: acquired ids after later request" #[1, 2, 3]
                (← sweepEvents.acquiredIds.get)
              checkOkStreamId failures "sweep race: later request admitted" (some 5)
                (← rawC.streamId?)
              checkResponseResult failures "sweep race: later request response"
                (← rawC.await) 200 (utf8 "3:/c")
              checkEq failures "sweep race: final events"
                #["acquire:1", "openStream:1:/a", "closeGracefully:1",
                  "acquire:2", "openStream:2:/b", "closeGracefully:2",
                  "acquire:3", "openStream:3:/c"]
                (← sweepEvents.events.get)
              checkEq failures "sweep race: max live connection one" 1
                (← sweepEvents.maxLive.get)

  -- Transport loss racing a new request: the active stream's release observes the loss and holds
  -- its plain close; a request joining the closing queue while the close is blocked is retired
  -- with the typed transport failure after release, a pre-admission cancel stays usable without
  -- replacing that failure, no acquire happens during the loss close, and a later request after
  -- the closed transition opens one replacement lazily.
  let lossEvents ← PoolEvents.new
  let lossNext ← IO.mkRef (0 : Nat)
  let lossClock ← IO.mkRef (0 : Nat)
  let lossEntered ← (IO.Promise.new : IO (IO.Promise Unit))
  let releaseLoss ← (IO.Promise.new : IO (IO.Promise Unit))
  let lossGate ← IO.mkRef true
  let lossError := FixtureError.permanent "closure transport lost"
  let expectedLossEvent := s!"connectionEnd:1:transportLost:{repr lossError}"
  let lossEnding : Nat → IO (Option (Http.Session.Pool.ConnectionEnd FixtureError)) :=
    fun connection => do
      if connection == 1 then pure (some (.transportLost lossError)) else pure none
  let lossMux := makeMultiplex lossEvents (fun _ => pure none) fun connection request =>
    pure (.ok (fixedHandle
      (responseOf 200 (utf8 s!"{connection}:{request.url.path}"))
      (some (if connection == 1 then (1 : UInt32) else 3))))
  let lossCarrier := makePoolCarrier lossEvents lossNext
    (multiplex? := some lossMux)
    (ending? := some lossEnding)
    (closeHook? := some fun _ => do
      let shouldGate ← lossGate.modifyGet fun active => (active, false)
      if shouldGate then do
        IO.Promise.resolve () lossEntered
        let _ ← IO.wait releaseLoss.result?
        pure ()
      else pure ())
  let lossPool ← Http.Session.Pool.new
    (makePoolConfig lossClock (maxConcurrentStreamsPerOrigin := some 1)) lossCarrier
  let lossReqA : Request := requestOf
    { scheme := "http", host := "closure-loss.example", path := "/a" }
  let lossReqB : Request := requestOf
    { scheme := "http", host := "closure-loss.example", path := "/b" }
  let lossReqC : Request := requestOf
    { scheme := "http", host := "closure-loss.example", path := "/c" }
  match ← expectRawOk failures "loss race: open A"
      (← Http.Session.Pool.openStreamRaw lossPool lossReqA .awaitOnly) with
  | none => pure ()
  | some rawA => do
      checkOkStreamId failures "loss race: A allocated id" (some 1)
        (← rawA.streamId?)
      let aTask ← IO.asTask rawA.await
      let _ ← IO.wait lossEntered.result?
      checkEq failures "loss race: close in flight events"
        #["acquire:1", "openStream:1:/a", expectedLossEvent, "close:1"]
        (← lossEvents.events.get)
      checkEq failures "loss race: no acquire during loss close" 1
        (← lossEvents.acquires.get)
      match ← expectRawOk failures "loss race: open B during loss close"
          (← Http.Session.Pool.openStreamRaw lossPool lossReqB .awaitOnly) with
      | none => pure ()
      | some rawB => do
          checkOkStreamId failures "loss race: B pending has no stream id" none
            (← rawB.streamId?)
          checkEq failures "loss race: still one acquire while close blocked" 1
            (← lossEvents.acquires.get)
          IO.Promise.resolve () releaseLoss
          match ← IO.wait aTask with
          | .error error => fail failures s!"loss race: A await task threw: {error}"
          | .ok result =>
              checkResponseResult failures "loss race: A own response" result
                200 (utf8 "1:/a")
          checkEq failures "loss race: still one acquire after close" 1
            (← lossEvents.acquires.get)
          checkConnectionState failures "loss race: closed after loss" (some .closed)
            (← Http.Session.Pool.connectionState? lossPool lossReqA)
          checkOkUnit failures "loss race: pre-admission cancel returns ok"
            (← rawB.cancel)
          checkFailureResult failures "loss race: B retires with typed transport failure"
            (← rawB.await) (.stream (.transport lossError))
          checkEq failures "loss race: no acquire after B retires" 1
            (← lossEvents.acquires.get)
          match ← expectRawOk failures "loss race: later request after closed"
              (← Http.Session.Pool.openStreamRaw lossPool lossReqC .awaitOnly) with
          | none => pure ()
          | some rawC => do
              checkEq failures "loss race: later request acquires one" 2
                (← lossEvents.acquires.get)
              checkEq failures "loss race: acquired ids" #[1, 2]
                (← lossEvents.acquiredIds.get)
              checkOkStreamId failures "loss race: later request admitted" (some 3)
                (← rawC.streamId?)
              checkResponseResult failures "loss race: later request response"
                (← rawC.await) 200 (utf8 "2:/c")
              checkEq failures "loss race: final events"
                #["acquire:1", "openStream:1:/a", expectedLossEvent, "close:1",
                  "acquire:2", "openStream:2:/c", "connectionEnd:2:none", "close:2"]
                (← lossEvents.events.get)
              checkEq failures "loss race: plain closes" #[1, 2]
                (← lossEvents.closeCalls.get)
              checkEq failures "loss race: max live connection one" 1
                (← lossEvents.maxLive.get)
              checkConnectionState failures "loss race: no entry after later completes" none
                (← Http.Session.Pool.connectionState? lossPool lossReqA)

  failures.get

/-! ## Row `csp-unified-streaming-policy` -/

def streamingPolicyRow : IO (Array String) := do
  let failures ← IO.mkRef (#[] : Array String)
  let req := requestOf originDuplexUrl
  let head : Http.StreamResponse :=
    { status := { code := 200 }
      headers := #[Header.ofValid "content-type" "text/event-stream" (by decide),
        Header.ofValid "x-stream-id" "policy-stream" (by decide)] }
  let trailerFields : Array Header := #[Header.ofValid "x-tail" "done" (by decide)]
  let assembled : Response :=
    { status := { code := 200 }
      headers := head.headers
      body := utf8 "abcd"
      trailers := trailerFields }

  -- Ordered head/data/trailers/end pass-through, terminal response with trailers, and
  -- streaming complete that does not consult the raw complete? operation.
  let hooks ← Hooks.new
  let rc ← RawCounters.new
  let index ← IO.mkRef (0 : Nat)
  let events : Array Http.Session.StreamEvent := #[
    .head head, .data (utf8 "ab"), .data (utf8 "cd"), .trailers trailerFields, .end]
  let raw := makeScriptedRaw rc (.ok (some 7)) (.ok assembled)
    (some (scriptedNext rc index events)) (some (.ok ()))
  let opens ← IO.mkRef (0 : Nat)
  let transport := makeTransport hooks (some fun _ _ => do
    opens.modify (· + 1)
    pure (.ok raw))
  let session := sessionOf hooks transport (makeConfig hooks)
  match ← Http.Session.Session.openStreamWith session req
      (kind := .streaming) (options := {}) with
  | .error failure => fail failures s!"streaming ordered: open refused: {repr failure}"
  | .ok stream => do
      checkOkStreamId failures "streaming ordered: stream id" (some 7) (← stream.streamId?)
      for expected in events do
        checkNextOkEvent failures "streaming ordered: event pass-through" expected
          (← stream.next?)
      checkNextOkNone failures "streaming ordered: next? ends" (← stream.next?)
      match ← stream.await with
      | .error failure =>
          fail failures s!"streaming ordered: await error {repr failure}"
      | .ok response => do
          checkEq failures "streaming ordered: await status" 200 response.status.code
          checkEq failures "streaming ordered: await headers"
            head.headers.toList response.headers.toList
          checkBytes failures "streaming ordered: await body" (utf8 "abcd") response.body
          checkEq failures "streaming ordered: await trailers"
            trailerFields.toList response.trailers.toList
      checkOkUnit failures "streaming ordered: complete ok" (← stream.complete)
      checkEq failures "streaming ordered: raw complete? untouched" 0
        (← rc.completeCalls.get)
      checkEq failures "streaming ordered: raw next? pulls" 6 (← rc.nextCalls.get)
      checkEq failures "streaming ordered: raw await call" 1 (← rc.awaitCalls.get)
      checkEq failures "streaming ordered: one open" 1 (← opens.get)

  -- Running body bound counts only data octets: head is accepted, over-limit data refuses,
  -- cancels the raw stream once, and later next?/await report the same terminal refusal.
  let boundHooks ← Hooks.new
  let boundRc ← RawCounters.new
  let boundIndex ← IO.mkRef (0 : Nat)
  let boundRaw := makeScriptedRaw boundRc (.ok (some 1)) (.ok assembled)
    (some (scriptedNext boundRc boundIndex #[.head head, .data (utf8 "12345")]))
    (some (.ok ()))
  let boundTransport := makeTransport boundHooks
    (some fun _ _ => pure (.ok boundRaw))
  let boundSession := sessionOf boundHooks boundTransport (makeConfig boundHooks)
  match ← Http.Session.Session.openStreamWith boundSession req
      (kind := .streaming) (options := { maxBodyBytes := some 4 }) with
  | .error failure => fail failures s!"streaming bound: open refused: {repr failure}"
  | .ok stream => do
      checkNextOkEvent failures "streaming bound: head accepted" (.head head)
        (← stream.next?)
      checkFailureResult failures "streaming bound: over-limit data refused"
        (← stream.next?) (.refusal (.bodyTooLarge 4))
      checkFailureResult failures "streaming bound: repeating next? refused"
        (← stream.next?) (.refusal (.bodyTooLarge 4))
      checkFailureResult failures "streaming bound: await refused"
        (← stream.await) (.refusal (.bodyTooLarge 4))
      checkEq failures "streaming bound: cancels once" 1 (← boundRc.cancelCalls.get)
      checkEq failures "streaming bound: no further raw next?" 2 (← boundRc.nextCalls.get)
      checkEq failures "streaming bound: raw await untouched" 0
        (← boundRc.awaitCalls.get)

  -- Typed cancel and deadline pass through and prevent a pending replay before any sleep.
  let cancelHooks ← Hooks.new
  let cancelRc ← RawCounters.new
  let cancelOpens ← IO.mkRef (0 : Nat)
  let cancelRaw := makeRaw cancelRc (.ok (some 1))
    (.error (.stream (.transport (.transient "transient"))))
    none none (.error (.stream (.cancelled))) (.ok ())
  let cancelTransport := makeTransport cancelHooks (some fun _ _ => do
    cancelOpens.modify (· + 1)
    pure (.ok cancelRaw))
  let cancelSession := sessionOf cancelHooks cancelTransport (makeConfig cancelHooks)
  match ← Http.Session.Session.openStreamWith cancelSession req
      (kind := .streaming) (options := {}) with
  | .error failure => fail failures s!"streaming cancel: open refused: {repr failure}"
  | .ok stream => do
      checkFailureResult failures "streaming cancel: typed pass-through"
        (← stream.cancel) (.stream (.cancelled))
      checkFailureResult failures "streaming cancel: await reports signal"
        (← stream.await) (.stream (.cancelled))
      checkEq failures "streaming cancel: no replay open" 1 (← cancelOpens.get)
      checkEq failures "streaming cancel: no retry sleep" 0 (← cancelHooks.sleeps.get).size

  let deadlineHooks ← Hooks.new
  let deadlineRc ← RawCounters.new
  let deadlineOpens ← IO.mkRef (0 : Nat)
  let deadlineRaw := makeRaw deadlineRc (.ok (some 1))
    (.error (.stream (.transport (.transient "transient"))))
    none none (.ok ()) (.error (.stream (.deadline)))
  let deadlineTransport := makeTransport deadlineHooks (some fun _ _ => do
    deadlineOpens.modify (· + 1)
    pure (.ok deadlineRaw))
  let deadlineSession := sessionOf deadlineHooks deadlineTransport (makeConfig deadlineHooks)
  match ← Http.Session.Session.openStreamWith deadlineSession req
      (kind := .streaming) (options := {}) with
  | .error failure => fail failures s!"streaming deadline: open refused: {repr failure}"
  | .ok stream => do
      checkFailureResult failures "streaming deadline: typed pass-through"
        (← stream.deadline) (.stream (.deadline))
      checkFailureResult failures "streaming deadline: await reports signal"
        (← stream.await) (.stream (.deadline))
      checkEq failures "streaming deadline: no replay open" 1 (← deadlineOpens.get)
      checkEq failures "streaming deadline: no retry sleep" 0
        (← deadlineHooks.sleeps.get).size

  -- Missing raw next? refuses `.unsupportedKind .streaming` and cancels once.
  let missingHooks ← Hooks.new
  let missingRc ← RawCounters.new
  let missingRaw := makeRaw missingRc (.ok (some 1)) (.ok assembled) none none
  let missingTransport := makeTransport missingHooks
    (some fun _ _ => pure (.ok missingRaw))
  let missingSession := sessionOf missingHooks missingTransport (makeConfig missingHooks)
  match ← Http.Session.Session.openStreamWith missingSession req
      (kind := .streaming) (options := {}) with
  | .error failure => fail failures s!"streaming missing next: open refused: {repr failure}"
  | .ok stream => do
      checkFailureResult failures "streaming missing next: refusal"
        (← stream.next?) (.refusal (.unsupportedKind .streaming))
      checkEq failures "streaming missing next: cancels once" 1
        (← missingRc.cancelCalls.get)

  -- Delivering the head blocks redirect follow; without delivery the redirect follows.
  let redirectHead : Http.StreamResponse :=
    { status := { code := 302 }
      headers := #[Header.ofValid "Location" "http://other.example/b" (by decide)] }
  let redirectResponse : Response :=
    { status := { code := 302 }, headers := redirectHead.headers }
  let followedResponse : Response := { status := { code := 200 }, body := utf8 "followed" }
  let runRedirectCase (deliverHead : Bool) (label : String)
      (expectedStatus : Nat) (expectedBody : ByteArray) (expectedOpens : Nat) : IO Unit := do
    let caseHooks ← Hooks.new
    let caseOpens ← IO.mkRef (0 : Nat)
    let firstRc ← RawCounters.new
    let firstIndex ← IO.mkRef (0 : Nat)
    let firstRaw := makeScriptedRaw firstRc (.ok (some 1)) (.ok redirectResponse)
      (some (scriptedNext firstRc firstIndex #[.head redirectHead])) none
    let secondRaw := makeRaw (← RawCounters.new) (.ok (some 3)) (.ok followedResponse)
    let caseTransport := makeTransport caseHooks (some fun _ _ => do
      let n ← caseOpens.modifyGet fun n => (n, n + 1)
      if n == 0 then pure (.ok firstRaw) else pure (.ok secondRaw))
    let caseSession := sessionOf caseHooks caseTransport (makeConfig caseHooks)
    match ← Http.Session.Session.openStreamWith caseSession req
        (kind := .streaming) (options := {}) with
    | .error failure => fail failures s!"{label}: open refused: {repr failure}"
    | .ok stream => do
        if deliverHead then
          checkNextOkEvent failures s!"{label}: head delivered" (.head redirectHead)
            (← stream.next?)
        match ← stream.await with
        | .error failure => fail failures s!"{label}: await error {repr failure}"
        | .ok response => do
            checkEq failures s!"{label}: status" expectedStatus response.status.code
            checkBytes failures s!"{label}: body" expectedBody response.body
        checkEq failures s!"{label}: open count" expectedOpens (← caseOpens.get)
  runRedirectCase true "streaming redirect blocked after head" 302 ByteArray.empty 1
  runRedirectCase false "streaming redirect control follows" 200 (utf8 "followed") 2

  -- Delivering the head also blocks replay of a retryable failure; without delivery it replays.
  let runReplayCase (deliverHead : Bool) (label : String)
      (expectedFailure : Bool) (expectedOpens : Nat) : IO Unit := do
    let caseHooks ← Hooks.new
    let caseOpens ← IO.mkRef (0 : Nat)
    let firstRc ← RawCounters.new
    let firstIndex ← IO.mkRef (0 : Nat)
    let firstRaw := makeScriptedRaw firstRc (.ok (some 1))
      (.error (.stream (.transport (.transient "transient"))))
      (some (scriptedNext firstRc firstIndex #[.head head])) none
    let replayed : Response := { status := { code := 200 }, body := utf8 "replayed" }
    let secondRaw := makeRaw (← RawCounters.new) (.ok (some 3))
      (.ok replayed)
    let caseTransport := makeTransport caseHooks (some fun _ _ => do
      let n ← caseOpens.modifyGet fun n => (n, n + 1)
      if n == 0 then pure (.ok firstRaw) else pure (.ok secondRaw))
    let caseSession := sessionOf caseHooks caseTransport (makeConfig caseHooks)
    match ← Http.Session.Session.openStreamWith caseSession req
        (kind := .streaming) (options := {}) with
    | .error failure => fail failures s!"{label}: open refused: {repr failure}"
    | .ok stream => do
        if deliverHead then
          checkNextOkEvent failures s!"{label}: head delivered" (.head head)
            (← stream.next?)
        match ← stream.await with
        | .error failure =>
            if expectedFailure then
              checkEq failures s!"{label}: typed failure"
                (.stream (.transport (.transient "transient"))) failure
            else
              fail failures s!"{label}: unexpected error {repr failure}"
        | .ok response =>
            if expectedFailure then
              fail failures s!"{label}: expected retryable failure, got status {response.status.code}"
            else do
              checkEq failures s!"{label}: replay status" 200 response.status.code
              checkBytes failures s!"{label}: replay body" (utf8 "replayed") response.body
        checkEq failures s!"{label}: open count" expectedOpens (← caseOpens.get)
        checkEq failures s!"{label}: retry sleeps"
          (if expectedFailure then 0 else 1) (← caseHooks.sleeps.get).size
  runReplayCase true "streaming replay blocked after head" true 1
  runReplayCase false "streaming replay control replays" false 2

  failures.get

/-! ## Report and entry point -/

def run (args : List String) : IO UInt32 := do
  let duplexPeer? :=
    match args with
    | duplex :: _ => some duplex
    | [] => none
  let profilePeer? :=
    match args with
    | _ :: profile :: _ => some profile
    | _ => none
  let h2Peer? :=
    match args with
    | _ :: _ :: h2Peer :: _ => some h2Peer
    | _ => none
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let rows : Array (String × IO (Array String)) := #[
    ("csp-unified-await-policy", awaitPolicyRow),
    ("csp-unified-duplex-policy", duplexPolicyRow),
    ("csp-unified-subscription-policy", subscriptionPolicyRow),
    ("csp-owner-guard-refusals", ownerGuardRow),
    ("csp-unsupported-kind-and-raw-errors", unsupportedKindAndRawErrorsRow),
    ("csp-pool-owner-single-connection", poolOwnerSingleConnectionRow),
    ("csp-pool-owner-handle-refusal", poolOwnerHandleRefusalRow),
    ("csp-pool-idle-eviction-no-reconnect", poolIdleEvictionNoReconnectRow),
    ("csp-pool-goaway-vs-loss", poolGoawayVsLossRow),
    ("csp-pool-duplex-and-unsupported-kind", poolDuplexAndUnsupportedKindRow),
    ("csp-loopback-duplex-unified-policy",
      loopbackDuplexUnifiedPolicyRow executor duplexPeer?),
    ("csp-loopback-subscription-unified-policy",
      loopbackSubscriptionUnifiedPolicyRow executor profilePeer?),
    ("csp-loopback-owner-guard",
      loopbackOwnerGuardRow executor h2Peer?),
    ("csp-h2pool-owner-lane", h2PoolOwnerLaneRow executor),
    ("csp-pool-policy-stream-limit", poolPolicyStreamLimitRow),
    ("csp-subscription-delivery-failure", subscriptionDeliveryFailureRow),
    ("csp-pool-closure-drain", poolClosureDrainRow),
    ("csp-unified-streaming-policy", streamingPolicyRow)]
  let mut ok := true
  for (id, row) in rows do
    let failures ← row
    if failures.isEmpty then
      IO.println s!"PASS {id}"
    else
      IO.println s!"FAIL {id}: {String.intercalate "; " failures.toList}"
      ok := false
  LeanIn.Runtime.Io.stop
  pure (if ok then (0 : UInt32) else 1)

end ClientStreamPolicyContract

def main (args : List String) : IO UInt32 := ClientStreamPolicyContract.run args
