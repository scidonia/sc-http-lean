/-
  The `TransportLeanin` public-route cases.

  Each case runs on the package's own event executor with the caller's injected
  `LeanIn.Runtime.Clock`. The deadline case composes the harness clock with that executor's wake,
  reports the harness instant scaled to nanoseconds, and advances the clock to the bound the
  absolute exchange deadline reduced the retained relative bound to; it never waits on wall time.
  The peer is the same tracked loopback fixture peer, and every response byte comes from
  `fixtures/suite/responses/`.

  The head is `Stream.response`; `Stream.read?` yields body pieces, the trailer section, and then
  `none` at completion. The chunked case binds the trailer field, because this public surface
  exposes it. The early-head case binds a final 200 head that `openExchange` returns while its
  source-backed request body is still unpulled, then the peer's typed write failure on a later
  `Exchange.nextEvent` without changing that head. A close case ends the handle twice without
  pulling the deferred body and has the peer observe the carrier close; a stop case signals the
  stop after the head and binds a typed cancellation with no source effect and no request-body
  byte.
-/
import TransportLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import Std.Sync.Mutex
import SuiteReport
import Peer

open Http
open TransportLeanin
open SuiteReport

namespace SuiteLeanin

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (e : CheckExecutor) {α : Type} (program : LeanIn.Task.EAsync Error α) :
    IO (Except Error α) :=
  LeanIn.Runtime.run e program

def utf8 (text : String) : ByteArray := text.toUTF8

def leaninConfig : Config :=
  { connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000 }

def urlFor (port : Nat) (path : String) : Url :=
  { scheme := "http", host := "127.0.0.1", port := some port, path }

def requestFor (port : Nat) (path : String) (method : Method := .get) : Request :=
  { method, url := urlFor port path }

def header? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header => if header.nameEq name then some header.value else none

/-! ## The harness clock and its readiness barrier -/

/-- The readiness barrier's state: `0` waiting, `1` the read bound is armed, `2` the exchange
finished before a bound was armed. -/
structure Armed where
  state : Std.Mutex Nat
  cv : Std.Condvar

def Armed.new : IO Armed := do
  let state ← Std.Mutex.new 0
  let cv ← Std.Condvar.new
  pure { state, cv }

/-- Announce that a read's relative bound is armed. A barrier the exchange already finished stays
finished, so a late arm never asks for a scripted signal. -/
def Armed.signal (armed : Armed) : IO Unit :=
  armed.state.atomically do
    if (← get) = 0 then do
      set 1
      armed.cv.notifyAll
    else
      pure ()

/-- Announce that the exchange finished before arming a bound. -/
def Armed.finish (armed : Armed) : IO Unit :=
  armed.state.atomically do
    if (← get) = 0 then do
      set 2
      armed.cv.notifyAll
    else
      pure ()

/-- Block until the bound is armed or the exchange finishes. `true` means the bound is armed and
the scripted signal is due; `false` means the exchange finished first. -/
def Armed.wait (armed : Armed) : IO Bool :=
  armed.state.atomicallyOnce armed.cv
    (pred := do return (← get) != 0)
    (k := do return (← get) == 1)

/-- A clock whose bound-arming step signals `armed`, for both `sleep` and a scheduled fire. -/
def armedClock (base : LeanIn.Runtime.Clock) (armed : Armed) : LeanIn.Runtime.Clock :=
  { base with
    sleep := fun d => ⟨fun k ctx => do
      (base.sleep d).step k ctx
      armed.signal⟩
    schedule := fun d cancel fire => do
      base.schedule d cancel fire
      armed.signal
    scheduleCancel := fun d cancel fire onCancel => do
      let retire ← base.scheduleCancel d cancel fire onCancel
      armed.signal
      pure retire }

/-- Finish the barrier when the exchange ends, so an orchestrator waiting for an arm returns
instead of outliving a failed or early-finished exchange. -/
def resolveOnFinish {α : Type} (armed : Armed) (program : LeanIn.Task.EAsync Error α) :
    LeanIn.Task.EAsync Error α :=
  ⟨fun k ctx => program.step (fun result ctx' => do
    armed.finish
    k result ctx') ctx⟩

def neverSetStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

def harnessControlsOf (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock)
    (stop : LeanIn.Task.Task Unit)
    (readDeadline : Option Std.Time.Millisecond.Offset) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  pure {
    hooks
    clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
    stop
    readDeadline }

def unscriptedControls (e : CheckExecutor) : IO Controls := do
  let hc ← LeanIn.Runtime.HarnessClock.new
  harnessControlsOf e hc (← neverSetStop) none

/-- A clock whose reading is the harness's virtual millisecond instant scaled to nanoseconds. The
scheduling operations stay the harness's own, so a whole-millisecond bound adds that many virtual
milliseconds and an absolute instant stated in nanoseconds lands on the stated virtual
millisecond. The case reads no wall time and replaces no scheduler. -/
def scaledNowClock (base : LeanIn.Runtime.Clock) : LeanIn.Runtime.Clock :=
  { base with now := do pure ((← base.now) * 1000000) }

/-- Controls for the scripted stalled-head case: the caller's hooks, a never-set stop, the
retained relative read bound, the absolute exchange deadline in nanoseconds, and a clock that
signals every bound it arms. -/
def harnessControls (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock) (armed : Armed)
    (stop : LeanIn.Task.Task Unit) (readDeadline : Std.Time.Millisecond.Offset)
    (deadlineAt : Nat) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let base := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure {
    hooks
    clock := scaledNowClock (armedClock base armed)
    stop
    readDeadline := some readDeadline
    deadlineAt := some deadlineAt }

/-! ## Draining the public stream -/

structure Drained where
  pieces : Array Http.StreamPiece
  outcome : Except Error Unit

partial def drain (e : CheckExecutor) (stream : Stream) (pieces : Array Http.StreamPiece) :
    IO Drained := do
  match ← runEA e (Stream.read? stream) with
  | .ok none => pure { pieces, outcome := .ok () }
  | .ok (some piece) => drain e stream (pieces.push piece)
  | .error error => pure { pieces, outcome := .error error }

def dataBytes (pieces : Array Http.StreamPiece) : ByteArray :=
  pieces.foldl (fun accumulated piece =>
    match piece with
    | .data bytes => accumulated ++ bytes
    | .trailers _ => accumulated) .empty

def trailerSections (pieces : Array Http.StreamPiece) : Array (Array Header) :=
  pieces.filterMap fun piece =>
    match piece with
    | .trailers fields => some fields
    | .data _ => none

structure LeaninResult where
  response : Http.StreamResponse
  pieces : Array Http.StreamPiece
  outcome : Except Error Unit

def openResult (e : CheckExecutor) (request : Request) (controls : Controls) :
    IO (Except Error LeaninResult) := do
  match ← runEA e (openStream leaninConfig request controls) with
  | .error error => pure (.error error)
  | .ok stream => do
    let drained ← drain e stream #[]
    pure (.ok { response := stream.response, pieces := drained.pieces, outcome := drained.outcome })

def openUnscripted (e : CheckExecutor) (request : Request) :
    IO (Except Error LeaninResult) := do
  let controls ← unscriptedControls e
  openResult e request controls

def openPath (e : CheckExecutor) (port : Nat) (path : String) (method : Method := .get) :
    IO (Except Error LeaninResult) :=
  openUnscripted e (requestFor port path method)

def expectShape (failures : Failures) (label : String)
    (result : Except Error LeaninResult) (status : Nat) (body : ByteArray)
    (trailers : Array Header) : IO Bool :=
  match result with
  | .error error => do
    failures.add label (toString error)
    pure false
  | .ok result => do
    let a ← failures.eq (label ++ ": status") status result.response.status.code
    let b ← failures.eqBytes (label ++ ": body") body (dataBytes result.pieces)
    let c ← failures.eq (label ++ ": trailer sections")
      (#[trailers] : Array (Array Header)) (trailerSections result.pieces)
    let d ←
      match result.outcome with
      | .ok () => pure true
      | .error error => do
        failures.add (label ++ ": completion") (toString error)
        pure false
    pure (a && b && c && d)

def fixedControl (failures : Failures) (label : String) (e : CheckExecutor)
    (port : Nat) : IO Bool := do
  let result ← openPath e port "/fixed"
  expectShape failures (label ++ ": valid control") result 200 (utf8 "hello") #[]

/-! ## Cases -/

def fixedCase (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-fixed" fun failures => do
    let result ← openPath e port "/fixed"
    expectShape failures "leanin-fixed" result 200 (utf8 "hello") #[]

def chunkedCase (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-chunked-trailer" fun failures => do
    match Header.of? "X-Trailer" "yes" with
    | .error error => do
      failures.add "leanin-chunked-trailer: expected trailer" (reprStr error)
      pure false
    | .ok expected => do
      let result ← openPath e port "/chunked"
      expectShape failures "leanin-chunked-trailer" result 200 (utf8 "hello") #[expected]

def closeCase (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-close" fun failures => do
    let result ← openPath e port "/close"
    expectShape failures "leanin-close" result 200 (utf8 "close-delimited") #[]

def noBodyCase (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-no-body" fun failures => do
    let result204 ← openPath e port "/nobody204"
    let a ← expectShape failures "leanin-no-body 204" result204 204 ByteArray.empty #[]
    let result304 ← openPath e port "/nobody304"
    let b ← expectShape failures "leanin-no-body 304" result304 304 ByteArray.empty #[]
    pure (a && b)

def headCase (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-head" fun failures => do
    let result ← openPath e port "/head" .head
    expectShape failures "leanin-head" result 200 ByteArray.empty #[]

def malformedCase (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-malformed" fun failures => do
    match ← openPath e port "/malformed" with
    | .error error => do
      let a ← failures.eq "leanin-malformed: typed wire refusal"
        (.protocolFailed (.wire .duplicateContentLength)) error
      let b ← fixedControl failures "leanin-malformed" e port
      pure (a && b)
    | .ok _ => do
      failures.add "leanin-malformed" "a malformed response completed"
      pure false

def preflightCase (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-preflight" fun failures => do
    let refused ← openUnscripted e
      { method := .get, url := { scheme := "ftp", host := "127.0.0.1", path := "/" } }
    let a ←
      match refused with
      | .error (.unsupportedScheme "ftp") => pure true
      | .error error => do
        failures.add "leanin-preflight: typed unsupported scheme" (toString error)
        pure false
      | .ok _ => do
        failures.add "leanin-preflight: typed unsupported scheme" "the exchange started"
        pure false
    let b ← fixedControl failures "leanin-preflight" e port
    pure (a && b)

def deadlineCase (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-deadline" fun failures => do
    let hc ← LeanIn.Runtime.HarnessClock.new
    let armed ← Armed.new
    let controls ← harnessControls e hc armed (← neverSetStop)
      (Std.Time.Millisecond.Offset.ofNat 2000) 1000000000
    let orchestrator ← IO.asTask (do
        if ← armed.wait then
          let _ ← LeanIn.Runtime.HarnessClock.advance hc
          pure ()
        else
          pure ()) _root_.Task.Priority.dedicated
    let program := resolveOnFinish armed
      (openStream leaninConfig (requestFor port "/stall") controls)
    let result ← runEA e program
    match result with
    | .ok stream => do
      let _ ← runEA e (Stream.close stream)
      pure ()
    | .error _ => pure ()
    let orchestratorResult ← IO.wait orchestrator
    match orchestratorResult with
    | .error error => do
      failures.add "leanin-deadline: the harness clock was advanced" (toString error)
      pure false
    | .ok () =>
      let instant ← controls.clock.now
      match result with
      | .error error => do
        let typed ← failures.eq "leanin-deadline: exact typed deadline"
          (.protocolFailed .deadlineExpired) error
        let atInstant ← failures.eq
          "leanin-deadline: the failure is observed at the absolute instant"
          1000000000 instant
        pure (typed && atInstant)
      | .ok _ => do
        failures.add "leanin-deadline: exact typed deadline" "a response head arrived"
        pure false

def redirectCase (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-redirect-raw" fun failures => do
    match ← openPath e port "/redirect" with
    | .error error => do
      failures.add "leanin-redirect-raw" (toString error)
      pure false
    | .ok result => do
      let a ← failures.eq "leanin-redirect-raw: status is returned raw"
        302 result.response.status.code
      let b ← failures.eq "leanin-redirect-raw: Location is preserved"
        (some "/fixed") (header? result.response.headers "location")
      let c ← failures.eqBytes "leanin-redirect-raw: no body is invented"
        ByteArray.empty (dataBytes result.pieces)
      let d ←
        match result.outcome with
        | .ok () => pure true
        | .error error => do
          failures.add "leanin-redirect-raw: completion" (toString error)
          pure false
      pure (a && b && c && d)

/-! ## Early final head while the request body source is unpulled -/

/-- The tracked peer route whose complete final 200 head is written before it consumes the
request body, and whose explicit reset control abortively closes the connection only after the
caller has observed that head. -/
private def earlyHeadPath : String := "/early-head"

/-- LEANIN1: `openExchange` returns before the request body source is first pulled,
`Exchange.nextEvent` first yields the parsed final 200 head while the source is still unpulled,
and a later pull after the peer's reset raises the typed send failure without changing that
head. -/
def earlyHeadWriteFailureCase (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-early-head-write-failure" fun failures => do
    let gate ← SuitePeer.FirstEventGate.new
    let sourcePulled ← (IO.Promise.new : IO (IO.Promise Unit))
    let sourceRelease ← (IO.Promise.new : IO (IO.Promise Unit))
    let routeReturned ← (IO.Promise.new : IO (IO.Promise Unit))
    let order ← IO.mkRef false
    let routeResult ← IO.mkRef (none : Option (Except Error Exchange))
    let controls ← unscriptedControls e
    let request : Request :=
      { method := .post
        url := urlFor port earlyHeadPath
        bodySource := some (SuitePeer.earlyHeadBodySource gate sourcePulled sourceRelease
          routeReturned order) }
    let routeTask ← IO.asTask do
      try
        routeResult.set (some (← runEA e (openExchange leaninConfig request controls)))
      finally
        routeReturned.resolve ()
        gate.mark true
    try
      let routeFirst ← gate.wait
      if !routeFirst then
        -- The route pulled the source before returning. Release the source so the synchronous
        -- call settles; the ordering assertion below records the violation.
        IO.Promise.resolve () sourceRelease
      match ← IO.wait routeTask with
      | .error error => do
          failures.add "leanin-early-head-write-failure: the route completes" (toString error)
          pure false
      | .ok () =>
        match ← routeResult.get with
        | none => do
            failures.add "leanin-early-head-write-failure: the route completes"
              "the exchange call returned no result"
            pure false
        | some (.error error) => do
            failures.add "leanin-early-head-write-failure: head before the first body pull"
              s!"openExchange returned {repr error} without delivering a handle"
            pure false
        | some (.ok exchange) => do
            match ← runEA e (Exchange.nextEvent exchange) with
            | .error error => do
                failures.add "leanin-early-head-write-failure: head before the first body pull"
                  s!"the first pull failed before a head: {repr error}"
                pure false
            | .ok none => do
                failures.add "leanin-early-head-write-failure: head before the first body pull"
                  "the exchange ended before a response head"
                pure false
            | .ok (some (.head response)) => do
                let status ← failures.eq "leanin-early-head-write-failure: status"
                  200 response.status.code
                let unpulled ← failures.true
                  "leanin-early-head-write-failure: the source is unpulled when the head arrives"
                  (!(← sourcePulled.isResolved))
                SuitePeer.resetEarlyHead port
                IO.Promise.resolve () sourceRelease
                let sendFailed ←
                  match ← runEA e (Exchange.nextEvent exchange) with
                  | .error (.sendFailed _) => pure true
                  | .error error => do
                      failures.add
                        "leanin-early-head-write-failure: a later pull reports the typed send failure"
                        s!"expected a send failure, got {repr error}"
                      pure false
                  | .ok none => do
                      failures.add
                        "leanin-early-head-write-failure: a later pull reports the typed send failure"
                        "the exchange completed without a write failure"
                      pure false
                  | .ok (some _) => do
                      failures.add
                        "leanin-early-head-write-failure: a later pull reports the typed send failure"
                        "another exchange event arrived instead of a write failure"
                      pure false
                let pulled ← failures.true
                  "leanin-early-head-write-failure: the later pull pulls the request-body source"
                  (← sourcePulled.isResolved)
                let retained ← failures.eq
                  "leanin-early-head-write-failure: the delivered head remains 200"
                  200 response.status.code
                let ordered ← failures.true
                  "leanin-early-head-write-failure: the route returns before the source is first pulled"
                  (← order.get)
                pure (status && unpulled && sendFailed && pulled && retained && ordered)
            | .ok (some (.piece _)) => do
                failures.add "leanin-early-head-write-failure: head before the first body pull"
                  "a body piece arrived before the response head"
                pure false
    finally
      IO.Promise.resolve () sourceRelease
      let _ ← IO.wait routeTask

/-! ## Explicit handle termination and the pre-source stop boundary -/

/-- The tracked peer route whose complete final 200 head is followed by a wait for this side's
carrier close. -/
private def earlyHeadClosePath : String := "/early-head-close"

/-- The watched peer route for the one-byte source control; its report names this path. -/
private def sourceControlPath : String := "/source-control"

/-- The watched peer route for the target whose deferred body must produce no byte; its report
names this path. -/
private def stopBeforeBodyPath : String := "/stop-before-body"

/-- Pull an early exchange to completion, so a control handle releases its carrier through the
same completion path the target observes. Bounded so a control cannot outlive the run. -/
private partial def drainEarlyExchange (e : CheckExecutor) (exchange : Exchange) (fuel : Nat) :
    IO Unit := do
  if fuel == 0 then
    pure ()
  else
    match ← runEA e (Exchange.nextEvent exchange) with
    | .error _ => pure ()
    | .ok none => pure ()
    | .ok (some _) => drainEarlyExchange e exchange (fuel - 1)

/-- LEANIN2: the parsed 200 head arrives while the request-body source is unpulled; two public
`Exchange.close` calls end the handle without pulling it; the peer observes the carrier close; and
a later pull is terminal with no event. A control exchange in the same run pulls a source built by
the same detector, so both source effects are shown live. -/
def closeBeforeBodyPullCase (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-close-before-body-pull" fun failures => do
    let controlOpened ← (IO.Promise.new : IO (IO.Promise Unit))
    let controlPulled ← (IO.Promise.new : IO (IO.Promise Unit))
    let controlControls ← unscriptedControls e
    let controlRequest : Request :=
      { method := .post
        url := urlFor port earlyHeadClosePath
        bodySource := some (SuitePeer.sourceEffectBodySource controlOpened controlPulled) }
    let controlOk ←
      match ← runEA e (openExchange leaninConfig controlRequest controlControls) with
      | .error error => do
          failures.add "leanin-close-before-body-pull: the control route opens" (toString error)
          pure false
      | .ok exchange => do
          let headOk ←
            match ← runEA e (Exchange.nextEvent exchange) with
            | .ok (some (.head response)) =>
                failures.eq "leanin-close-before-body-pull: control status"
                  200 response.status.code
            | .error error => do
                failures.add "leanin-close-before-body-pull: control head" (toString error)
                pure false
            | .ok none => do
                failures.add "leanin-close-before-body-pull: control head" "the exchange ended"
                pure false
            | .ok (some (.piece _)) => do
                failures.add "leanin-close-before-body-pull: control head"
                  "a body piece arrived first"
                pure false
          let unpulled ← failures.true
            "leanin-close-before-body-pull: the control source is unpulled at its head"
            (!(← controlOpened.isResolved) && !(← controlPulled.isResolved))
          let pullOk ←
            match ← runEA e (Exchange.nextEvent exchange) with
            | .error error => do
                failures.add "leanin-close-before-body-pull: the control pull completes"
                  (toString error)
                pure false
            | .ok _ => pure true
          let opened ← failures.true
            "leanin-close-before-body-pull: the control source opens its reader on a pull"
            (← controlOpened.isResolved)
          let pulled ← failures.true
            "leanin-close-before-body-pull: the control source's first next runs on a pull"
            (← controlPulled.isResolved)
          drainEarlyExchange e exchange 8
          let controlClosed ←
            match ← SuitePeer.attempt (SuitePeer.waitEarlyClose port) with
            | .ok _ => pure true
            | .error error => do
                failures.add
                  "leanin-close-before-body-pull: the peer observes the control carrier close"
                  (toString error)
                pure false
          pure (headOk && unpulled && pullOk && opened && pulled && controlClosed)
    let targetOpened ← (IO.Promise.new : IO (IO.Promise Unit))
    let targetPulled ← (IO.Promise.new : IO (IO.Promise Unit))
    let targetControls ← unscriptedControls e
    let targetRequest : Request :=
      { method := .post
        url := urlFor port earlyHeadClosePath
        bodySource := some (SuitePeer.sourceEffectBodySource targetOpened targetPulled) }
    let targetOk ←
      match ← runEA e (openExchange leaninConfig targetRequest targetControls) with
      | .error error => do
          failures.add "leanin-close-before-body-pull: the target route opens" (toString error)
          pure false
      | .ok exchange => do
          match ← runEA e (Exchange.nextEvent exchange) with
          | .ok (some (.head response)) => do
              let status ← failures.eq
                "leanin-close-before-body-pull: target status" 200 response.status.code
              let unpulled ← failures.true
                "leanin-close-before-body-pull: the target source is unpulled at its head"
                (!(← targetOpened.isResolved) && !(← targetPulled.isResolved))
              let first ← runEA e (Exchange.close exchange)
              let closed ←
                match first with
                | .ok (.ok ()) => pure true
                | .ok (.error error) => do
                    failures.add "leanin-close-before-body-pull: the exchange closes"
                      s!"{repr error}"
                    pure false
                | .error error => do
                    failures.add "leanin-close-before-body-pull: the exchange closes"
                      (toString error)
                    pure false
              let second ← runEA e (Exchange.close exchange)
              let idempotent ←
                match second with
                | .ok (.ok ()) => pure true
                | .ok (.error error) => do
                    failures.add "leanin-close-before-body-pull: the second close closes too"
                      s!"{repr error}"
                    pure false
                | .error error => do
                    failures.add "leanin-close-before-body-pull: the second close closes too"
                      (toString error)
                    pure false
              -- Both closes have returned; read the source before any later demand, which would
              -- pull it on the unimplemented cut and obscure whether close itself did.
              let untouched ← failures.true
                "leanin-close-before-body-pull: neither close pulls the target source"
                (!(← targetOpened.isResolved) && !(← targetPulled.isResolved))
              -- A refused close leaves the carrier open, so the peer-closure witness and the
              -- later pull are only exercised after both closes complete; the refusal is already
              -- recorded and the run must not wait on a peer that will not observe a close.
              let (peerClosed, terminal) ←
                if closed && idempotent then do
                  let peerClosed ←
                    match ← SuitePeer.attempt (SuitePeer.waitEarlyClose port) with
                    | .ok _ => pure true
                    | .error error => do
                        failures.add
                          "leanin-close-before-body-pull: the peer observes the carrier close"
                          (toString error)
                        pure false
                  let terminal ←
                    match ← runEA e (Exchange.nextEvent exchange) with
                    | .ok none => pure true
                    | .error error => do
                        failures.add "leanin-close-before-body-pull: the later pull is terminal"
                          (toString error)
                        pure false
                    | .ok (some _) => do
                        failures.add "leanin-close-before-body-pull: the later pull is terminal"
                          "another event arrived"
                        pure false
                  pure (peerClosed, terminal)
                else
                  pure (true, true)
              pure (status && unpulled && closed && idempotent && untouched && peerClosed
                && terminal)
          | .error error => do
              failures.add "leanin-close-before-body-pull: target head" (toString error)
              pure false
          | .ok none => do
              failures.add "leanin-close-before-body-pull: target head" "the exchange ended"
              pure false
          | .ok (some (.piece _)) => do
              failures.add "leanin-close-before-body-pull: target head"
                "a body piece arrived first"
              pure false
    pure (controlOk && targetOk)

/-- LEANIN3: a stop signalled after the parsed 200 head and before the deferred pull is observed
before the source's `openReader` or first `next` and before any request-body byte reaches the
peer. A control source in the same run shows both detector markers and the peer's byte counter
live. -/
def preSourceStopCase (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-pre-source-stop" fun failures => do
    let controlOpened ← (IO.Promise.new : IO (IO.Promise Unit))
    let controlPulled ← (IO.Promise.new : IO (IO.Promise Unit))
    let controlControls ← unscriptedControls e
    let controlRequest : Request :=
      { method := .post
        url := urlFor port sourceControlPath
        bodySource := some (SuitePeer.sourceEffectBodySource controlOpened controlPulled) }
    let controlOk ←
      match ← runEA e (openExchange leaninConfig controlRequest controlControls) with
      | .error error => do
          failures.add "leanin-pre-source-stop: the control route opens" (toString error)
          pure false
      | .ok exchange => do
          let headOk ←
            match ← runEA e (Exchange.nextEvent exchange) with
            | .ok (some (.head response)) =>
                failures.eq "leanin-pre-source-stop: control status" 200 response.status.code
            | .error error => do
                failures.add "leanin-pre-source-stop: control head" (toString error)
                pure false
            | .ok none => do
                failures.add "leanin-pre-source-stop: control head" "the exchange ended"
                pure false
            | .ok (some (.piece _)) => do
                failures.add "leanin-pre-source-stop: control head"
                  "a body piece arrived first"
                pure false
          let unpulled ← failures.true
            "leanin-pre-source-stop: the control source is unpulled at its head"
            (!(← controlOpened.isResolved) && !(← controlPulled.isResolved))
          let pullOk ←
            match ← runEA e (Exchange.nextEvent exchange) with
            | .error error => do
                failures.add "leanin-pre-source-stop: the control pull completes"
                  (toString error)
                pure false
            | .ok _ => pure true
          let opened ← failures.true
            "leanin-pre-source-stop: the control source opens its reader on a pull"
            (← controlOpened.isResolved)
          let pulled ← failures.true
            "leanin-pre-source-stop: the control source's first next runs on a pull"
            (← controlPulled.isResolved)
          drainEarlyExchange e exchange 8
          let (reported, bytes, _) ← SuitePeer.reportBody port sourceControlPath
          let bound ← failures.eq
            "leanin-pre-source-stop: the control report names its own path"
            sourceControlPath reported
          let counted ← failures.eq
            "leanin-pre-source-stop: the peer counts the control request body as one byte"
            1 bytes
          pure (headOk && unpulled && pullOk && opened && pulled && bound && counted)
    let targetOpened ← (IO.Promise.new : IO (IO.Promise Unit))
    let targetPulled ← (IO.Promise.new : IO (IO.Promise Unit))
    let controls ← unscriptedControls e
    let targetRequest : Request :=
      { method := .post
        url := urlFor port stopBeforeBodyPath
        bodySource := some (SuitePeer.sourceEffectBodySource targetOpened targetPulled) }
    let targetOk ←
      match ← runEA e (openExchange leaninConfig targetRequest controls) with
      | .error error => do
          failures.add "leanin-pre-source-stop: the target route opens" (toString error)
          pure false
      | .ok exchange => do
          match ← runEA e (Exchange.nextEvent exchange) with
          | .ok (some (.head response)) => do
              let status ← failures.eq
                "leanin-pre-source-stop: target status" 200 response.status.code
              let unpulled ← failures.true
                "leanin-pre-source-stop: the target source is unpulled at its head"
                (!(← targetOpened.isResolved) && !(← targetPulled.isResolved))
              -- Signal after the head and before the deferred pull: the guard must see an
              -- already-set stop, not race an in-flight callback.
              (LeanIn.Task.Cancel.set controls.stop.token : IO Unit)
              let cancelled ←
                match ← runEA e (Exchange.nextEvent exchange) with
                | .error (.protocolFailed .cancelled) => pure true
                | .error error => do
                    failures.add "leanin-pre-source-stop: the deferred pull reports cancellation"
                      (toString error)
                    pure false
                | .ok _ => do
                    failures.add "leanin-pre-source-stop: the deferred pull reports cancellation"
                      "an event arrived instead"
                    pure false
              let noReader ← failures.true
                "leanin-pre-source-stop: the cancelled pull opens no target reader"
                (!(← targetOpened.isResolved))
              let noNext ← failures.true
                "leanin-pre-source-stop: the cancelled pull runs no target next"
                (!(← targetPulled.isResolved))
              let (reported, bytes, _) ← SuitePeer.reportBody port stopBeforeBodyPath
              let bound ← failures.eq
                "leanin-pre-source-stop: the target report names its own path"
                stopBeforeBodyPath reported
              let noBytes ← failures.eq
                "leanin-pre-source-stop: the peer receives no target request-body byte"
                0 bytes
              pure (status && unpulled && cancelled && noReader && noNext && bound && noBytes)
          | .error error => do
              failures.add "leanin-pre-source-stop: target head" (toString error)
              pure false
          | .ok none => do
              failures.add "leanin-pre-source-stop: target head" "the exchange ended"
              pure false
          | .ok (some (.piece _)) => do
              failures.add "leanin-pre-source-stop: target head"
                "a body piece arrived first"
              pure false
    pure (controlOk && targetOk)

def run (e : CheckExecutor) (port : Nat) : IO Bool := do
  let mut ok := true
  ok := (← fixedCase e port) && ok
  ok := (← chunkedCase e port) && ok
  ok := (← closeCase e port) && ok
  ok := (← noBodyCase e port) && ok
  ok := (← headCase e port) && ok
  ok := (← malformedCase e port) && ok
  ok := (← preflightCase e port) && ok
  ok := (← deadlineCase e port) && ok
  ok := (← redirectCase e port) && ok
  ok := (← earlyHeadWriteFailureCase e port) && ok
  ok := (← closeBeforeBodyPullCase e port) && ok
  ok := (← preSourceStopCase e port) && ok
  pure ok

end SuiteLeanin
