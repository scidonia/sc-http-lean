/-
  The `TransportLeanin` public-route cases.

  Each case runs on the package's own event executor with the caller's injected
  `LeanIn.Runtime.Clock`. The deadline case composes the harness clock with that executor's wake,
  reports the harness instant in nanoseconds, and advances the clock to the bound the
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

  The H2 multi-stream case opens two session streams on one pinned connection over the tracked
  nghttp2 peer, binding each handle's reported stream identifier to its own response.
-/
import TransportLeanin
import Http.Session
import Http.Session.Pool
import TransportLeanin.H2.Pool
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

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync Error α) :
    IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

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
    clock := armedClock base armed
    stop
    readDeadline := some readDeadline
    deadlineAt := some deadlineAt }

/-! ## Draining the public stream -/

structure Drained where
  pieces : Array Http.StreamPiece
  outcome : Except Error Unit

partial def drain (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (stream : Stream) (pieces : Array Http.StreamPiece) :
    IO Drained := do
  match ← runEA lp e (Stream.read? stream) with
  | .ok none => pure { pieces, outcome := .ok () }
  | .ok (some piece) => drain lp e stream (pieces.push piece)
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

def openResult (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (request : Request) (controls : Controls) :
    IO (Except Error LeaninResult) := do
  match ← runEA lp e (openStream leaninConfig request controls) with
  | .error error => pure (.error error)
  | .ok stream => do
    let drained ← drain lp e stream #[]
    pure (.ok { response := stream.response, pieces := drained.pieces, outcome := drained.outcome })

def openUnscripted (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (request : Request) :
    IO (Except Error LeaninResult) := do
  let controls ← unscriptedControls e
  openResult lp e request controls

def openPath (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat)
    (path : String) (method : Method := .get) :
    IO (Except Error LeaninResult) :=
  openUnscripted lp e (requestFor port path method)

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

def fixedControl (failures : Failures) (label : String)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (port : Nat) : IO Bool := do
  let result ← openPath lp e port "/fixed"
  expectShape failures (label ++ ": valid control") result 200 (utf8 "hello") #[]

/-! ## Cases -/

def fixedCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-fixed" fun failures => do
    let result ← openPath lp e port "/fixed"
    expectShape failures "leanin-fixed" result 200 (utf8 "hello") #[]

def chunkedCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-chunked-trailer" fun failures => do
    match Header.of? "X-Trailer" "yes" with
    | .error error => do
      failures.add "leanin-chunked-trailer: expected trailer" (reprStr error)
      pure false
    | .ok expected => do
      let result ← openPath lp e port "/chunked"
      expectShape failures "leanin-chunked-trailer" result 200 (utf8 "hello") #[expected]

def closeCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-close" fun failures => do
    let result ← openPath lp e port "/close"
    expectShape failures "leanin-close" result 200 (utf8 "close-delimited") #[]

def noBodyCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-no-body" fun failures => do
    let result204 ← openPath lp e port "/nobody204"
    let a ← expectShape failures "leanin-no-body 204" result204 204 ByteArray.empty #[]
    let result304 ← openPath lp e port "/nobody304"
    let b ← expectShape failures "leanin-no-body 304" result304 304 ByteArray.empty #[]
    pure (a && b)

def headCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-head" fun failures => do
    let result ← openPath lp e port "/head" .head
    expectShape failures "leanin-head" result 200 ByteArray.empty #[]

def malformedCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-malformed" fun failures => do
    match ← openPath lp e port "/malformed" with
    | .error error => do
      let a ← failures.eq "leanin-malformed: typed wire refusal"
        (.protocolFailed (.wire .duplicateContentLength)) error
      let b ← fixedControl failures "leanin-malformed" lp e port
      pure (a && b)
    | .ok _ => do
      failures.add "leanin-malformed" "a malformed response completed"
      pure false

def preflightCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-preflight" fun failures => do
    let refused ← openUnscripted lp e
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
    let b ← fixedControl failures "leanin-preflight" lp e port
    pure (a && b)

def deadlineCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat) : IO Bool :=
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
    let result ← runEA lp e program
    match result with
    | .ok stream => do
      let _ ← runEA lp e (Stream.close stream)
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

def redirectCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-redirect-raw" fun failures => do
    match ← openPath lp e port "/redirect" with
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
def earlyHeadWriteFailureCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-early-head-write-failure" fun failures => do
    let gate ← SuitePeer.FirstEventGate.new
    let sourcePulled ← (IO.Promise.new : IO (IO.Promise Unit))
    let sourceRelease ← (IO.Promise.new : IO (IO.Promise Unit))
    let routeReturned ← (IO.Promise.new : IO (IO.Promise Unit))
    let order ← IO.mkRef false
    let controls ← unscriptedControls e
    let request : Request :=
      { method := .post
        url := urlFor port earlyHeadPath
        bodySource := some (SuitePeer.earlyHeadBodySource gate sourcePulled sourceRelease
          routeReturned order) }
    let watchdog ← IO.asTask do
      let routeFirst ← gate.wait
      if !routeFirst then
        IO.Promise.resolve () sourceRelease
    try
      let routeOutcome ←
        try
          runEA lp e (openExchange leaninConfig request controls)
        finally
          routeReturned.resolve ()
          gate.mark true
      match routeOutcome with
      | .error error => do
          failures.add "leanin-early-head-write-failure: the route completes" (toString error)
          pure false
      | .ok exchange => do
          match ← runEA lp e (Exchange.nextEvent exchange) with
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
                match ← runEA lp e (Exchange.nextEvent exchange) with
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
      let _ ← IO.wait watchdog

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
private partial def drainEarlyExchange (lp : LeanIn.Runtime.Io.CarrierLoop)
    (e : CheckExecutor) (exchange : Exchange) (fuel : Nat) :
    IO Unit := do
  if fuel == 0 then
    pure ()
  else
    match ← runEA lp e (Exchange.nextEvent exchange) with
    | .error _ => pure ()
    | .ok none => pure ()
    | .ok (some _) => drainEarlyExchange lp e exchange (fuel - 1)

/-- LEANIN2: the parsed 200 head arrives while the request-body source is unpulled; two public
`Exchange.close` calls end the handle without pulling it; the peer observes the carrier close; and
a later pull is terminal with no event. A control exchange in the same run pulls a source built by
the same detector, so both source effects are shown live. -/
def closeBeforeBodyPullCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-close-before-body-pull" fun failures => do
    let controlOpened ← (IO.Promise.new : IO (IO.Promise Unit))
    let controlPulled ← (IO.Promise.new : IO (IO.Promise Unit))
    let controlControls ← unscriptedControls e
    let controlRequest : Request :=
      { method := .post
        url := urlFor port earlyHeadClosePath
        bodySource := some (SuitePeer.sourceEffectBodySource controlOpened controlPulled) }
    let controlOk ←
      match ← runEA lp e (openExchange leaninConfig controlRequest controlControls) with
      | .error error => do
          failures.add "leanin-close-before-body-pull: the control route opens" (toString error)
          pure false
      | .ok exchange => do
          let headOk ←
            match ← runEA lp e (Exchange.nextEvent exchange) with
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
            match ← runEA lp e (Exchange.nextEvent exchange) with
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
          drainEarlyExchange lp e exchange 8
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
      match ← runEA lp e (openExchange leaninConfig targetRequest targetControls) with
      | .error error => do
          failures.add "leanin-close-before-body-pull: the target route opens" (toString error)
          pure false
      | .ok exchange => do
          match ← runEA lp e (Exchange.nextEvent exchange) with
          | .ok (some (.head response)) => do
              let status ← failures.eq
                "leanin-close-before-body-pull: target status" 200 response.status.code
              let unpulled ← failures.true
                "leanin-close-before-body-pull: the target source is unpulled at its head"
                (!(← targetOpened.isResolved) && !(← targetPulled.isResolved))
              let first ← runEA lp e (Exchange.close exchange)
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
              let second ← runEA lp e (Exchange.close exchange)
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
                    match ← runEA lp e (Exchange.nextEvent exchange) with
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
def preSourceStopCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-pre-source-stop" fun failures => do
    let controlOpened ← (IO.Promise.new : IO (IO.Promise Unit))
    let controlPulled ← (IO.Promise.new : IO (IO.Promise Unit))
    let controlControls ← unscriptedControls e
    let controlRequest : Request :=
      { method := .post
        url := urlFor port sourceControlPath
        bodySource := some (SuitePeer.sourceEffectBodySource controlOpened controlPulled) }
    let controlOk ←
      match ← runEA lp e (openExchange leaninConfig controlRequest controlControls) with
      | .error error => do
          failures.add "leanin-pre-source-stop: the control route opens" (toString error)
          pure false
      | .ok exchange => do
          let headOk ←
            match ← runEA lp e (Exchange.nextEvent exchange) with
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
            match ← runEA lp e (Exchange.nextEvent exchange) with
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
          drainEarlyExchange lp e exchange 8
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
      match ← runEA lp e (openExchange leaninConfig targetRequest controls) with
      | .error error => do
          failures.add "leanin-pre-source-stop: the target route opens" (toString error)
          pure false
      | .ok exchange => do
          match ← runEA lp e (Exchange.nextEvent exchange) with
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
                match ← runEA lp e (Exchange.nextEvent exchange) with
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

/-! ## A final response delivered while the request body is still being sent -/

/-- The tracked peer route that reads exactly a bounded request-body prefix, then sends the
tracked chunked response with its body and trailer and leaves the connection open and unread. -/
private def prefixResponsePath : String := "/prefix-response"

/-- Open one exchange over the tracked prefix route with the given gated source. -/
private def openPrefixExchange (lp : LeanIn.Runtime.Io.CarrierLoop)
    (e : CheckExecutor) (port : Nat)
    (source : SuitePeer.BoundedGatedSource) : IO (Except Error Exchange) := do
  let controls ← unscriptedControls e
  runEA lp e (openExchange leaninConfig
    { method := .post
      url := urlFor port prefixResponsePath
      bodySource := some source.source }
    controls)

/-- Read the first event of a completed sending pull as the final response head, recording the
exact reason when it is anything else. -/
private def sendingHead (failures : Failures) (label : String)
    (outcome : Except IO.Error (Except Error (Option ExchangeEvent))) :
    IO (Option Http.StreamResponse) := do
  let result ←
    match outcome with
    | .error error => do
        failures.add label (toString error)
        pure (.ok none)
    | .ok result => pure result
  match result with
  | .error error => do
      failures.add label (toString error)
      pure none
  | .ok (some (.head head)) => pure (some head)
  | .ok none => do
      failures.add label "the exchange ended without a head"
      pure none
  | .ok (some (.piece _)) => do
      failures.add label "a non-head event arrived first"
      pure none

/-- Pull the public sending route until it reports its terminal `none`. A typed failure is returned
as an error; the events before the terminal `none` are returned in order. -/
private partial def drainSending (lp : LeanIn.Runtime.Io.CarrierLoop)
    (e : CheckExecutor) (exchange : Exchange)
    (events : Array ExchangeEvent) (fuel : Nat) : IO (Except Error (Array ExchangeEvent)) := do
  if fuel == 0 then
    pure (.ok events)
  else
    match ← runEA lp e (Exchange.nextEventWhileSending exchange) with
    | .error error => pure (.error error)
    | .ok none => pure (.ok events)
    | .ok (some event) => drainSending lp e exchange (events.push event) (fuel - 1)

/-- Close an exchange and record a release failure. The carrier's half-close is what the peer's
queue snapshot waits for. -/
private def closeExchange (failures : Failures) (label : String)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (exchange : Exchange) : IO Unit := do
  match ← runEA lp e (Exchange.close exchange) with
  | .ok (.ok ()) => pure ()
  | .ok (.error error) => failures.add label (reprStr error)
  | .error error => failures.add label (toString error)

/-- The prefix report the peer answers with once its bounded request-body prefix is read, or why
no report was made. -/
private inductive PrefixReport where
  | reported (target : String) (prefixBytes : Nat)
  | cancelled
  | failed

/-- The prefix-report task state: `0` waiting for the real second source pull, `1` reporting the
peer's prefix read, `2` cancelled after the exchange finished without that pull. -/
private structure PrefixReporter where
  state : Std.Mutex Nat
  task : _root_.Task (Except IO.Error PrefixReport)

/-- Start a dedicated IO task that waits for the source's real second-pull signal and then asks the
peer for its prefix report, which releases the peer's response write. No carrier operation runs off
the loop owner. -/
private def startPrefixReporter (port : Nat) (source : SuitePeer.BoundedGatedSource) :
    IO PrefixReporter := do
  let state : Std.Mutex Nat ← Std.Mutex.new 0
  let task : _root_.Task (Except IO.Error PrefixReport) ←
    IO.asTask (do
      let _ ← IO.wait source.secondEntered.result?
      let reporting ← state.atomically do
        if (← get) == 0 then do
          set 1
          pure true
        else
          pure false
      if reporting then do
        let (target, prefixBytes) ← SuitePeer.reportPrefix port prefixResponsePath
        pure (.reported target prefixBytes)
      else
        pure .cancelled) _root_.Task.Priority.dedicated
  pure { state, task }

/-- Cancel a reporter that is still waiting for the real second source pull, and wake it. A
reporter that already claimed the report is left to run and joined separately, so the synthetic
wake only ever releases a waiter. -/
private def cancelPendingPrefixReporter (source : SuitePeer.BoundedGatedSource)
    (reporter : PrefixReporter) (realSecondPull : Bool) : IO Unit := do
  let cancelled ←
    if realSecondPull then
      pure false
    else
      reporter.state.atomically do
        if (← get) == 0 then do
          set 2
          pure true
        else
          pure false
  if cancelled then do
    IO.Promise.resolve () source.secondEntered
    pure ()

/-- Join the reporter task and record its error without replacing the step's own outcome. -/
private def joinPrefixReporter (failures : Failures) (label : String)
    (reporter : PrefixReporter) : IO PrefixReport := do
  match ← IO.wait reporter.task with
  | .error error => do
      failures.add label (toString error)
      pure .failed
  | .ok report => pure report

/-- Cancel a reporter that never started because the exchange finished before the real second
source pull, then join the task that ran or was woken. An error of the report task is recorded
without replacing the step's own outcome. -/
private def settlePrefixReporter (failures : Failures) (label : String)
    (source : SuitePeer.BoundedGatedSource) (reporter : PrefixReporter)
    (realSecondPull : Bool) : IO PrefixReport := do
  cancelPendingPrefixReporter source reporter realSecondPull
  joinPrefixReporter failures label reporter

/-- One prefix-report exchange on the loop owner: the running reporter task plus the release,
conditional second-return wait, and close-once its subcase body performs. -/
private structure PrefixExchange where
  source : SuitePeer.BoundedGatedSource
  exchange : Exchange
  lp : LeanIn.Runtime.Io.CarrierLoop
  e : CheckExecutor
  failures : Failures
  reportLabel : String
  closeLabel : String
  reporter : PrefixReporter
  realSecondPull : IO.Ref (Option Bool)
  settled : IO.Ref Bool
  closed : IO.Ref Bool

/-- Settle the reporter once, returning the peer report it holds. -/
private def PrefixExchange.settle (session : PrefixExchange) (realSecondPull : Bool) :
    IO PrefixReport := do
  session.settled.set true
  settlePrefixReporter session.failures session.reportLabel session.source session.reporter
    realSecondPull

/-- Release the gated second source pull. -/
private def PrefixExchange.release (session : PrefixExchange) : IO Unit := do
  IO.Promise.resolve () session.source.release
  pure ()

/-- Wait for the released second pull only when the real signal occurred; a cancelled reporter
never entered that pull, so its return can never arrive. -/
private def PrefixExchange.awaitSecondReturn (session : PrefixExchange)
    (realSecondPull : Bool) : IO Unit := do
  if realSecondPull then
    let _ ← IO.wait session.source.secondReturned.result?
    pure ()
  else
    pure ()

/-- Close the exchange on the loop owner exactly once. -/
private def PrefixExchange.close (session : PrefixExchange) : IO Unit := do
  unless ← session.closed.get do
    session.closed.set true
    closeExchange session.failures session.closeLabel session.lp session.e session.exchange

/-- Bind the peer's reported target path and prefix byte count. When the report could not run, the
report-dependent labels state that reason instead of asserting against absent values. -/
private def prefixReportAssertions (failures : Failures) (pathLabel bytesLabel : String)
    (expectedPath : String) (expectedBytes : Nat) (report : PrefixReport) :
    IO (Bool × Bool) :=
  match report with
  | .reported reported prefixBytes => do
      let bound ← failures.eq pathLabel expectedPath reported
      let exact ← failures.eq bytesLabel expectedBytes prefixBytes
      pure (bound, exact)
  | .cancelled => do
      let reason :=
        "the exchange finished before the real second source pull, so no peer report was made"
      failures.add pathLabel reason
      failures.add bytesLabel reason
      pure (false, false)
  | .failed => pure (false, false)

/-- Run the public sending step on the loop owner beside the dedicated reporter, then settle the
reporter, release the source, and close the exchange exactly once. Cleanup runs even when the step
throws: it first cancels a reporter that is still waiting and wakes it, releases the source, awaits
the released second pull only when the real one had announced itself, closes the exchange, and only
then joins the reporter, recording its error without replacing the step's own outcome. The body
receives the step's outcome, the peer report, and whether the source's real second pull had
announced itself before any synthetic wake. -/
private def withPrefixReport (failures : Failures) (reportLabel closeLabel : String)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat)
    (source : SuitePeer.BoundedGatedSource) (exchange : Exchange)
    (body : PrefixExchange → Except Error (Option ExchangeEvent) →
      PrefixReport → Bool → IO Bool) : IO Bool := do
  let reporter ← startPrefixReporter port source
  let realSecondPullRef ← IO.mkRef (none : Option Bool)
  let settled ← IO.mkRef false
  let closed ← IO.mkRef false
  let session : PrefixExchange :=
    { source
      exchange
      lp
      e
      failures
      reportLabel
      closeLabel
      reporter
      realSecondPull := realSecondPullRef
      settled
      closed }
  try
    let stepOutcome ← runEA lp e (Exchange.nextEventWhileSending exchange)
    let realSecondPull ← source.secondEntered.isResolved
    session.realSecondPull.set (some realSecondPull)
    let report ← session.settle realSecondPull
    body session stepOutcome report realSecondPull
  finally
    let fallback ← source.secondEntered.isResolved
    let realSecondPull ←
      match ← session.realSecondPull.get with
      | some signal => pure signal
      | none => pure fallback
    let joined ← session.settled.get
    unless joined do
      cancelPendingPrefixReporter source session.reporter realSecondPull
    session.release
    session.awaitSecondReturn realSecondPull
    session.close
    unless joined do
      let _ ← joinPrefixReporter session.failures session.reportLabel session.reporter

/-- Subcase one: the final head arrives while the gated second pull is still in flight; releasing
that callback and closing the exchange leaves the pull count at two, the source unexhausted, and no
request-body byte beyond the peer's bounded prefix. -/
private def inFlightHeadSubcase (failures : Failures)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (port : Nat) : IO Bool := do
  let source ← SuitePeer.boundedGatedSource (utf8 "abcd") (utf8 "efgh")
  match ← openPrefixExchange lp e port source with
  | .error error => do
      failures.add
        "leanin-final-response-while-sending: the in-flight route opens" (toString error)
      pure false
  | .ok exchange => do
    withPrefixReport failures
      "leanin-final-response-while-sending: the in-flight peer report"
      "leanin-final-response-while-sending: the in-flight exchange closes"
      lp e port source exchange fun session stepOutcome report realSecondPull => do
        let (bound, exact) ← prefixReportAssertions failures
          "leanin-final-response-while-sending: the in-flight peer report names its own path"
          "leanin-final-response-while-sending: the in-flight peer reads exactly the prefix bytes"
          prefixResponsePath source.firstSize report
        let head ← sendingHead failures
          "leanin-final-response-while-sending: the in-flight step returns a response head"
          (.ok stepOutcome)
        let delivered ← failures.true
          "leanin-final-response-while-sending: the in-flight step returns the final 200 head"
          head.isSome
        let status ←
          match head with
          | some response =>
              failures.eq
                "leanin-final-response-while-sending: the in-flight status" 200 response.status.code
          | none => pure false
        let inFlight ← failures.true
          "leanin-final-response-while-sending: the second source pull is still in flight at the head"
          (!(← source.secondReturned.isResolved))
        let pullsAtHead ← source.pulls.get
        let two ← failures.eq
          "leanin-final-response-while-sending: the in-flight source was pulled twice at the head"
          2 pullsAtHead
        let unexhausted ← failures.true
          "leanin-final-response-while-sending: the in-flight source is unexhausted at the head"
          (!(← source.ended.isResolved))
        session.release
        session.awaitSecondReturn realSecondPull
        let pullsAfter ← source.pulls.get
        let stable ← failures.eq
          "leanin-final-response-while-sending: releasing the callback starts no further source pull"
          2 pullsAfter
        let stillUnexhausted ← failures.true
          "leanin-final-response-while-sending: the released remainder never reaches the source end"
          (!(← source.ended.isResolved))
        session.close
        let (queueReported, queuePrefix, queuedBytes) ←
          SuitePeer.reportPrefixQueue port prefixResponsePath
        let queueBound ← failures.eq
          "leanin-final-response-while-sending: the queue report names its own path"
          prefixResponsePath queueReported
        let queuePrefixOk ← failures.eq
          "leanin-final-response-while-sending: the queue report sees the prefix bytes"
          source.firstSize queuePrefix
        let noQueued ← failures.eq
          "leanin-final-response-while-sending: no request-body byte beyond the prefix reaches the peer"
          0 queuedBytes
        pure (bound && exact && delivered && status && inFlight && two && unexhausted && stable
          && stillUnexhausted && queueBound && queuePrefixOk && noQueued)

/-- Subcase two, the pinned outcome: after the peer's report confirms its response write, releasing
the gated callback still leaves the public 200 head arriving before the source end resolves, with
the pull count at two. A ready source result consumed ahead of the response read would instead
write the remainder, pull the end, and fail this assertion. -/
private def readyStepHeadSubcase (failures : Failures)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (port : Nat) : IO Bool := do
  let source ← SuitePeer.boundedGatedSource (utf8 "abcd") (utf8 "efgh")
  match ← openPrefixExchange lp e port source with
  | .error error => do
      failures.add
        "leanin-final-response-while-sending: the ready-step route opens" (toString error)
      pure false
  | .ok exchange => do
    withPrefixReport failures
      "leanin-final-response-while-sending: the ready-step peer report"
      "leanin-final-response-while-sending: the ready-step exchange closes"
      lp e port source exchange fun session stepOutcome report realSecondPull => do
        let (bound, exact) ← prefixReportAssertions failures
          "leanin-final-response-while-sending: the ready-step peer report names its own path"
          "leanin-final-response-while-sending: the ready-step peer reads exactly the prefix bytes"
          prefixResponsePath source.firstSize report
        session.release
        session.awaitSecondReturn realSecondPull
        let pullsSettled ← source.pulls.get
        let endedSettled ← source.ended.isResolved
        let settled ← failures.that
          "leanin-final-response-while-sending: the admitted second source job settles with the pull count still two and the source unexhausted"
          s!"source ended {endedSettled}, pulls {pullsSettled}"
          (pullsSettled == 2 && !endedSettled)
        let head ← sendingHead failures
          "leanin-final-response-while-sending: the ready-step step returns a response head"
          (.ok stepOutcome)
        let delivered := head.isSome
        let status ←
          match head with
          | some response =>
              failures.eq
                "leanin-final-response-while-sending: the ready-step status" 200 response.status.code
          | none => pure false
        let pullsAtHead ← source.pulls.get
        let endedAtHead ← source.ended.isResolved
        let thenOk ← failures.that
          "leanin-final-response-while-sending: the public head arrives before the source end resolves with the pull count still two"
          s!"head delivered {delivered}, source ended {endedAtHead}, pulls {pullsAtHead}"
          (delivered && !endedAtHead && pullsAtHead == 2)
        session.close
        pure (bound && exact && status && settled && thenOk)

/-- Subcase three: the parsed response tail after the head is exactly one data piece reading
`hello`, then one trailer section carrying `X-Trailer: yes`, then the terminal `none`, with no
further event. -/
private def responseTailSubcase (failures : Failures)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (port : Nat) : IO Bool := do
  match Header.of? "X-Trailer" "yes" with
  | .error error => do
      failures.add "leanin-final-response-while-sending: expected trailer" (reprStr error)
      pure false
  | .ok expected => do
    let source ← SuitePeer.boundedGatedSource (utf8 "abcd") (utf8 "efgh")
    match ← openPrefixExchange lp e port source with
    | .error error => do
        failures.add
          "leanin-final-response-while-sending: the tail route opens" (toString error)
        pure false
    | .ok exchange => do
      withPrefixReport failures
        "leanin-final-response-while-sending: the tail peer report"
        "leanin-final-response-while-sending: the tail exchange closes"
        lp e port source exchange fun session stepOutcome report realSecondPull => do
          let (bound, exact) ← prefixReportAssertions failures
            "leanin-final-response-while-sending: the tail peer report names its own path"
            "leanin-final-response-while-sending: the tail peer reads exactly the prefix bytes"
            prefixResponsePath source.firstSize report
          let head ← sendingHead failures
            "leanin-final-response-while-sending: the tail step returns a response head"
            (.ok stepOutcome)
          let delivered ← failures.true
            "leanin-final-response-while-sending: the tail step returns the final 200 head"
            head.isSome
          let status ←
            match head with
            | some response =>
                failures.eq
                  "leanin-final-response-while-sending: the tail status" 200 response.status.code
            | none => pure false
          let inFlight ← failures.true
            "leanin-final-response-while-sending: the second source pull is still gated at the tail head"
            (!(← source.secondReturned.isResolved))
          session.release
          session.awaitSecondReturn realSecondPull
          let tailOk ←
            match ← drainSending lp e exchange #[] 32 with
            | .error error => do
                failures.add
                  "leanin-final-response-while-sending: the response stream completes"
                  (toString error)
                pure false
            | .ok events =>
                match events.toList with
                | [.piece (.data bytes), .piece (.trailers fields)] => do
                    let body ← failures.eqBytes
                      "leanin-final-response-while-sending: the tail body is exactly hello"
                      (utf8 "hello") bytes
                    let oneSection ← failures.eq
                      "leanin-final-response-while-sending: the tail is one trailer section"
                      1 fields.size
                    let trailer ← failures.eqHeaders
                      "leanin-final-response-while-sending: the trailer section is exactly X-Trailer: yes"
                      #[expected] fields
                    pure (body && oneSection && trailer)
                | _ => do
                    failures.add
                      "leanin-final-response-while-sending: the tail is one data piece then one matching trailer section"
                      s!"got {events.size} events"
                    pure false
          let noEvent ←
            match ← runEA lp e (Exchange.nextEventWhileSending exchange) with
            | .ok none => pure true
            | .error (.sendFailed _) => pure true
            | .error error => do
                failures.add
                  "leanin-final-response-while-sending: no exchange event follows the terminal none"
                  (toString error)
                pure false
            | .ok (some _) => do
                failures.add
                  "leanin-final-response-while-sending: no exchange event follows the terminal none"
                  "another event arrived"
                pure false
          session.close
          pure (bound && exact && delivered && status && inFlight && tailOk && noEvent)

/-- Subcase four: after completion, exactly one typed `sendFailed` refusal follows, then both
public pull routes report the terminal `none`, with no added source pull. -/
private def abandonedRefusalSubcase (failures : Failures)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (port : Nat) : IO Bool := do
  let source ← SuitePeer.boundedGatedSource (utf8 "abcd") (utf8 "efgh")
  match ← openPrefixExchange lp e port source with
  | .error error => do
      failures.add
        "leanin-final-response-while-sending: the refusal route opens" (toString error)
      pure false
  | .ok exchange => do
    withPrefixReport failures
      "leanin-final-response-while-sending: the refusal peer report"
      "leanin-final-response-while-sending: the refusal exchange closes"
      lp e port source exchange fun session stepOutcome report realSecondPull => do
        let (bound, exact) ← prefixReportAssertions failures
          "leanin-final-response-while-sending: the refusal peer report names its own path"
          "leanin-final-response-while-sending: the refusal peer reads exactly the prefix bytes"
          prefixResponsePath source.firstSize report
        let head ← sendingHead failures
          "leanin-final-response-while-sending: the refusal step returns a response head"
          (.ok stepOutcome)
        let delivered ← failures.true
          "leanin-final-response-while-sending: the refusal step returns the final 200 head"
          head.isSome
        let status ←
          match head with
          | some response =>
              failures.eq
                "leanin-final-response-while-sending: the refusal status" 200 response.status.code
          | none => pure false
        session.release
        session.awaitSecondReturn realSecondPull
        let completed ←
          match ← drainSending lp e exchange #[] 32 with
          | .error error => do
              failures.add
                "leanin-final-response-while-sending: the refusal response stream completes"
                (toString error)
              pure false
          | .ok _ => pure true
        let refused ←
          match ← runEA lp e (Exchange.nextEventWhileSending exchange) with
          | .error (.sendFailed _) => pure true
          | .error error => do
              failures.add
                "leanin-final-response-while-sending: the first pull after completion is the typed send refusal"
                s!"expected a send failure, got {repr error}"
              pure false
          | .ok _ => do
              failures.add
                "leanin-final-response-while-sending: the first pull after completion is the typed send refusal"
                "an event or end arrived instead"
              pure false
        let terminalNext ←
          match ← runEA lp e (Exchange.nextEvent exchange) with
          | .ok none => pure true
          | .error error => do
              failures.add
                "leanin-final-response-while-sending: the pull after the refusal is terminal"
                (toString error)
              pure false
          | .ok (some _) => do
              failures.add
                "leanin-final-response-while-sending: the pull after the refusal is terminal"
                "another event arrived"
              pure false
        let terminalAgain ←
          match ← runEA lp e (Exchange.nextEventWhileSending exchange) with
          | .ok none => pure true
          | .error error => do
              failures.add
                "leanin-final-response-while-sending: later pulls stay terminal" (toString error)
              pure false
          | .ok (some _) => do
              failures.add
                "leanin-final-response-while-sending: later pulls stay terminal"
                "another event arrived"
              pure false
        let pulls ← source.pulls.get
        let stable ← failures.eq
          "leanin-final-response-while-sending: no further source pull after completion" 2 pulls
        let notAdopted ← failures.true
          "leanin-final-response-while-sending: the released remainder is never adopted"
          (!(← source.ended.isResolved))
        session.close
        pure (bound && exact && delivered && status && completed && refused && terminalNext
          && terminalAgain && stable && notAdopted)

/-- The public sending route returns a final response head that arrives while the request-body
source is still being sent: the head is delivered beside an in-flight second pull, the released
callback starts no later pull or write, the parsed tail is the tracked `hello` body followed by
exactly one matching trailer section and the terminal `none`, and completion is followed by one
typed `sendFailed` refusal and then terminal pulls from both routes. -/
def finalResponseWhileSendingCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat) : IO Bool :=
  runCase "leanin-final-response-while-sending" fun failures => do
    let inFlight ← inFlightHeadSubcase failures lp e port
    let readyStep ← readyStepHeadSubcase failures lp e port
    let tail ← responseTailSubcase failures lp e port
    let refusal ← abandonedRefusalSubcase failures lp e port
    pure (inFlight && readyStep && tail && refusal)

/-! ## The nghttp2 multi-stream peer and the two-stream session case -/

/-- The compiled nghttp2 peer binary and the temporary directory that holds it. -/
structure Nghttp2PeerBuild where
  executable : System.FilePath
  tempDir : System.FilePath

/-- One running nghttp2 peer instance: its loopback port and the action that kills and reaps it. -/
structure Nghttp2Peer where
  port : Nat
  stop : IO Unit

/-- The tracked `fixtures/h2` directory. The suite command runs from `tests/suite`; a run from
the repository root finds it through the second candidate. -/
def locateH2PeerFixtures : IO System.FilePath := do
  let cwd ← IO.currentDir
  let candidates : Array System.FilePath := #[
    cwd / "fixtures" / "h2",
    cwd / ".." / ".." / "fixtures" / "h2"]
  let mut found : Option System.FilePath := none
  for candidate in candidates do
    if (← System.FilePath.pathExists (candidate / "h2-nghttp2-peer.c")) then
      if found.isNone then
        found := some candidate
  match found with
  | some directory => pure directory
  | none =>
      throw (IO.userError
        s!"the H2 nghttp2 fixture peer source was not found from {cwd}; run the suite from tests/suite")

/-- The compile and link flags the development shell's `pkg-config` reports for `libnghttp2`.
The suite never hard-codes a store path, so the peer links the library the shell exposes. -/
def nghttp2PkgConfigFlags : IO (Array String) := do
  let output ←
    try
      IO.Process.output {
        cmd := "pkg-config"
        args := #["--cflags", "--libs", "libnghttp2"] }
    catch error =>
      throw (IO.userError
        s!"pkg-config could not be started for libnghttp2: {error}; run this check through the repository flake")
  if output.exitCode != 0 then
    throw (IO.userError
      s!"pkg-config reported no libnghttp2 flags: {output.stderr.trimAscii.toString}")
  let flags := (output.stdout.trimAscii.toString.replace "\n" " ").splitOn " "
  pure (flags.filter fun flag => !flag.isEmpty).toArray

/-- Compile the tracked independent nghttp2 peer into a fresh temporary directory. A failed
compile removes the temporary directory and reports the compiler output. -/
def buildNghttp2Peer (fixturesDir : System.FilePath) : IO Nghttp2PeerBuild := do
  let flags ← nghttp2PkgConfigFlags
  let tempDir ← IO.FS.createTempDir
  let executable := tempDir / "h2-nghttp2-peer"
  let source := fixturesDir / "h2-nghttp2-peer.c"
  let compiled ←
    try
      IO.Process.output {
        cmd := "cc"
        args := #["-O2", "-std=c11", "-Wall", "-Wextra", "-pthread",
          "-o", executable.toString, source.toString] ++ flags }
    catch error => do
      SuitePeer.throwAfterCleanup
        s!"cc could not be started for the nghttp2 fixture peer: {error}"
        (SuitePeer.removeTemp tempDir)
  if compiled.exitCode != 0 then do
    SuitePeer.throwAfterCleanup
      s!"cc failed to build the nghttp2 fixture peer: {compiled.stderr.trimAscii.toString}"
      (SuitePeer.removeTemp tempDir)
  pure { executable, tempDir }

/-- Start the nghttp2 peer in mode `multi-stream` and read its `PORT <n>` readiness line. Any
other line or an out-of-range port is a setup failure; a failed start reaps the child. -/
def startNghttp2Peer (build : Nghttp2PeerBuild) : IO Nghttp2Peer := do
  let child ←
    try
      IO.Process.spawn {
        cmd := build.executable.toString
        args := #["multi-stream"]
        stdin := .null
        stdout := .piped
        stderr := .null }
    catch error =>
      throw (IO.userError s!"the H2 nghttp2 fixture peer could not be started: {error}")
  let reap := SuitePeer.stopChild child
  let line ←
    try
      SuitePeer.readLineFrom child.stdout 128
    catch error => do
      try reap catch _ => pure ()
      throw (IO.userError s!"reading the H2 nghttp2 peer readiness line failed: {error}")
  let text := line.trimAscii.toString
  let port? : Option Nat :=
    if text.startsWith "PORT " then
      (text.drop 5).toString.toNat?
    else
      none
  match port? with
  | some port =>
    if port == 0 || port > 65535 then do
      try reap catch _ => pure ()
      throw (IO.userError
        s!"the H2 nghttp2 peer reported port {text}, not a nonzero port in 1..65535")
    else do
      pure { port := port, stop := reap }
  | none => do
    try reap catch _ => pure ()
    throw (IO.userError
      s!"the H2 nghttp2 peer printed {reprStr text} instead of a `PORT <n>` readiness line")

/-- Bind the response a handle returned to the stream identifier that same handle reported:
stream 1 carries status 200 with body `first`, stream 3 status 201 with body `second`. -/
def h2BoundResponse (failures : Failures) (label handleLabel : String)
    (streamId : UInt32) (response : Response) : IO Bool := do
  if streamId == 1 then do
    let statusOk ← failures.eq
      s!"{label}: the {handleLabel} reporting stream 1 reports status 200"
      200 response.status.code
    let bodyOk ← failures.eqBytes
      s!"{label}: the {handleLabel} reporting stream 1 reports body `first`"
      (utf8 "first") response.body
    pure (statusOk && bodyOk)
  else if streamId == 3 then do
    let statusOk ← failures.eq
      s!"{label}: the {handleLabel} reporting stream 3 reports status 201"
      201 response.status.code
    let bodyOk ← failures.eqBytes
      s!"{label}: the {handleLabel} reporting stream 3 reports body `second`"
      (utf8 "second") response.body
    pure (statusOk && bodyOk)
  else do
    failures.add (label ++ ": stream identifier binding")
      s!"the handle reported stream {streamId}, not 1 or 3"
    pure false

/-- Two bodyless GETs opened through the session over the pinned leanin H2 pool before either
handle is awaited: both handles report stream identifiers 1 and 3 in some assignment on one
pinned connection, each handle's await returns the response bound to the identifier that same
handle reported, and teardown leaves the close-failure sink empty and completes `pool.sweep`. -/
def h2TwoStreamsScenario (failures : Failures) (lp : LeanIn.Runtime.Io.CarrierLoop)
    (e : CheckExecutor) (port : Nat) : IO Bool := do
  let label := "leanin-h2-two-streams"
  let closeFailures ← IO.mkRef ([] : List (Http.Session.Pool.Origin × TransportLeanin.Error))
  let recordCloseFailure (origin : Http.Session.Pool.Origin)
      (error : TransportLeanin.Error) : IO Unit :=
    closeFailures.modify fun entries => entries ++ [(origin, error)]
  let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
    { maxIdlePerOrigin := 0
      onCloseFailure := recordCloseFailure }
  let sessionConfig : Http.Session.Config TransportLeanin.Error :=
    { classify := fun _ => .permanent
      policy := { maxAttempts := 1 } }
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  let controls ← Controls.withoutStop hooks clock
  let config : Config := { clientKind := .pinned }
  let pool? : Option
      (Http.Session.Pool TransportLeanin.H2.Connection TransportLeanin.Error) ←
    try pure (some (← TransportLeanin.H2.h2Pool poolConfig config e lp (pure controls)))
    catch error => do
      failures.add (label ++ ": h2Pool completes") (toString error)
      pure none
  match pool? with
  | none => pure false
  | some pool => do
      let session : Http.Session.Session TransportLeanin.Error :=
        { config := sessionConfig
          transport := Http.Session.Pool.toTransport pool }
      match ← Http.Session.Session.openStream session (requestFor port "/first") with
      | .error failure => do
          failures.add (label ++ ": the first stream opens") (reprStr failure)
          pure false
      | .ok firstHandle =>
        match ← Http.Session.Session.openStream session (requestFor port "/second") with
        | .error failure => do
            failures.add (label ++ ": the second stream opens before either await")
              (reprStr failure)
            pure false
        | .ok secondHandle => do
            let firstId? ← firstHandle.streamId?
            let secondId? ← secondHandle.streamId?
            let idsOk ← failures.that
              (label ++ ": the two handles report stream identifiers 1 and 3 in some assignment")
              s!"expected (some 1, some 3) or (some 3, some 1), got {reprStr firstId?} and {reprStr secondId?}"
              ((firstId? == some (1 : UInt32) && secondId? == some (3 : UInt32)) ||
               (firstId? == some (3 : UInt32) && secondId? == some (1 : UInt32)))
            if !idsOk then pure false
            else
              match ← firstHandle.await with
              | .error failure => do
                  failures.add (label ++ ": the first handle's await") (reprStr failure)
                  pure false
              | .ok firstResponse =>
                match ← secondHandle.await with
                | .error failure => do
                    failures.add (label ++ ": the second handle's await") (reprStr failure)
                    pure false
                | .ok secondResponse => do
                    let firstId := firstId?.getD 0
                    let secondId := secondId?.getD 0
                    let firstOk ← h2BoundResponse failures label "first handle"
                      firstId firstResponse
                    let secondOk ← h2BoundResponse failures label "second handle"
                      secondId secondResponse
                    let recorded ← closeFailures.get
                    let sinkOk ← failures.that
                      (label ++ ": the onCloseFailure sink recorded nothing (the one connection closed with none)")
                      s!"the sink recorded {recorded.length} entries: {reprStr recorded}"
                      recorded.isEmpty
                    let sweepOk ←
                      try do
                        pool.sweep
                        pure true
                      catch error => do
                        failures.add (label ++ ": pool.sweep completes") (toString error)
                        pure false
                    pure (firstOk && secondOk && sinkOk && sweepOk)

/-- One suite row: compile and start the tracked nghttp2 multi-stream peer, run the two-stream
session scenario, stop and reap the peer, remove the temporary build directory, and check its
absence. -/
def h2TwoStreamsCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool :=
  runCase "leanin-h2-two-streams" fun failures => do
    let label := "leanin-h2-two-streams"
    let fixturesDir ← locateH2PeerFixtures
    let build? ←
      try pure (some (← buildNghttp2Peer fixturesDir))
      catch error => do
        failures.add (label ++ ": nghttp2 peer build") (toString error)
        pure none
    match build? with
    | none => pure false
    | some build => do
      let outcome ←
        try
          let peer ← startNghttp2Peer build
          SuitePeer.withCleanup
            (h2TwoStreamsScenario failures lp e peer.port)
            #[("H2 nghttp2 fixture peer", peer.stop),
              ("H2 nghttp2 peer build directory", SuitePeer.removeTemp build.tempDir)]
        catch error => do
          failures.add (label ++ ": nghttp2 peer setup") (toString error)
          try SuitePeer.removeTemp build.tempDir catch _ => pure ()
          pure false
      let removed ← failures.true
        (label ++ ": the temporary peer build directory was removed")
        (!(← System.FilePath.pathExists build.tempDir))
      pure (outcome && removed)

/-! ## The tracked indexed-body peer and the offset-contiguity session case -/

/-- The compiled peer binary and the temporary directory that holds it. -/
structure IndexedPeerBuild where
  executable : System.FilePath
  tempDir : System.FilePath

/-- One running peer instance: its loopback port and the action that kills and reaps it. -/
structure ModePeer where
  port : Nat
  stop : IO Unit

/-- Compile the tracked `fixtures/h2/h2-peer.c` peer into a fresh temporary directory. The
OpenSSL libraries are required by its TLS modes and linked unconditionally. A failed compile
removes the temporary directory and reports the compiler output. -/
def buildIndexedPeer (fixturesDir : System.FilePath) : IO IndexedPeerBuild := do
  let tempDir ← IO.FS.createTempDir
  let executable := tempDir / "h2-peer"
  let source := fixturesDir / "h2-peer.c"
  let compiled ←
    try
      IO.Process.output {
        cmd := "cc"
        args := #["-O2", "-std=c11", "-Wall", "-Wextra", "-pthread",
          "-o", executable.toString, source.toString, "-lssl", "-lcrypto"] }
    catch error => do
      SuitePeer.throwAfterCleanup
        s!"cc could not be started for the H2 fixture peer: {error}"
        (SuitePeer.removeTemp tempDir)
  if compiled.exitCode != 0 then do
    SuitePeer.throwAfterCleanup
      s!"cc failed to build the H2 fixture peer: {compiled.stderr.trimAscii.toString}"
      (SuitePeer.removeTemp tempDir)
  pure { executable, tempDir }

/-- Start the `h2-peer.c` peer in `mode` and read its `PORT <n>` readiness line. Any other line
or an out-of-range port is a setup failure; a failed start reaps the child. -/
def startIndexedPeer (build : IndexedPeerBuild) (mode : String) : IO ModePeer := do
  let child ←
    try
      IO.Process.spawn {
        cmd := build.executable.toString
        args := #[mode]
        stdin := .null
        stdout := .piped
        stderr := .null }
    catch error =>
      throw (IO.userError s!"the H2 fixture peer could not be started: {error}")
  let reap := SuitePeer.stopChild child
  let line ←
    try
      SuitePeer.readLineFrom child.stdout 128
    catch error => do
      try reap catch _ => pure ()
      throw (IO.userError s!"reading the H2 peer readiness line failed: {error}")
  let text := line.trimAscii.toString
  let port? : Option Nat :=
    if text.startsWith "PORT " then
      (text.drop 5).toString.toNat?
    else
      none
  match port? with
  | some port =>
    if port == 0 || port > 65535 then do
      try reap catch _ => pure ()
      throw (IO.userError
        s!"the H2 peer reported port {text}, not a nonzero port in 1..65535")
    else do
      pure { port := port, stop := reap }
  | none => do
    try reap catch _ => pure ()
    throw (IO.userError
      s!"the H2 peer printed {reprStr text} instead of a `PORT <n>` readiness line")

/-- The peer's deterministic indexed body: the octet at index `index` is `index % 251`. -/
def indexedBody (size : Nat) : ByteArray :=
  ByteArray.mk (Array.ofFn fun index : Fin size => UInt8.ofNat (index.val % 251))

/-- One bodyless GET through the session over the pinned leanin H2 pool to the tracked
`mux-receive-window` peer: the peer sends a 200 head and 65,527 application octets in the
protocol-default 65,535-octet receive window, then releases the final 4,465 application octets
only after the client returned enough stream and connection credit. The awaited response carries
status 200 and the 69,992-octet indexed body byte-equal by content, so any reordering, gap, or
duplication fails. Teardown leaves the close-failure sink empty and completes `pool.sweep`. -/
def h2OffsetContiguityScenario (failures : Failures)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (port : Nat) : IO Bool := do
  let label := "leanin-h2-offset-contiguity"
  let closeFailures ← IO.mkRef ([] : List (Http.Session.Pool.Origin × TransportLeanin.Error))
  let recordCloseFailure (origin : Http.Session.Pool.Origin)
      (error : TransportLeanin.Error) : IO Unit :=
    closeFailures.modify fun entries => entries ++ [(origin, error)]
  let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
    { maxIdlePerOrigin := 0
      onCloseFailure := recordCloseFailure }
  let sessionConfig : Http.Session.Config TransportLeanin.Error :=
    { classify := fun _ => .permanent
      policy := { maxAttempts := 1 } }
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  let controls ← Controls.withoutStop hooks clock
  let config : Config := { clientKind := .pinned }
  let pool? : Option
      (Http.Session.Pool TransportLeanin.H2.Connection TransportLeanin.Error) ←
    try pure (some (← TransportLeanin.H2.h2Pool poolConfig config e lp (pure controls)))
    catch error => do
      failures.add (label ++ ": h2Pool completes") (toString error)
      pure none
  match pool? with
  | none => pure false
  | some pool => do
      let session : Http.Session.Session TransportLeanin.Error :=
        { config := sessionConfig
          transport := Http.Session.Pool.toTransport pool }
      match ← Http.Session.Session.openStream session (requestFor port "/receive-window") with
      | .error failure => do
          failures.add (label ++ ": the stream opens") (reprStr failure)
          pure false
      | .ok handle =>
        match ← handle.await with
        | .error failure => do
            failures.add (label ++ ": the handle's await") (reprStr failure)
            pure false
        | .ok response => do
            let statusOk ← failures.eq
              (label ++ ": the awaited response reports status 200") 200 response.status.code
            let bodyOk ← failures.eqBytes
              (label ++ ": the awaited body delivers octet i of the indexed pattern at offset i")
              (indexedBody 69992) response.body
            let recorded ← closeFailures.get
            let sinkOk ← failures.that
              (label ++ ": the onCloseFailure sink recorded nothing")
              s!"the sink recorded {recorded.length} entries: {reprStr recorded}"
              recorded.isEmpty
            let sweepOk ←
              try do
                pool.sweep
                pure true
              catch error => do
                failures.add (label ++ ": pool.sweep completes") (toString error)
                pure false
            pure (statusOk && bodyOk && sinkOk && sweepOk)

/-- One suite row: compile the tracked `h2-peer.c`, start it in mode `mux-receive-window`, run
the offset-contiguity session scenario, stop and reap the peer, remove the temporary build
directory, and check its absence. -/
def h2OffsetContiguityCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool :=
  runCase "leanin-h2-offset-contiguity" fun failures => do
    let label := "leanin-h2-offset-contiguity"
    let fixturesDir ← locateH2PeerFixtures
    let build? ←
      try pure (some (← buildIndexedPeer fixturesDir))
      catch error => do
        failures.add (label ++ ": H2 fixture peer build") (toString error)
        pure none
    match build? with
    | none => pure false
    | some build => do
      let outcome ←
        try
          let peer ← startIndexedPeer build "mux-receive-window"
          SuitePeer.withCleanup
            (h2OffsetContiguityScenario failures lp e peer.port)
            #[("H2 fixture peer", peer.stop),
              ("H2 fixture peer build directory", SuitePeer.removeTemp build.tempDir)]
        catch error => do
          failures.add (label ++ ": H2 fixture peer setup") (toString error)
          try SuitePeer.removeTemp build.tempDir catch _ => pure ()
          pure false
      let removed ← failures.true
        (label ++ ": the temporary peer build directory was removed")
        (!(← System.FilePath.pathExists build.tempDir))
      pure (outcome && removed)

/-- Run each case under its own caller-owned carrier loop, so every stream, exchange and
connection the case opens submits on the loop that case created and the loop outlives the whole
case. `Runtime.withCarrierLoop` refuses a nested loop, so no case may open a second one. -/
def run (e : CheckExecutor) (port : Nat) : IO Bool := do
  let mut ok := true
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => fixedCase lp e port) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => chunkedCase lp e port) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => closeCase lp e port) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => noBodyCase lp e port) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => headCase lp e port) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => malformedCase lp e port) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => preflightCase lp e port) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => deadlineCase lp e port) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => redirectCase lp e port) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => earlyHeadWriteFailureCase lp e port) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => closeBeforeBodyPullCase lp e port) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => preSourceStopCase lp e port) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => finalResponseWhileSendingCase lp e port) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => h2TwoStreamsCase lp e) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => h2OffsetContiguityCase lp e) && ok
  pure ok

end SuiteLeanin
