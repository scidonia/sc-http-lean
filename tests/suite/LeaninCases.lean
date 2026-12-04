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
  exposes it.
-/
import TransportLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import Std.Sync.Mutex
import SuiteReport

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
  pure ok

end SuiteLeanin
