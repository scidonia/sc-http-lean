/-
  The `TransportStd` public-route cases.

  The peer cases each start a real exchange against the tracked loopback fixture peer and observe
  the public `Event` stream: fixed, chunked-with-trailer, close-delimited, 204/304, HEAD, a
  malformed response paired with a valid control, a preflight request refusal paired with a valid
  control, a raw 302 response, and one authorised real-clock deadline against `/stall`. The guarded
  `std-connect` case is the exception: it drives the deterministic carrier-setup seam with fake
  resolution, connect, clock and wait selectors, so it uses no peer and reads no wall time. No case
  asserts elapsed time except the deadline's hard ten-second ceiling.

  The response trailers are visible on this route as `Event.trailers`, so the chunked case binds
  the trailer field rather than reporting a gap.
  No retry or redirect decision is driven through these exchanges. `EngineCases` covers
  the in-memory Session seam, and `PoolCases` covers pooled transport through the concrete
  adapters; adapter-driven Session retry and redirect remain untested.
-/
import TransportStd
import SuiteReport

open Http
open Http.Wire
open TransportStd
open SuiteReport

namespace SuiteStd

def utf8 (text : String) : ByteArray := text.toUTF8

def urlFor (port : Nat) (path : String) : Url :=
  { scheme := "http", host := "127.0.0.1", port := some port, path }

def requestFor (port : Nat) (path : String) (method : Method := .get) : Request :=
  { method, url := urlFor port path }

def header? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header => if header.nameEq name then some header.value else none

def headOf? (events : Array Event) : Option ResponseHead :=
  events.findSome? fun event =>
    match event with
    | .head head => some head
    | _ => none

def trailersOf? (events : Array Event) : Option (Array Header) :=
  events.findSome? fun event =>
    match event with
    | .trailers fields => some fields
    | _ => none

def bodyBytes (events : Array Event) : ByteArray :=
  events.foldl (fun accumulated event =>
    match event with
    | .body bytes => accumulated ++ bytes
    | _ => accumulated) .empty

def hasBody (events : Array Event) : Bool :=
  events.any fun event =>
    match event with
    | .body _ => true
    | _ => false

def lastIsComplete (events : Array Event) : Bool :=
  if events.isEmpty then
    false
  else
    match events[events.size - 1]? with
    | some .complete => true
    | _ => false

/-- Pull every event until the exchange reports no more, or a typed failure ends it. -/
partial def collect (stream : Exchange) (events : Array Event) (fuel : Nat) :
    IO (Except Error (Array Event)) := do
  if fuel == 0 then
    pure (.ok events)
  else
    match ← nextEvent stream with
    | .error error => pure (.error error)
    | .ok none => pure (.ok events)
    | .ok (some event) => collect stream (events.push event) (fuel - 1)

def expectFixed (failures : Failures) (label : String) (port : Nat) : IO Bool := do
  match ← exchange {} (requestFor port "/fixed") with
  | .error error => do
    failures.add label (toString error)
    pure false
  | .ok stream => do
    match ← collect stream #[] 10000 with
    | .error error => do
      failures.add label (toString error)
      pure false
    | .ok events => do
      let a ←
        match headOf? events with
        | none => do
          failures.add (label ++ ": head") "no head event arrived"
          pure false
        | some head => failures.eq (label ++ ": status") 200 head.status.code
      let b ← failures.eqBytes (label ++ ": body") (utf8 "hello")
        (bodyBytes events)
      let c ← failures.true (label ++ ": completion") (lastIsComplete events)
      let d ←
        match trailersOf? events with
        | some fields => failures.eqHeaders (label ++ ": empty trailers") #[] fields
        | none => do
          failures.add (label ++ ": trailers") "no trailer event arrived"
          pure false
      pure (a && b && c && d)

def fixedCase (port : Nat) : IO Bool :=
  runCase "std-fixed" fun failures => expectFixed failures "std-fixed" port

def chunkedCase (port : Nat) : IO Bool :=
  runCase "std-chunked-trailer" fun failures => do
    match ← exchange {} (requestFor port "/chunked") with
    | .error error => do
      failures.add "std-chunked-trailer" (toString error)
      pure false
    | .ok stream => do
      match ← collect stream #[] 10000 with
      | .error error => do
        failures.add "std-chunked-trailer" (toString error)
        pure false
      | .ok events => do
        let a ←
          match headOf? events with
          | none => do
            failures.add "std-chunked-trailer: head" "no head event arrived"
            pure false
          | some head => failures.eq "std-chunked-trailer: status" 200 head.status.code
        let b ← failures.eqBytes "std-chunked-trailer: body" (utf8 "hello")
          (bodyBytes events)
        let c ← failures.true "std-chunked-trailer: completion" (lastIsComplete events)
        let d ←
          match Header.of? "X-Trailer" "yes" with
          | .error error => do
            failures.add "std-chunked-trailer: expected trailer" (reprStr error)
            pure false
          | .ok expected => do
            let found ←
              match trailersOf? events with
              | some fields => failures.eqHeaders "std-chunked-trailer: trailer fields" #[expected] fields
              | none => do
                failures.add "std-chunked-trailer: trailer fields" "no trailer event arrived"
                pure false
            pure found
        pure (a && b && c && d)

def closeCase (port : Nat) : IO Bool :=
  runCase "std-close" fun failures => do
    match ← exchange {} (requestFor port "/close") with
    | .error error => do
      failures.add "std-close" (toString error)
      pure false
    | .ok stream => do
      match ← collect stream #[] 10000 with
      | .error error => do
        failures.add "std-close" (toString error)
        pure false
      | .ok events => do
        let a ←
          match headOf? events with
          | none => do
            failures.add "std-close: head" "no head event arrived"
            pure false
          | some head => failures.eq "std-close: status" 200 head.status.code
        let b ← failures.eqBytes "std-close: body"
          (utf8 "close-delimited") (bodyBytes events)
        let c ← failures.true "std-close: completion" (lastIsComplete events)
        pure (a && b && c)

def noBodyRoute (failures : Failures) (label : String) (port : Nat) (path : String)
    (code : Nat) : IO Bool := do
  match ← exchange {} (requestFor port path) with
  | .error error => do
    failures.add label (toString error)
    pure false
  | .ok stream => do
    match ← collect stream #[] 10000 with
    | .error error => do
      failures.add label (toString error)
      pure false
    | .ok events => do
      let a ←
        match headOf? events with
        | none => do
          failures.add (label ++ ": head") "no head event arrived"
          pure false
        | some head => failures.eq (label ++ ": status") code head.status.code
      let b ← failures.true (label ++ ": no body event") (!hasBody events)
      let c ← failures.true (label ++ ": completion") (lastIsComplete events)
      pure (a && b && c)

def noBodyCase (port : Nat) : IO Bool :=
  runCase "std-no-body" fun failures => do
    let a ← noBodyRoute failures "std-no-body 204" port "/nobody204" 204
    let b ← noBodyRoute failures "std-no-body 304" port "/nobody304" 304
    pure (a && b)

def headCase (port : Nat) : IO Bool :=
  runCase "std-head" fun failures => do
    match ← exchange {} (requestFor port "/head" .head) with
    | .error error => do
      failures.add "std-head" (toString error)
      pure false
    | .ok stream => do
      match ← collect stream #[] 10000 with
      | .error error => do
        failures.add "std-head" (toString error)
        pure false
      | .ok events => do
        let a ←
          match headOf? events with
          | none => do
            failures.add "std-head: head" "no head event arrived"
            pure false
          | some head => failures.eq "std-head: status" 200 head.status.code
        let b ← failures.true "std-head: no body event" (!hasBody events)
        let c ← failures.true "std-head: completion" (lastIsComplete events)
        pure (a && b && c)

def fixedControl (failures : Failures) (label : String) (port : Nat) : IO Bool := do
  match ← exchange {} (requestFor port "/fixed") with
  | .error error => do
    failures.add (label ++ ": valid control") (toString error)
    pure false
  | .ok stream => do
    match ← collect stream #[] 10000 with
    | .error error => do
      failures.add (label ++ ": valid control") (toString error)
      pure false
    | .ok events =>
      failures.eqBytes (label ++ ": valid control body")
        (utf8 "hello") (bodyBytes events)

def malformedCase (port : Nat) : IO Bool :=
  runCase "std-malformed" fun failures => do
    match ← exchange {} (requestFor port "/malformed") with
    | .error error => do
      failures.add "std-malformed" (toString error)
      pure false
    | .ok stream => do
      match ← collect stream #[] 10000 with
      | .error error => do
        let a ← failures.eq "std-malformed: typed wire refusal"
          (.protocolFailed (.wire .duplicateContentLength)) error
        let b ← fixedControl failures "std-malformed" port
        pure (a && b)
      | .ok _ => do
        failures.add "std-malformed" "a malformed response completed"
        pure false

def preflightCase (port : Nat) : IO Bool :=
  runCase "std-preflight" fun failures => do
    let refused ← exchange {} { method := .get, url := { scheme := "ftp", host := "127.0.0.1", path := "/" } }
    let a ←
      match refused with
      | .error (.unsupportedScheme "ftp") => pure true
      | .error error => do
        failures.add "std-preflight: typed unsupported scheme" (toString error)
        pure false
      | .ok _ => do
        failures.add "std-preflight: typed unsupported scheme" "the exchange started"
        pure false
    let b ← fixedControl failures "std-preflight" port
    pure (a && b)

def deadlineCase (port : Nat) : IO Bool :=
  runCase "std-deadline" fun failures => do
    let started ← IO.monoMsNow
    match ← exchange { deadline := some (Std.Time.Millisecond.Offset.ofNat 1000) }
        (requestFor port "/stall") with
    | .error error => do
      failures.add "std-deadline" (toString error)
      pure false
    | .ok stream => do
      match ← nextEvent stream with
      | .error .deadlineExpired => do
        let elapsed := (← IO.monoMsNow) - started
        let a ← failures.true "std-deadline: under the ten-second ceiling" (elapsed < 10000)
        let b ←
          match ← nextEvent stream with
          | .ok none => pure true
          | .error error => do
            failures.add "std-deadline: the terminal exchange reports no more"
              (toString error)
            pure false
          | .ok _ => do
            failures.add "std-deadline: the terminal exchange reports no more"
              "an event arrived after the deadline"
            pure false
        pure (a && b)
      | .error error => do
        failures.add "std-deadline: exact typed deadline error" (toString error)
        pure false
      | .ok _ => do
        failures.add "std-deadline: exact typed deadline error" "an event arrived"
        pure false

/-! ## Carrier-setup connect timeout -/

/-- A one-shot selector that becomes ready when `pulse` is resolved. It stands in for the real
setup timer in the deterministic carrier-setup seam and owns no native timer to cancel. -/
private def pulseSelector (pulse : IO.Promise Unit) : Std.Async.Selector Unit :=
  {
    tryFn := do
      if ← pulse.isResolved then
        return some ()
      else
        return none,
    registerFn := fun waiter => do
      BaseIO.chainTask pulse.result? fun
        | none => return ()
        | some () =>
          let lose := return ()
          let win promise := promise.resolve (.ok ())
          waiter.race lose win,
    unregisterFn := pure () }

/-- The fake setup wait: every call returns a selector over the same caller-resolved pulse, so the
case decides when the setup bound passes without reading a clock. -/
private def pulseWait (pulse : IO.Promise Unit) : Nat → IO (Std.Async.Selector Unit) :=
  fun _ => pure (pulseSelector pulse)

/-- One caller running on its own task. `done` is resolved after the call returns and `result`
holds what it returned, so a case can observe the carrier-setup gates and the fake clock while the
caller is in flight. -/
private structure PendingCall (α : Type) where
  done : IO.Promise Unit
  result : IO.Ref (Option α)
  task : Task (Except IO.Error Unit)

private def startCall {α : Type} (call : IO α) : IO (PendingCall α) := do
  let done ← (IO.Promise.new : IO (IO.Promise Unit))
  let result ← IO.mkRef (none : Option α)
  let task ← IO.asTask do
    try
      result.set (some (← call))
    finally
      done.resolve ()
  pure { done, result, task }

private def finishCall {α : Type} (call : PendingCall α) :
    IO (Except IO.Error (Option α)) := do
  match ← IO.wait call.done.result? with
  | none => pure (.ok none)
  | some () =>
      match ← IO.wait call.task with
      | .error error => pure (.error error)
      | .ok () => pure (.ok (← call.result.get))

private def runCall {α : Type} (call : IO α) : IO (Except IO.Error (Option α)) := do
  finishCall (← startCall call)

private def loopbackAddress (port : Nat) : Std.Net.SocketAddress :=
  .v4 { addr := .ofParts 127 0 0 1, port := UInt16.ofNat port }

/-- One hundred milliseconds is the fake setup bound every case configures. The fake clock starts
at zero, so the bound is reached exactly when a case sets that reading. -/
private def setupBoundMs : Nat := 100

private def setupConfig : Config :=
  { connectTimeout := some (Std.Time.Millisecond.Offset.ofNat setupBoundMs) }

private def expectSetupDeadline (failures : Failures) (label : String) {α : Type}
    (result : Except Error α) : IO Bool :=
  match result with
  | .error .deadlineExpired => pure true
  | .error error => do
      failures.add (label ++ ": exact typed deadline error")
        s!"expected {repr (Error.deadlineExpired)}, got {repr error}"
      pure false
  | .ok _ => do
      failures.add (label ++ ": exact typed deadline error")
        "the caller returned a carrier instead of a setup deadline"
      pure false

private def expectSetupConnectFailure (failures : Failures) (label detail : String)
    {α : Type} (result : Except Error α) : IO Bool :=
  match result with
  | .error (.connectFailed actual) =>
      failures.eq (label ++ ": exact typed connect failure") detail actual
  | .error error => do
      failures.add (label ++ ": exact typed connect failure")
        s!"expected {repr (Error.connectFailed detail)}, got {repr error}"
      pure false
  | .ok _ => do
      failures.add (label ++ ": exact typed connect failure")
        "the caller returned a carrier instead of a connect failure"
      pure false

/-- A connection error that completes at or after the setup bound is classified as the setup
deadline, not as a connect failure. It runs first: on a tree without setup enforcement the gated
cases below cannot complete, so a failure here is reported without waiting on them. -/
private def lateCompletionCase (failures : Failures) (port : Nat) : IO Bool := do
  let label := "std-connect-timeout: late completion is a setup deadline"
  let clock ← IO.mkRef (0 : Nat)
  let entered ← (IO.Promise.new : IO (IO.Promise Unit))
  let gate ← (IO.Promise.new : IO (IO.Promise Unit))
  let pulse ← (IO.Promise.new : IO (IO.Promise Unit))
  let detail := "the connector refused at the setup bound"
  let address := loopbackAddress port
  let hooks : InternalTesting.SetupHooks := {
    now := clock.get,
    resolve := fun _ _ _ => pure (.ok #[address]),
    connect := fun _ => do
      entered.resolve ()
      let _ ← IO.wait gate.result?
      pure (.error (.connectFailed detail)),
    waitUntil := pulseWait pulse }
  let pending ← startCall (InternalTesting.connectWith hooks setupConfig (requestFor port "/late"))
  let _ ← IO.wait entered.result?
  clock.set setupBoundMs
  gate.resolve ()
  let outcome ← finishCall pending
  pulse.resolve ()
  match outcome with
  | .error error => do
      failures.add (label ++ ": caller task") (toString error)
      pure false
  | .ok none => do
      failures.add label "the caller task completed without a result"
      pure false
  | .ok (some result) => expectSetupDeadline failures label result

/-- A name resolution that is still gated when the fake setup bound passes is reported as the
setup deadline, and the gate is still closed when the caller returns. -/
private def pendingResolveCase (failures : Failures) (port : Nat) : IO Bool := do
  let label := "std-connect-timeout: pending name resolution is a setup deadline"
  let clock ← IO.mkRef (0 : Nat)
  let entered ← (IO.Promise.new : IO (IO.Promise Unit))
  let gate ← (IO.Promise.new : IO (IO.Promise Unit))
  let pulse ← (IO.Promise.new : IO (IO.Promise Unit))
  let finished ← (IO.Promise.new : IO (IO.Promise Unit))
  let address := loopbackAddress port
  let hooks : InternalTesting.SetupHooks := {
    now := clock.get,
    resolve := fun _ _ _ => do
      entered.resolve ()
      let _ ← IO.wait gate.result?
      finished.resolve ()
      pure (.ok #[address]),
    connect := fun _ =>
      pure (.error (.connectFailed "the resolution gate released after the bound")),
    waitUntil := pulseWait pulse }
  let pending ← startCall (InternalTesting.connectWith hooks setupConfig (requestFor port "/resolve-gate"))
  let _ ← IO.wait entered.result?
  clock.set setupBoundMs
  pulse.resolve ()
  let outcome ← finishCall pending
  match outcome with
  | .error error => do
      failures.add (label ++ ": caller task") (toString error)
      pure false
  | .ok none => do
      failures.add label "the caller task completed without a result"
      pure false
  | .ok (some result) => do
      let a ← expectSetupDeadline failures label result
      let held ← gate.isResolved
      let b ← failures.true
        "std-connect-timeout: the resolution gate was still closed when the caller returned"
        (!held)
      gate.resolve ()
      let completed? ← IO.wait finished.result?
      let c ← failures.true
        "std-connect-timeout: the pending resolution finished after its gate was released"
        completed?.isSome
      pure (a && b && c)

/-- A connect attempt that is still gated when the fake setup bound passes is reported as the
setup deadline, and the gate is still closed when the caller returns. -/
private def pendingConnectCase (failures : Failures) (port : Nat) : IO Bool := do
  let label := "std-connect-timeout: pending connect is a setup deadline"
  let clock ← IO.mkRef (0 : Nat)
  let entered ← (IO.Promise.new : IO (IO.Promise Unit))
  let gate ← (IO.Promise.new : IO (IO.Promise Unit))
  let pulse ← (IO.Promise.new : IO (IO.Promise Unit))
  let finished ← (IO.Promise.new : IO (IO.Promise Unit))
  let address := loopbackAddress port
  let hooks : InternalTesting.SetupHooks := {
    now := clock.get,
    resolve := fun _ _ _ => pure (.ok #[address]),
    connect := fun _ => do
      entered.resolve ()
      let _ ← IO.wait gate.result?
      finished.resolve ()
      pure (.error (.connectFailed "the connector gate released after the bound")),
    waitUntil := pulseWait pulse }
  let pending ← startCall (InternalTesting.exchangeWith hooks setupConfig (requestFor port "/connect-gate"))
  let _ ← IO.wait entered.result?
  clock.set setupBoundMs
  pulse.resolve ()
  let outcome ← finishCall pending
  match outcome with
  | .error error => do
      failures.add (label ++ ": caller task") (toString error)
      pure false
  | .ok none => do
      failures.add label "the caller task completed without a result"
      pure false
  | .ok (some result) => do
      let a ← expectSetupDeadline failures label result
      let held ← gate.isResolved
      let b ← failures.true
        "std-connect-timeout: the connect gate was still closed when the caller returned"
        (!held)
      gate.resolve ()
      let completed? ← IO.wait finished.result?
      let c ← failures.true
        "std-connect-timeout: the pending connect finished after its gate was released"
        completed?.isSome
      pure (a && b && c)

/-- A refused connect that completes before the fake setup bound keeps its own typed connect
failure; the fake clock reading is the only bound evidence, and no elapsed time is measured. -/
private def preBoundRefusalCase (failures : Failures) (port : Nat) : IO Bool := do
  let label := "std-connect-timeout: pre-bound refusal is typed connectFailed"
  let clock ← IO.mkRef (0 : Nat)
  let pulse ← (IO.Promise.new : IO (IO.Promise Unit))
  let finished ← (IO.Promise.new : IO (IO.Promise Unit))
  let detail := "the connector refused before the setup bound"
  let address := loopbackAddress port
  let hooks : InternalTesting.SetupHooks := {
    now := clock.get,
    resolve := fun _ _ _ => pure (.ok #[address]),
    connect := fun _ => do
      finished.resolve ()
      pure (.error (.connectFailed detail)),
    waitUntil := pulseWait pulse }
  let outcome ← runCall (InternalTesting.connectWith hooks setupConfig (requestFor port "/refusal"))
  pulse.resolve ()
  match outcome with
  | .error error => do
      failures.add (label ++ ": caller task") (toString error)
      pure false
  | .ok none => do
      failures.add label "the caller task completed without a result"
      pure false
  | .ok (some result) => do
      let a ← expectSetupConnectFailure failures label detail result
      let before ← clock.get
      let b ← failures.true
        "std-connect-timeout: the refusal was observed before the setup bound"
        (before < setupBoundMs)
      let completed? ← IO.wait finished.result?
      let c ← failures.true
        "std-connect-timeout: the refused connector completed"
        completed?.isSome
      pure (a && b && c)

/-- The guarded `std-connect` child. A name resolution and a connect each stay gated while the
fake clock advances to the setup bound; a refusal completes before the bound; and a connection
error completing at the bound is classified as the setup deadline. No case reads wall time. -/
def connectTimeoutCase (port : Nat) : IO Bool :=
  runCase "std-connect-timeout" fun failures => do
    if !(← lateCompletionCase failures port) then
      pure false
    else if !(← pendingResolveCase failures port) then
      pure false
    else if !(← pendingConnectCase failures port) then
      pure false
    else
      preBoundRefusalCase failures port

def redirectCase (port : Nat) : IO Bool :=
  runCase "std-redirect-raw" fun failures => do
    match ← exchange {} (requestFor port "/redirect") with
    | .error error => do
      failures.add "std-redirect-raw" (toString error)
      pure false
    | .ok stream => do
      match ← collect stream #[] 10000 with
      | .error error => do
        failures.add "std-redirect-raw" (toString error)
        pure false
      | .ok events => do
        let a ←
          match headOf? events with
          | none => do
            failures.add "std-redirect-raw: head" "no head event arrived"
            pure false
          | some head => do
            let status ← failures.eq "std-redirect-raw: status is returned raw" 302 head.status.code
            let location ← failures.eq "std-redirect-raw: Location is preserved"
              (some "/fixed") (header? head.headers "location")
            pure (status && location)
        let b ← failures.eqBytes "std-redirect-raw: no body is invented"
          ByteArray.empty (bodyBytes events)
        let c ← failures.true "std-redirect-raw: completion" (lastIsComplete events)
        pure (a && b && c)

def run (port : Nat) : IO Bool := do
  let mut ok := true
  ok := (← fixedCase port) && ok
  ok := (← chunkedCase port) && ok
  ok := (← closeCase port) && ok
  ok := (← noBodyCase port) && ok
  ok := (← headCase port) && ok
  ok := (← malformedCase port) && ok
  ok := (← preflightCase port) && ok
  ok := (← redirectCase port) && ok
  pure ok

end SuiteStd
