/-
  The `TransportStd` public-route cases.

  The peer cases each start a real exchange against the tracked loopback fixture peer and observe
  the public `Event` stream: fixed, chunked-with-trailer, close-delimited, 204/304, HEAD, a
  malformed response paired with a valid control, a preflight request refusal paired with a valid
  control, a raw 302 response, an early final head delivered by `openExchange` while its
  source-backed request body is still unpulled and the peer's typed write failure on a later pull,
  an `Exchange.close` that ends the handle without pulling the deferred body while the peer
  observes the carrier close, a stop signalled after the head that reaches no source effect and no
  request-body byte, and one authorised real-clock deadline against `/stall`. A final-response
  case drives `nextEventWhileSending` against a peer that reads a bounded request-body prefix and
  answers before the gated second pull is released, then checks the one typed refusal the
  abandoned source is owed and the peer's half-close snapshot of any body byte written beyond the
  prefix; a positive control leaves a known suffix queued and proves that snapshot reports it. The
  guarded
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
import Peer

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

/-! ## Early final head while the request body source is unpulled -/

/-- The tracked peer route whose complete final 200 head is written before it consumes the
request body, and whose explicit reset control abortively closes the connection only after the
caller has observed that head. -/
private def earlyHeadPath : String := "/early-head"

/-- STD1: `openExchange` returns before the request body source is first pulled, the first
`nextEvent` is the parsed final 200 head while the source is still unpulled, and a later pull
after the peer's reset reports the typed send failure without changing that head. -/
def earlyHeadWriteFailureCase (port : Nat) : IO Bool :=
  runCase "std-early-head-write-failure" fun failures => do
    let gate ← SuitePeer.FirstEventGate.new
    let sourcePulled ← (IO.Promise.new : IO (IO.Promise Unit))
    let sourceRelease ← (IO.Promise.new : IO (IO.Promise Unit))
    let routeReturned ← (IO.Promise.new : IO (IO.Promise Unit))
    let order ← IO.mkRef false
    let routeResult ← IO.mkRef (none : Option (Except Error Exchange))
    let request : Request :=
      { method := .post
        url := urlFor port earlyHeadPath
        bodySource := some (SuitePeer.earlyHeadBodySource gate sourcePulled sourceRelease
          routeReturned order) }
    let routeTask ← IO.asTask do
      try
        routeResult.set (some (← openExchange {} request))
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
          failures.add "std-early-head-write-failure: the route completes" (toString error)
          pure false
      | .ok () =>
        match ← routeResult.get with
        | none => do
            failures.add "std-early-head-write-failure: the route completes"
              "the exchange call returned no result"
            pure false
        | some (.error error) => do
            failures.add "std-early-head-write-failure: head before the first body pull"
              s!"openExchange returned {repr error} without delivering a handle"
            pure false
        | some (.ok exchange) => do
            match ← nextEvent exchange with
            | .error error => do
                failures.add "std-early-head-write-failure: head before the first body pull"
                  s!"the first pull failed before a head: {repr error}"
                pure false
            | .ok none => do
                failures.add "std-early-head-write-failure: head before the first body pull"
                  "the exchange ended before a response head"
                pure false
            | .ok (some (.head head)) => do
                let status ←
                  failures.eq "std-early-head-write-failure: status" 200 head.status.code
                let unpulled ← failures.true
                  "std-early-head-write-failure: the source is unpulled when the head arrives"
                  (!(← sourcePulled.isResolved))
                SuitePeer.resetEarlyHead port
                IO.Promise.resolve () sourceRelease
                let sendFailed ←
                  match ← nextEvent exchange with
                  | .error (.sendFailed _) => pure true
                  | .error error => do
                      failures.add
                        "std-early-head-write-failure: a later pull reports the typed send failure"
                        s!"expected a send failure, got {repr error}"
                      pure false
                  | .ok none => do
                      failures.add
                        "std-early-head-write-failure: a later pull reports the typed send failure"
                        "the exchange completed without a write failure"
                      pure false
                  | .ok (some _) => do
                      failures.add
                        "std-early-head-write-failure: a later pull reports the typed send failure"
                        "another response event arrived instead of a write failure"
                      pure false
                let pulled ← failures.true
                  "std-early-head-write-failure: the later pull pulls the request-body source"
                  (← sourcePulled.isResolved)
                let retained ← failures.eq
                  "std-early-head-write-failure: the delivered head remains 200"
                  200 head.status.code
                let ordered ← failures.true
                  "std-early-head-write-failure: the route returns before the source is first pulled"
                  (← order.get)
                pure (status && unpulled && sendFailed && pulled && retained && ordered)
            | .ok (some _) => do
                failures.add "std-early-head-write-failure: head before the first body pull"
                  "a non-head event arrived before the response head"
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
private partial def drainEarlyExchange (exchange : Exchange) (fuel : Nat) : IO Unit := do
  if fuel == 0 then
    pure ()
  else
    match ← nextEvent exchange with
    | .error _ => pure ()
    | .ok none => pure ()
    | .ok (some _) => drainEarlyExchange exchange (fuel - 1)

/-- STD2: the parsed 200 head arrives while the request-body source is unpulled; two public
`Exchange.close` calls end the handle without pulling it; the peer observes the carrier close; and
a later pull is terminal with no event. A control exchange in the same run pulls a source built by
the same detector, so both source effects are shown live. -/
def closeBeforeBodyPullCase (port : Nat) : IO Bool :=
  runCase "std-close-before-body-pull" fun failures => do
    let controlOpened ← (IO.Promise.new : IO (IO.Promise Unit))
    let controlPulled ← (IO.Promise.new : IO (IO.Promise Unit))
    let controlRequest : Request :=
      { method := .post
        url := urlFor port earlyHeadClosePath
        bodySource := some (SuitePeer.sourceEffectBodySource controlOpened controlPulled) }
    let controlOk ←
      match ← openExchange {} controlRequest with
      | .error error => do
          failures.add "std-close-before-body-pull: the control route opens" (toString error)
          pure false
      | .ok exchange => do
          let headOk ←
            match ← nextEvent exchange with
            | .ok (some (.head head)) =>
                failures.eq "std-close-before-body-pull: control status" 200 head.status.code
            | .error error => do
                failures.add "std-close-before-body-pull: control head" (toString error)
                pure false
            | .ok none => do
                failures.add "std-close-before-body-pull: control head" "the exchange ended"
                pure false
            | .ok (some _) => do
                failures.add "std-close-before-body-pull: control head"
                  "a non-head event arrived first"
                pure false
          let unpulled ← failures.true
            "std-close-before-body-pull: the control source is unpulled at its head"
            (!(← controlOpened.isResolved) && !(← controlPulled.isResolved))
          let pullOk ←
            match ← nextEvent exchange with
            | .error error => do
                failures.add "std-close-before-body-pull: the control pull completes"
                  (toString error)
                pure false
            | .ok _ => pure true
          let opened ← failures.true
            "std-close-before-body-pull: the control source opens its reader on a pull"
            (← controlOpened.isResolved)
          let pulled ← failures.true
            "std-close-before-body-pull: the control source's first next runs on a pull"
            (← controlPulled.isResolved)
          drainEarlyExchange exchange 8
          let controlClosed ←
            match ← SuitePeer.attempt (SuitePeer.waitEarlyClose port) with
            | .ok _ => pure true
            | .error error => do
                failures.add
                  "std-close-before-body-pull: the peer observes the control carrier close"
                  (toString error)
                pure false
          pure (headOk && unpulled && pullOk && opened && pulled && controlClosed)
    let targetOpened ← (IO.Promise.new : IO (IO.Promise Unit))
    let targetPulled ← (IO.Promise.new : IO (IO.Promise Unit))
    let targetRequest : Request :=
      { method := .post
        url := urlFor port earlyHeadClosePath
        bodySource := some (SuitePeer.sourceEffectBodySource targetOpened targetPulled) }
    let targetOk ←
      match ← openExchange {} targetRequest with
      | .error error => do
          failures.add "std-close-before-body-pull: the target route opens" (toString error)
          pure false
      | .ok exchange => do
          match ← nextEvent exchange with
          | .ok (some (.head head)) => do
              let status ← failures.eq
                "std-close-before-body-pull: target status" 200 head.status.code
              let unpulled ← failures.true
                "std-close-before-body-pull: the target source is unpulled at its head"
                (!(← targetOpened.isResolved) && !(← targetPulled.isResolved))
              let first ← exchange.close
              let closed ←
                match first with
                | .ok _ => pure true
                | .error error => do
                    failures.add "std-close-before-body-pull: the exchange closes" s!"{repr error}"
                    pure false
              let second ← exchange.close
              let idempotent ←
                match second with
                | .ok _ => pure true
                | .error error => do
                    failures.add "std-close-before-body-pull: the second close closes too"
                      s!"{repr error}"
                    pure false
              -- Both closes have returned; read the source before any later demand, which would
              -- pull it on the unimplemented cut and obscure whether close itself did.
              let untouched ← failures.true
                "std-close-before-body-pull: neither close pulls the target source"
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
                          "std-close-before-body-pull: the peer observes the carrier close"
                          (toString error)
                        pure false
                  let terminal ←
                    match ← nextEvent exchange with
                    | .ok none => pure true
                    | .error error => do
                        failures.add "std-close-before-body-pull: the later pull is terminal"
                          (toString error)
                        pure false
                    | .ok (some _) => do
                        failures.add "std-close-before-body-pull: the later pull is terminal"
                          "another event arrived"
                        pure false
                  pure (peerClosed, terminal)
                else
                  pure (true, true)
              pure (status && unpulled && closed && idempotent && untouched && peerClosed
                && terminal)
          | .error error => do
              failures.add "std-close-before-body-pull: target head" (toString error)
              pure false
          | .ok none => do
              failures.add "std-close-before-body-pull: target head" "the exchange ended"
              pure false
          | .ok (some _) => do
              failures.add "std-close-before-body-pull: target head"
                "a non-head event arrived first"
              pure false
    pure (controlOk && targetOk)

/-- STD3: a cancellation signalled after the parsed 200 head and before the deferred pull is
observed before the source's `openReader` or first `next` and before any request-body byte
reaches the peer. A control source in the same run shows both detector markers and the peer's
byte counter live. -/
def preSourceStopCase (port : Nat) : IO Bool :=
  runCase "std-pre-source-stop" fun failures => do
    let controlOpened ← (IO.Promise.new : IO (IO.Promise Unit))
    let controlPulled ← (IO.Promise.new : IO (IO.Promise Unit))
    let controlRequest : Request :=
      { method := .post
        url := urlFor port sourceControlPath
        bodySource := some (SuitePeer.sourceEffectBodySource controlOpened controlPulled) }
    let controlOk ←
      match ← openExchange {} controlRequest with
      | .error error => do
          failures.add "std-pre-source-stop: the control route opens" (toString error)
          pure false
      | .ok exchange => do
          let headOk ←
            match ← nextEvent exchange with
            | .ok (some (.head head)) =>
                failures.eq "std-pre-source-stop: control status" 200 head.status.code
            | .error error => do
                failures.add "std-pre-source-stop: control head" (toString error)
                pure false
            | .ok none => do
                failures.add "std-pre-source-stop: control head" "the exchange ended"
                pure false
            | .ok (some _) => do
                failures.add "std-pre-source-stop: control head"
                  "a non-head event arrived first"
                pure false
          let unpulled ← failures.true
            "std-pre-source-stop: the control source is unpulled at its head"
            (!(← controlOpened.isResolved) && !(← controlPulled.isResolved))
          let pullOk ←
            match ← nextEvent exchange with
            | .error error => do
                failures.add "std-pre-source-stop: the control pull completes" (toString error)
                pure false
            | .ok _ => pure true
          let opened ← failures.true
            "std-pre-source-stop: the control source opens its reader on a pull"
            (← controlOpened.isResolved)
          let pulled ← failures.true
            "std-pre-source-stop: the control source's first next runs on a pull"
            (← controlPulled.isResolved)
          drainEarlyExchange exchange 8
          let (reported, bytes, _) ← SuitePeer.reportBody port sourceControlPath
          let bound ← failures.eq
            "std-pre-source-stop: the control report names its own path"
            sourceControlPath reported
          let counted ← failures.eq
            "std-pre-source-stop: the peer counts the control request body as one byte"
            1 bytes
          pure (headOk && unpulled && pullOk && opened && pulled && bound && counted)
    let targetOpened ← (IO.Promise.new : IO (IO.Promise Unit))
    let targetPulled ← (IO.Promise.new : IO (IO.Promise Unit))
    let cancel ← Cancel.new
    let config : Config := { cancel := some cancel }
    let targetRequest : Request :=
      { method := .post
        url := urlFor port stopBeforeBodyPath
        bodySource := some (SuitePeer.sourceEffectBodySource targetOpened targetPulled) }
    let targetOk ←
      match ← openExchange config targetRequest with
      | .error error => do
          failures.add "std-pre-source-stop: the target route opens" (toString error)
          pure false
      | .ok exchange => do
          match ← nextEvent exchange with
          | .ok (some (.head head)) => do
              let status ← failures.eq
                "std-pre-source-stop: target status" 200 head.status.code
              let unpulled ← failures.true
                "std-pre-source-stop: the target source is unpulled at its head"
                (!(← targetOpened.isResolved) && !(← targetPulled.isResolved))
              -- Signal after the head and before the deferred pull: the guard must see an
              -- already-set stop, not race an in-flight callback.
              Cancel.signal cancel
              let cancelled ←
                match ← nextEvent exchange with
                | .error .cancelled => pure true
                | .error error => do
                    failures.add "std-pre-source-stop: the deferred pull reports cancellation"
                      s!"expected the typed cancellation, got {repr error}"
                    pure false
                | .ok _ => do
                    failures.add "std-pre-source-stop: the deferred pull reports cancellation"
                      "an event arrived instead"
                    pure false
              let noReader ← failures.true
                "std-pre-source-stop: the cancelled pull opens no target reader"
                (!(← targetOpened.isResolved))
              let noNext ← failures.true
                "std-pre-source-stop: the cancelled pull runs no target next"
                (!(← targetPulled.isResolved))
              let (reported, bytes, _) ← SuitePeer.reportBody port stopBeforeBodyPath
              let bound ← failures.eq
                "std-pre-source-stop: the target report names its own path"
                stopBeforeBodyPath reported
              let noBytes ← failures.eq
                "std-pre-source-stop: the peer receives no target request-body byte"
                0 bytes
              pure (status && unpulled && cancelled && noReader && noNext && bound && noBytes)
          | .error error => do
              failures.add "std-pre-source-stop: target head" (toString error)
              pure false
          | .ok none => do
              failures.add "std-pre-source-stop: target head" "the exchange ended"
              pure false
          | .ok (some _) => do
              failures.add "std-pre-source-stop: target head"
                "a non-head event arrived first"
              pure false
    pure (controlOk && targetOk)

/-! ## A final response delivered while the request body source is still being sent -/

/-- The tracked peer route that reads exactly a bounded request-body prefix, then sends the
tracked chunked response with its body and trailer and leaves the connection open and unread. -/
private def prefixResponsePath : String := "/prefix-response"

/-- Drain the response stream up to and including its completion. A typed failure is returned as
an error; a terminal end before completion is returned as the events seen so far. -/
private partial def drainToComplete (stream : Exchange) (events : Array Event) (fuel : Nat) :
    IO (Except Error (Array Event)) := do
  if fuel == 0 then
    pure (.ok events)
  else
    match ← nextEvent stream with
    | .error error => pure (.error error)
    | .ok none => pure (.ok events)
    | .ok (some .complete) => pure (.ok (events.push .complete))
    | .ok (some event) => drainToComplete stream (events.push event) (fuel - 1)

/-- Advance the phase of a final-response tail check. Phase `0` accepts body events until the one
matching trailer; phase `1` accepts the one completion; phase `2` accepts nothing further. Any
other pairing is recorded as phase `3` and stays violated. -/
private def advanceResponseTail (expected : Array Header) (phase : Nat) (event : Event) : Nat :=
  match phase, event with
  | 0, .body _ => 0
  | 0, .trailers fields => if fields == expected then 1 else 3
  | 1, .complete => 2
  | _, _ => 3

/-- Whether the events after the response head are exactly zero or more body events, then one
trailer event whose fields are `expected`, then one completion event, with no head, no second
trailer or completion, no body after the trailer, and nothing after completion. -/
private def responseTailOrdered (events : Array Event) (expected : Array Header) : Bool :=
  events.foldl (advanceResponseTail expected) 0 == 2

/-- The outcome this case exists for: the final response head is delivered while the request body
source still has a piece to supply. `delivered` says a head was observed; `exhausted` says the
source had already reported its end when that head was observed. -/
private def responseBeforeSourceExhaustion (failures : Failures) (delivered exhausted : Bool) :
    IO Bool :=
  failures.true
    "std-final-response-while-sending: the final response is delivered while the request body source is unexhausted"
    (delivered && !exhausted)

/-- A body source that supplies the given pieces in order, declaring their exact total so the
route writes them as raw request-body bytes rather than as chunk framing. -/
private def pieceBodySource (pieces : Array ByteArray) : Http.BodySource :=
  { length := some (pieces.foldl (fun total piece => total + piece.size) 0)
    openReader := do
      let cursor ← IO.mkRef 0
      pure { next := do
        let index ← cursor.get
        match pieces[index]? with
        | some piece => do
            cursor.set (index + 1)
            pure (.piece piece)
        | none => pure .end } }

/-- The queued-byte detector's positive control: the client writes the bounded prefix and then a
known suffix, reads the response, and closes its write side. The peer's half-close snapshot must
report the known suffix as queued, so a snapshot that always read zero could not satisfy it. -/
def prefixQueueDetectorCase (port : Nat) : IO Bool :=
  runCase "std-prefix-queue-detector" fun failures => do
    let firstPiece := "abcd".toUTF8
    let knownSuffix := "efgh".toUTF8
    let request : Request :=
      { method := .post
        url := urlFor port prefixResponsePath
        bodySource := some (pieceBodySource #[firstPiece, knownSuffix]) }
    match ← exchange {} request with
    | .error error => do
        failures.add "std-prefix-queue-detector: the route completes" (toString error)
        pure false
    | .ok exchange => do
        let (reported, prefixBytes) ← SuitePeer.reportPrefix port prefixResponsePath
        let bound ← failures.eq
          "std-prefix-queue-detector: the peer report names its own path"
          prefixResponsePath reported
        let prefixOk ← failures.eq
          "std-prefix-queue-detector: the peer reads exactly the prefix bytes"
          firstPiece.size prefixBytes
        let drained ←
          match ← drainToComplete exchange #[] 32 with
          | .error error => do
              failures.add "std-prefix-queue-detector: the response stream completes"
                (toString error)
              pure false
          | .ok events =>
              failures.true "std-prefix-queue-detector: completion" (lastIsComplete events)
        let _ ← Exchange.close exchange
        let (queueReported, queuePrefix, queuedBytes) ←
          SuitePeer.reportPrefixQueue port prefixResponsePath
        let queueBound ← failures.eq
          "std-prefix-queue-detector: the queue report names its own path"
          prefixResponsePath queueReported
        let queuePrefixOk ← failures.eq
          "std-prefix-queue-detector: the queue report sees the prefix bytes"
          firstPiece.size queuePrefix
        let detector ← failures.eq
          "std-prefix-queue-detector: the detector reports the known suffix as queued"
          knownSuffix.size queuedBytes
        pure (bound && prefixOk && drained && queueBound && queuePrefixOk && detector)

/-- STD4: `nextEventWhileSending` returns the complete final response head while a gated second
request-body pull is still in flight; the peer read exactly the first piece as its bounded prefix
and reported that path; releasing the gate returns the rest piece without it ever reaching the
peer; the remaining response stream arrives, then exactly one typed `sendFailed` for the
abandoned source, and later pulls are terminal. The peer's half-close snapshot reports no body
byte queued beyond the prefix, and a positive control leaves a known suffix queued and proves the
same snapshot reports it. -/
def finalResponseWhileSendingCase (port : Nat) : IO Bool :=
  runCase "std-final-response-while-sending" fun failures => do
    let firstPiece := "abcd".toUTF8
    let restPiece := "efgh".toUTF8
    let source ← SuitePeer.boundedGatedSource firstPiece restPiece
    let request : Request :=
      { method := .post
        url := urlFor port prefixResponsePath
        bodySource := some source.source }
    match ← openExchange {} request with
    | .error error => do
        failures.add "std-final-response-while-sending: the route opens" (toString error)
        pure false
    | .ok exchange => do
        let stepTask ← IO.asTask (nextEventWhileSending exchange)
        try
          let _ ← IO.wait source.secondEntered.result?
          let (reported, prefixBytes) ← SuitePeer.reportPrefix port prefixResponsePath
          let bound ← failures.eq
            "std-final-response-while-sending: the peer report names its own path"
            prefixResponsePath reported
          let exact ← failures.eq
            "std-final-response-while-sending: the peer reads exactly the prefix bytes"
            source.firstSize prefixBytes
          let stepOutcome ← IO.wait stepTask
          let first ←
            match stepOutcome with
            | .error error => throw error
            | .ok result => pure result
          let (delivered, exhausted, status) ←
            match first with
            | .ok (some (.head head)) => do
                let status ← failures.eq
                  "std-final-response-while-sending: status" 200 head.status.code
                pure (true, ← source.ended.isResolved, status)
            | .error error => do
                failures.add
                  "std-final-response-while-sending: the step returns a response head"
                  (toString error)
                pure (false, ← source.ended.isResolved, false)
            | .ok none => do
                failures.add
                  "std-final-response-while-sending: the step returns a response head"
                  "the exchange ended without a head"
                pure (false, ← source.ended.isResolved, false)
            | .ok (some _) => do
                failures.add
                  "std-final-response-while-sending: the step returns a response head"
                  "a non-head event arrived first"
                pure (false, ← source.ended.isResolved, false)
          let gated ← failures.true
            "std-final-response-while-sending: the second source pull is still gated when the head arrives"
            (!(← source.secondReturned.isResolved))
          let pullCount ← source.pulls.get
          let two ← failures.eq
            "std-final-response-while-sending: the source was pulled twice when the head arrives"
            2 pullCount
          let before ← responseBeforeSourceExhaustion failures delivered exhausted
          IO.Promise.resolve () source.release
          let _ ← IO.wait source.secondReturned.result?
          let drained ←
            match ← drainToComplete exchange #[] 32 with
            | .error error => do
                failures.add "std-final-response-while-sending: the response stream completes"
                  (toString error)
                pure false
            | .ok events => do
                match Header.of? "X-Trailer" "yes" with
                | .error error => do
                    failures.add "std-final-response-while-sending: expected trailer"
                      (reprStr error)
                    pure false
                | .ok expected => do
                    let body ← failures.eqBytes "std-final-response-while-sending: body"
                      "hello".toUTF8 (bodyBytes events)
                    let trailer ←
                      match trailersOf? events with
                      | some fields =>
                          failures.eqHeaders
                            "std-final-response-while-sending: trailer fields" #[expected] fields
                      | none => do
                          failures.add "std-final-response-while-sending: trailer fields"
                            "no trailer event arrived"
                          pure false
                    let complete ← failures.true
                      "std-final-response-while-sending: completion" (lastIsComplete events)
                    let ordered ← failures.true
                      "std-final-response-while-sending: the response tail is body* then exactly one matching trailer then exactly one completion"
                      (responseTailOrdered events #[expected])
                    pure (body && trailer && complete && ordered)
          let refused ←
            match ← nextEventWhileSending exchange with
            | .error (.sendFailed _) => pure true
            | .error error => do
                failures.add
                  "std-final-response-while-sending: the first pull after completion is the typed send refusal"
                  s!"expected a send failure, got {repr error}"
                pure false
            | .ok _ => do
                failures.add
                  "std-final-response-while-sending: the first pull after completion is the typed send refusal"
                  "an event or end arrived instead"
                pure false
          let terminal ←
            match ← nextEvent exchange with
            | .ok none => pure true
            | .error error => do
                failures.add
                  "std-final-response-while-sending: the next pull after the refusal is terminal"
                  (toString error)
                pure false
            | .ok (some _) => do
                failures.add
                  "std-final-response-while-sending: the next pull after the refusal is terminal"
                  "another event arrived"
                pure false
          let terminalAgain ←
            match ← nextEventWhileSending exchange with
            | .ok none => pure true
            | .error error => do
                failures.add "std-final-response-while-sending: later pulls stay terminal"
                  (toString error)
                pure false
            | .ok (some _) => do
                failures.add "std-final-response-while-sending: later pulls stay terminal"
                  "another event arrived"
                pure false
          let pullsAfter ← source.pulls.get
          let stable ← failures.eq
            "std-final-response-while-sending: no further source pull after the response"
            pullCount pullsAfter
          let notAdopted ← failures.true
            "std-final-response-while-sending: the released remainder is never adopted"
            (!(← source.ended.isResolved))
          let _ ← Exchange.close exchange
          let (queueReported, queuePrefix, queuedBytes) ←
            SuitePeer.reportPrefixQueue port prefixResponsePath
          let queueBound ← failures.eq
            "std-final-response-while-sending: the queue report names its own path"
            prefixResponsePath queueReported
          let queuePrefixOk ← failures.eq
            "std-final-response-while-sending: the queue report sees the prefix bytes"
            source.firstSize queuePrefix
          let noQueued ← failures.eq
            "std-final-response-while-sending: no request-body byte beyond the prefix reaches the peer"
            0 queuedBytes
          pure (bound && exact && status && gated && two && before && drained && refused
            && terminal && terminalAgain && stable && notAdopted && queueBound && queuePrefixOk
            && noQueued)
        finally
          IO.Promise.resolve () source.release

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
  ok := (← earlyHeadWriteFailureCase port) && ok
  ok := (← closeBeforeBodyPullCase port) && ok
  ok := (← preSourceStopCase port) && ok
  ok := (← prefixQueueDetectorCase port) && ok
  ok := (← finalResponseWhileSendingCase port) && ok
  pure ok

end SuiteStd
