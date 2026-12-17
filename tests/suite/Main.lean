/-
  The conformance suite entry point.

  One invocation loads the tracked response fixtures, compiles and starts the tracked loopback
  fixture peer, runs every engine, policy, `std`, `leanin`, and HTTP/2 case, stops the peer,
  and returns a nonzero exit status when any case's assertion failed. Each case prints exactly
  one `PASS`, `FAIL`, or `GAP` line; `GAP` names a capability the public surface cannot
  observe and is not a pass.

  Build and run from `tests/suite`:
    nix develop "path:<root>" -c bash -c 'cd tests/suite && lake build && lake exe http-suite'

  The suite invocation is not wrapped in a timeout. The two stalled-peer deadline cases each run
  as a guarded child invoked under `timeout --kill-after=1s 10s`, so a regression that hangs one
  of those cases fails that case instead of hanging the suite. That guard is a process bound, not
  behaviour evidence for the case.
-/
import SuiteReport
import Peer
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Io
import LeanIn.Net.Tcp
import EngineCases
import StdCases
import LeaninCases
import H2Cases
import PoolCases
import PoolPeer
import WebSocketCases
import TracePair
import TransportStd.Pool
import TransportLeanin.Pool

open SuiteReport

namespace SuiteMain

/-- The complete HTTP/1.1 response the fake carriers return: a fixed body the framing and reuse
decision both accept. -/
private def fixedFakeResponse : IO Http.Response := do
  let contentLength ←
    match Http.Header.of? "Content-Length" "5" with
    | .ok header => pure header
    | .error error =>
        throw (IO.userError s!"the fixed fake response header is invalid: {reprStr error}")
  pure {
    version := Http.Version.http11
    status := { code := 200 }
    headers := #[contentLength]
    body := "hello".toUTF8 }

/-- A fake carrier that permits the generic reuse decision but vetoes every carrier, so the pool
must close each finished carrier and a later run must acquire a different one. -/
private def makeFakeLane : IO SuitePool.FakeLane := do
  let next ← IO.mkRef 0
  let carriers ← IO.mkRef (#[] : Array Nat)
  let closed ← IO.mkRef (#[] : Array Nat)
  let response ← fixedFakeResponse
  let carrier : Http.Session.Pool.Carrier Nat SuitePool.FakeError := {
    acquire := fun _ => do
      let id ← next.modifyGet fun current => (current + 1, current + 1)
      carriers.modify fun seen => seen.push id
      pure (.ok id),
    exchange := fun _ _ => pure (.ok response),
    reusable? := fun _ => pure (.ok false),
    close := fun id => do
      closed.modify fun seen => seen.push id
      pure none }
  let config : Http.Session.Pool.Config SuitePool.FakeError := { maxIdlePerOrigin := 1 }
  let pool ← Http.Session.Pool.new config carrier
  pure {
    transport := Http.Session.Pool.toTransport pool,
    trace := do
      pure { carriers := (← carriers.get), closed := (← closed.get) } }

/-- A fake carrier whose close reports one chosen typed error. With `maxIdlePerOrigin = 0` the
pool closes it before returning the completed response, and the configured sink receives the
canonical origin and that error. -/
private def makeCloseLane : IO SuitePool.CloseLane := do
  let captured ← IO.mkRef (#[] : Array SuitePool.FakeClose)
  let response ← fixedFakeResponse
  let carrier : Http.Session.Pool.Carrier Nat SuitePool.FakeError := {
    acquire := fun _ => pure (.ok 0),
    exchange := fun _ _ => pure (.ok response),
    reusable? := fun _ => pure (.ok true),
    close := fun _ => pure (some .chosen) }
  let config : Http.Session.Pool.Config SuitePool.FakeError :=
    { maxIdlePerOrigin := 0,
      onCloseFailure := fun origin error => do
        captured.modify fun seen => seen.push {
          origin := { scheme := origin.scheme, host := origin.host, port := origin.port },
          error } }
  let pool ← Http.Session.Pool.new config carrier
  pure {
    transport := Http.Session.Pool.toTransport pool,
    captures := captured.get }

/-- A fake carrier for POOL2m: it returns the complete fixed response and then the selected
probe error from `reusable?`, records the clean close, and captures the non-throwing close hook's
canonical origin and error. -/
private def makeProbeLane : IO SuitePool.ProbeLane := do
  let closed ← IO.mkRef (#[] : Array Nat)
  let captured ← IO.mkRef (#[] : Array SuitePool.FakeClose)
  let response ← fixedFakeResponse
  let carrier : Http.Session.Pool.Carrier Nat SuitePool.FakeError := {
    acquire := fun _ => pure (.ok 0),
    exchange := fun _ _ => pure (.ok response),
    reusable? := fun _ => pure (.error .chosen),
    close := fun id => do
      closed.modify fun seen => seen.push id
      pure none }
  let config : Http.Session.Pool.Config SuitePool.FakeError :=
    { maxIdlePerOrigin := 1,
      onCloseFailure := fun origin error => do
        captured.modify fun seen => seen.push {
          origin := { scheme := origin.scheme, host := origin.host, port := origin.port },
          error } }
  let pool ← Http.Session.Pool.new config carrier
  pure {
    transport := Http.Session.Pool.toTransport pool,
    captures := captured.get,
    closed := closed.get }

/-- A fake carrier for POOL2n's exchange lane: acquisition yields the stable ID 0, the exchange
throws the lane's original `IO.userError`, and the clean close records its ID. -/
private def makeExchangeThrowLane : IO SuitePool.ExchangeThrowLane := do
  let closed ← IO.mkRef (#[] : Array Nat)
  let failure : IO.Error := IO.userError "pool2n exchange: injected exchange failure"
  let carrier : Http.Session.Pool.Carrier Nat SuitePool.FakeError := {
    acquire := fun _ => pure (.ok 0),
    exchange := fun _ _ => throw failure,
    reusable? := fun _ => pure (.ok true),
    close := fun id => do
      closed.modify fun seen => seen.push id
      pure none }
  let config : Http.Session.Pool.Config SuitePool.FakeError :=
    { maxIdlePerOrigin := 1, now := pure 0 }
  let pool ← Http.Session.Pool.new config carrier
  pure {
    transport := Http.Session.Pool.toTransport pool,
    expected := failure,
    closed := closed.get }

/-- A fake carrier for POOL2n's probe lane: it returns the complete fixed response, then throws
the lane's original `IO.userError` from `reusable?`; the close reports `FakeError.chosen` and
records its stable ID, and the sink records the canonical origin and that chosen error. -/
private def makeProbeThrowLane : IO SuitePool.ProbeThrowLane := do
  let closed ← IO.mkRef (#[] : Array Nat)
  let captured ← IO.mkRef (#[] : Array SuitePool.FakeClose)
  let response ← fixedFakeResponse
  let failure : IO.Error := IO.userError "pool2n probe: injected probe failure"
  let carrier : Http.Session.Pool.Carrier Nat SuitePool.FakeError := {
    acquire := fun _ => pure (.ok 0),
    exchange := fun _ _ => pure (.ok response),
    reusable? := fun _ => throw failure,
    close := fun id => do
      closed.modify fun seen => seen.push id
      pure (some .chosen) }
  let config : Http.Session.Pool.Config SuitePool.FakeError :=
    { maxIdlePerOrigin := 1,
      now := pure 0,
      onCloseFailure := fun origin error => do
        captured.modify fun seen => seen.push {
          origin := { scheme := origin.scheme, host := origin.host, port := origin.port },
          error } }
  let pool ← Http.Session.Pool.new config carrier
  pure {
    transport := Http.Session.Pool.toTransport pool,
    expected := failure,
    closed := closed.get,
    captures := captured.get }

/-- A fake carrier for POOL2n's release lane: the injected clock answers its first read (the
acquisition pass) and throws the lane's original `IO.userError` on the release read; the
exchange returns the complete fixed response, reuse is permitted, and the clean close records
its stable ID. -/
private def makeReleaseThrowLane : IO SuitePool.ReleaseClockLane := do
  let closed ← IO.mkRef (#[] : Array Nat)
  let reads ← IO.mkRef 0
  let failure : IO.Error := IO.userError "pool2n release: injected clock failure"
  let now : IO Nat := do
    let count ← reads.modifyGet fun current => (current + 1, current + 1)
    if count == 1 then pure 0 else throw failure
  let response ← fixedFakeResponse
  let carrier : Http.Session.Pool.Carrier Nat SuitePool.FakeError := {
    acquire := fun _ => pure (.ok 0),
    exchange := fun _ _ => pure (.ok response),
    reusable? := fun _ => pure (.ok true),
    close := fun id => do
      closed.modify fun seen => seen.push id
      pure none }
  let config : Http.Session.Pool.Config SuitePool.FakeError :=
    { maxIdlePerOrigin := 1, now := now }
  let pool ← Http.Session.Pool.new config carrier
  pure {
    transport := Http.Session.Pool.toTransport pool,
    expected := failure,
    closed := closed.get,
    clockReads := reads.get }

/-- A fake-carrier lane over the generic pool with a caller-driven clock. The carrier hands out
monotonically increasing IDs, answers every exchange with the fixed complete response, permits
reuse, and records each acquisition, exchange, and close in order; the clock reading is whatever
the case last set. -/
private def makeClockLane (maxIdlePerOrigin : Nat) (idleTtlMs : Option Nat) :
    IO SuitePool.ClockLane := do
  let now ← IO.mkRef 0
  let next ← IO.mkRef 0
  let events ← IO.mkRef (#[] : Array SuitePool.CarrierEvent)
  let response ← fixedFakeResponse
  let carrier : Http.Session.Pool.Carrier Nat SuitePool.FakeError := {
    acquire := fun _ => do
      let id ← next.modifyGet fun current => (current + 1, current + 1)
      events.modify fun seen => seen.push (.acquire id)
      pure (.ok id),
    exchange := fun id request => do
      events.modify fun seen => seen.push (.exchange id request.url.path)
      pure (.ok response),
    reusable? := fun _ => pure (.ok true),
    close := fun id => do
      events.modify fun seen => seen.push (.close id)
      pure none }
  let config : Http.Session.Pool.Config SuitePool.FakeError :=
    match idleTtlMs with
    | some ttl => { maxIdlePerOrigin := maxIdlePerOrigin, idleTtlMs := ttl, now := now.get }
    | none => { maxIdlePerOrigin := maxIdlePerOrigin, now := now.get }
  let pool ← Http.Session.Pool.new config carrier
  pure {
    transport := Http.Session.Pool.toTransport pool,
    setNow := fun value => now.set value,
    events := events.get,
    idleTtlMs := config.idleTtlMs }

/-- A fresh fake-carrier lane for the POOL4 batch and sweep subcases. `maxIdlePerOrigin = 3`, a
10 ms TTL, and an injected clock let three gated overlapping runs fill the buckets: the first two
release at one stamp, the third after the clock advances. Acquisition expiry and the wired
whole-pool `Pool.sweep` close the two expired carriers through hooks whose first invocation
throws; each close returns its own typed error in expiration order, and each hook records the
canonical origin and its error before throwing. -/
private def makeBatchLane : IO SuitePool.BatchLane := do
  let now ← IO.mkRef 0
  let next ← IO.mkRef 0
  let events ← IO.mkRef (#[] : Array SuitePool.CarrierEvent)
  let hooks ← IO.mkRef (#[] : Array SuitePool.BatchHook)
  let closes ← IO.mkRef 0
  let arrivedA ← (IO.Promise.new : IO (IO.Promise Unit))
  let arrivedB ← (IO.Promise.new : IO (IO.Promise Unit))
  let arrivedC ← (IO.Promise.new : IO (IO.Promise Unit))
  let gateB ← (IO.Promise.new : IO (IO.Promise Unit))
  let gateC ← (IO.Promise.new : IO (IO.Promise Unit))
  let response ← fixedFakeResponse
  let firstError : IO.Error := IO.userError "batch close: first hook failure"
  let secondError : IO.Error := IO.userError "batch close: second hook failure"
  let carrier : Http.Session.Pool.Carrier Nat SuitePool.BatchError := {
    acquire := fun _ => do
      let id ← next.modifyGet fun current => (current + 1, current + 1)
      events.modify fun seen => seen.push (.acquire id)
      pure (.ok id),
    exchange := fun id request => do
      events.modify fun seen => seen.push (.exchange id request.url.path)
      if request.url.path == "/batch-a" then do
        IO.Promise.resolve () arrivedA
        let _ ← IO.wait arrivedB.result!
        let _ ← IO.wait arrivedC.result!
        pure (.ok response)
      else if request.url.path == "/batch-b" then do
        IO.Promise.resolve () arrivedB
        let _ ← IO.wait arrivedA.result!
        let _ ← IO.wait arrivedC.result!
        let _ ← IO.wait gateB.result!
        pure (.ok response)
      else if request.url.path == "/batch-c" then do
        IO.Promise.resolve () arrivedC
        let _ ← IO.wait arrivedA.result!
        let _ ← IO.wait arrivedB.result!
        let _ ← IO.wait gateC.result!
        pure (.ok response)
      else if request.url.path == "/sweep-a" then do
        IO.Promise.resolve () arrivedA
        let _ ← IO.wait arrivedB.result!
        let _ ← IO.wait arrivedC.result!
        pure (.ok response)
      else if request.url.path == "/sweep-b" then do
        IO.Promise.resolve () arrivedB
        let _ ← IO.wait arrivedA.result!
        let _ ← IO.wait arrivedC.result!
        let _ ← IO.wait gateB.result!
        pure (.ok response)
      else if request.url.path == "/sweep-c" then do
        IO.Promise.resolve () arrivedC
        let _ ← IO.wait arrivedA.result!
        let _ ← IO.wait arrivedB.result!
        let _ ← IO.wait gateC.result!
        pure (.ok response)
      else
        pure (.ok response),
    reusable? := fun _ => pure (.ok true),
    close := fun id => do
      let ordinal ← closes.modifyGet fun current => (current + 1, current + 1)
      events.modify fun seen => seen.push (.close id)
      pure (.some (if ordinal == 1 then .first else .second)) }
  let config : Http.Session.Pool.Config SuitePool.BatchError :=
    { maxIdlePerOrigin := 3,
      idleTtlMs := 10,
      now := now.get,
      onCloseFailure := fun origin error => do
        hooks.modify fun seen => seen.push {
          origin := { scheme := origin.scheme, host := origin.host, port := origin.port },
          error }
        match error with
        | .first => throw firstError
        | .second => throw secondError }
  let pool ← Http.Session.Pool.new config carrier
  pure {
    transport := Http.Session.Pool.toTransport pool,
    setNow := fun value => now.set value,
    events := events.get,
    hooks := hooks.get,
    sweep := Http.Session.Pool.sweep pool,
    releaseB := IO.Promise.resolve () gateB,
    releaseC := IO.Promise.resolve () gateC,
    abort := do
      IO.Promise.resolve () arrivedA
      IO.Promise.resolve () arrivedB
      IO.Promise.resolve () arrivedC
      IO.Promise.resolve () gateB
      IO.Promise.resolve () gateC,
    firstFailure := toString firstError,
    secondFailure := toString secondError,
    canonicalOrigin? := fun url =>
      (Http.Session.Pool.Origin.ofUrl? url).map fun origin =>
        { scheme := origin.scheme, host := origin.host, port := origin.port } }

/-- The deterministic idle-expiry case on an injected clock: entries expire at the configured
bound (the default when none is configured), a zero bound expires every idle entry, and expired
closes report their failures. -/
def runPool4 : IO Bool :=
  SuitePool.pool4 makeClockLane makeBatchLane

/-- A fresh `Std.Async` pooled streaming lane over one pool, so its streamed and buffered
operations share the idle bucket. -/
private def stdStreamLane : IO (SuitePool.StreamLane TransportStd.Error) :=
  SuitePool.makeStdStreamLane

/-- The `Std.Async` pooled route: a fresh pool per case, with a finite idle bound of one. -/
private def stdPoolRoutes : SuitePool.Routes TransportStd.Error where
  label := "std"
  make := do
    let pool ← TransportStd.pooledPool { maxIdlePerOrigin := 1 } {}
    pure (Http.Session.Pool.toTransport pool)
  wireFailure? := fun error =>
    match error with
    | .protocolFailed (.wire wire) => some wire
    | _ => none
  stream? := some stdStreamLane

/-- The `Std.Async` pooled route for the missing-fixture peer case: the same finite idle bound,
on a fixed clock, so that case's acquisition and cleanup do not depend on wall time. -/
private def stdPeerFailureRoutes : SuitePool.Routes TransportStd.Error where
  label := "std"
  make := do
    let pool ← TransportStd.pooledPool { maxIdlePerOrigin := 1, now := pure 0 } {}
    pure (Http.Session.Pool.toTransport pool)
  wireFailure? := fun error =>
    match error with
    | .protocolFailed (.wire wire) => some wire
    | _ => none

private def stdVetoRoutes : SuitePool.VetoRoutes TransportStd.Error where
  label := "std"
  makeFake := makeFakeLane
  makeNative := do
    let pool ← TransportStd.pooledPool { maxIdlePerOrigin := 1 } {}
    pure (Http.Session.Pool.toTransport pool)

/-- Run only the `Std.Async` pooled-streaming cases and the route-independent fake-carrier cases,
so the streamed route is measured without starting a LeanIn runtime. -/
def runPoolStreamStdCase : IO UInt32 := do
  let result ←
    try do
      let laneOk ← SuitePool.runStream stdPoolRoutes
      let fakeOk ← SuitePool.runFakeStreamCases
      pure (if laneOk && fakeOk then 0 else 1)
    catch error => do
      IO.println s!"FAIL pool-stream-bootstrap: {error}"
      pure 1
  pure result

/-- Report the named `GAP` a route without a streamed lane produces, rather than counting it as a
pass. -/
def runPoolStreamGapCase : IO UInt32 := do
  let result ←
    try do
      let ok ← SuitePool.runStream stdPeerFailureRoutes
      pure (if ok then 0 else 1)
    catch error => do
      IO.println s!"FAIL pool-stream-gap: {error}"
      pure 1
  pure result

/-- One fresh LeanIn pooled transport. The caller's hooks and clock are created with the pool,
and the `Controls` factory supplies each exchange its own stop token. The transport submits on the
caller's carrier loop, so it must be created and used from the loop's thread inside the
`withCarrierLoop` that produced `lp`. -/
private def makeLeaninTransport (executor : LeanIn.Runtime.Executor 256)
    (lp : LeanIn.Runtime.Io.CarrierLoop) :
    IO (Http.Session.Transport TransportLeanin.Error) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let controls : IO TransportLeanin.Controls := TransportLeanin.Controls.withoutStop hooks clock
  let pool ← TransportLeanin.pooledPool { maxIdlePerOrigin := 1 }
    { connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000 } executor lp controls
  pure (Http.Session.Pool.toTransport pool)

/-- The declared capability gap for `POOL5` on the LeanIn route. A pooled LeanIn transport
submits every carrier operation with `Runtime.runOn` on one caller-owned `CarrierLoop`, and
`runOn` must be called from the thread that owns the loop; the loop is driven only while that
thread is inside its `withCarrierLoop` continuation. Two independent IO callers therefore cannot
each await a pooled exchange on one loop, because neither may drive the other's loop. The missing
capability is a supported off-carrier per-call submit-and-await API for independent IO callers on
one loop. The sequential LeanIn cases and `POOL5-std` stay asserted. -/
private def leaninConcurrencyGap : String :=
  "two independent IO callers each awaiting a pooled exchange on one caller-owned CarrierLoop " ++
    "are unsupported: TransportLeanin submits with Runtime.runOn, which must be called from the " ++
    "thread that owns the loop, and the loop is driven only while that thread is inside its " ++
    "withCarrierLoop continuation, so no independent caller may drive it; the missing capability " ++
    "is a supported off-carrier per-call submit-and-await API for independent IO callers on one " ++
    "loop"

/-- A fresh LeanIn pooled streaming lane over one pool, with the hooks, clock, and per-exchange
stop tokens the buffered route uses, so its streamed and buffered operations share the idle
bucket. The lane submits on `lp`, so it must be built and used on the loop's thread. -/
private def leaninStreamLane (executor : LeanIn.Runtime.Executor 256)
    (lp : LeanIn.Runtime.Io.CarrierLoop) :
    IO (SuitePool.StreamLane TransportLeanin.Error) :=
  SuitePool.makeLeanInStreamLane lp executor

private def leaninPoolRoutes (executor : LeanIn.Runtime.Executor 256)
    (lp : LeanIn.Runtime.Io.CarrierLoop) :
    SuitePool.Routes TransportLeanin.Error where
  label := "leanin"
  make := makeLeaninTransport executor lp
  wireFailure? := fun error =>
    match error with
    | .protocolFailed (.wire wire) => some wire
    | _ => none
  stream? := some (leaninStreamLane executor lp)
  concurrentGap := some leaninConcurrencyGap

private def leaninVetoRoutes (executor : LeanIn.Runtime.Executor 256)
    (lp : LeanIn.Runtime.Io.CarrierLoop) :
    SuitePool.VetoRoutes TransportLeanin.Error where
  label := "leanin"
  makeFake := makeFakeLane
  makeNative := makeLeaninTransport executor lp

def loadFixtures (fixturesDir : System.FilePath) : IO SuiteEngine.Fixtures := do
  let fixed ← SuitePeer.readResponse fixturesDir "fixed.http"
  let chunked ← SuitePeer.readResponse fixturesDir "chunked.http"
  let close ← SuitePeer.readResponse fixturesDir "close.http"
  let nobody204 ← SuitePeer.readResponse fixturesDir "nobody204.http"
  let nobody304 ← SuitePeer.readResponse fixturesDir "nobody304.http"
  let head ← SuitePeer.readResponse fixturesDir "head.http"
  let malformed ← SuitePeer.readResponse fixturesDir "malformed.http"
  let redirect ← SuitePeer.readResponse fixturesDir "redirect.http"
  pure { fixed, chunked, close, nobody204, nobody304, head, malformed, redirect }

/-- The first nonempty line of captured output, so a guarded child contributes one case row. -/
def oneLine (text : String) : Option String :=
  (text.splitOn "\n").find? fun line => !(line.trimAscii.toString.isEmpty)

/-- Run one guarded stalled-peer deadline or synthetic connection-setup case in a child
invocation under the ten-second guard. The child is the same suite executable; `/proc/$PPID/exe`
is this process's binary, resolved inside the shell before `timeout` replaces it. A timeout or a
child without a PASS/FAIL row becomes one FAIL row for the case. -/
def guardDeadline (kind : String) (port : Nat) : IO Bool := do
  let script :=
    "exec timeout --kill-after=1s 10s \"/proc/$PPID/exe\" --deadline-case "
      ++ kind ++ " \"$1\""
  let output? ←
    try
      let output ← IO.Process.output {
        cmd := "bash"
        args := #["-c", script, "http-suite-deadline", toString port] }
      pure (some output)
    catch error => do
      IO.println s!"FAIL {kind}-deadline: the ten-second process guard could not start: {error}"
      pure none
  match output? with
  | none => pure false
  | some output =>
    if output.exitCode == 124 then do
      IO.println s!"FAIL {kind}-deadline: the ten-second process guard expired"
      pure false
    else
      match oneLine output.stdout with
      | none => do
        IO.println
          s!"FAIL {kind}-deadline: the guarded case exited {output.exitCode} without a result"
        pure false
      | some line => do
        IO.println line
        pure (output.exitCode == 0 && line.startsWith "PASS ")

def runAll : IO Bool := do
  let fixturesDir ← SuitePeer.locateFixtures
  let fixtures ← loadFixtures fixturesDir
  let peer ← SuitePeer.start fixturesDir
  SuitePeer.withCleanup (do
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let mut ok := true
    ok := (← PoolPeer.runReaderContract) && ok
    ok := (← SuitePool.runPeerServeFailure stdPeerFailureRoutes) && ok
    ok := (← SuitePool.pool2o stdPeerFailureRoutes) && ok
    ok := (← SuiteEngine.run fixtures) && ok
    ok := (← SuiteStd.run peer.port) && ok
    ok := (← guardDeadline "std" peer.port) && ok
    ok := (← guardDeadline "std-connect" peer.port) && ok
    ok := (← SuiteLeanin.run executor peer.port) && ok
    let closeLane ← makeCloseLane
    ok := (← SuitePool.runCloseDiagnostic closeLane) && ok
    let probeLane ← makeProbeLane
    ok := (← SuitePool.runProbe probeLane) && ok
    let exchangeThrowLane ← makeExchangeThrowLane
    let probeThrowLane ← makeProbeThrowLane
    let releaseThrowLane ← makeReleaseThrowLane
    ok := (← SuitePool.runPool2n exchangeThrowLane probeThrowLane releaseThrowLane) && ok
    ok := (← SuiteMain.runPool4) && ok
    ok := (← SuitePool.run stdPoolRoutes stdVetoRoutes) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp =>
      SuitePool.run (leaninPoolRoutes executor lp) (leaninVetoRoutes executor lp)) && ok
    ok := (← SuitePool.runStream stdPoolRoutes) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp =>
      SuitePool.runStream (leaninPoolRoutes executor lp)) && ok
    ok := (← SuitePool.runFakeStreamCases) && ok
    ok := (← SuitePool.w3NoReuseCase) && ok
    ok := (← SuiteWebSocket.run executor) && ok
    ok := (← SuiteH2.run) && ok
    ok := (← TracePair.run) && ok
    pure ok) #[
    ("fixture peer", peer.stop),
    ("LeanIn runtime", LeanIn.Runtime.Io.stop)]

/-- Run one guarded deadline case in the child invocation. The child starts no fixture peer: it
uses the port the parent passes and prints exactly the case's `runCase` row. -/
def runDeadlineChild (kind portText : String) : IO UInt32 := do
  match portText.toNat? with
  | none => do
    IO.println s!"FAIL {kind}-deadline: the guarded case received an invalid port"
    pure 1
  | some port =>
    let ok ←
      match kind with
      | "std" => SuiteStd.deadlineCase port
      | "std-connect" => SuiteStd.connectTimeoutCase port
      | other => do
        IO.println s!"FAIL {other}-deadline: unknown guarded case"
        pure false
    pure (if ok then 0 else 1)

/-- Run one focused WebSocket case: the child invocation observes a single case without the
whole suite, so a fixed and an isolated-mutant tree can be measured separately. -/
def runWebsocketChild (label : String) (case : LeanIn.Runtime.Executor 256 → IO Bool) :
    IO UInt32 := do
  let result ←
    try
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let ok ← case executor
      pure (if ok then 0 else 1)
    catch error => do
      IO.println s!"FAIL {label}: {error}"
      pure 1
  LeanIn.Runtime.Io.stop
  pure result

/-- Run only the WebSocket clean-close case. -/
def runWebsocketCloseCase : IO UInt32 :=
  runWebsocketChild "websocket-close" SuiteWebSocket.closeCase
/-- Run only the existing engine takeover raw-read compatibility case. -/
def runEngineTakeoverCase : IO UInt32 :=
  runWebsocketChild "engine-switch-takeover" SuiteEngine.switchTakeoverCase

/-- Render a carrier failure by its constructor, so a case that expected one typed result reports
the one it observed. -/
def describeNetError : LeanIn.Net.Error → String
  | .connect message => s!".connect {message}"
  | .dns message => s!".dns {message}"
  | .deadline => ".deadline"
  | .cancelled => ".cancelled"
  | .busy => ".busy"
  | .closed => ".closed"
  | .io message => s!".io {message}"

/-- A write on a client whose owning runtime was released is exactly `LeanIn.Net.Error.closed`.
A standalone caller connects to the suite's fixture peer and sends one `/stall` request inside
`Runtime.runFresh`; that call returns the client and releases the runtime it created, so the
following single nonempty write on that same client has no loop to submit on and must be
classified as closed. The peer's `PORT` line is read before the connect, so its listener is bound
first, and no other case runs. -/
def runFreshClosedCase : IO UInt32 := do
  let fixturesDir ← SuitePeer.locateFixtures
  let peer ← SuitePeer.start fixturesDir
  let result ←
    try
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let address : Std.Net.SocketAddress :=
        .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat peer.port }
      let request : ByteArray :=
        "GET /stall HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8
      let program : LeanIn.Task.EAsync LeanIn.Net.Error LeanIn.Net.Tcp.Client := do
        let client ← LeanIn.Net.Tcp.connectAddr address
        LeanIn.Net.Tcp.transport.sendAll client #[request]
        pure client
      let connected ← LeanIn.Runtime.runFresh executor program
      match connected with
      | .error error => do
          IO.println
            s!"FAIL run-fresh-closed: the caller connects and sends one request inside its own runtime: the typed result was {describeNetError error}"
          pure false
      | .ok client =>
          let outcome ← LeanIn.Runtime.run executor
            (LeanIn.Net.Tcp.transport.sendAll client #[ByteArray.mk #[0x41]])
          match outcome with
          | .error .closed => do
              IO.println
                "PASS run-fresh-closed: a write on a client whose owning runtime was released is exactly the closed typed result"
              pure true
          | .ok () => do
              IO.println
                "FAIL run-fresh-closed: a write on a client whose owning runtime was released is exactly the closed typed result: the write reported success"
              pure false
          | .error error => do
              IO.println
                s!"FAIL run-fresh-closed: a write on a client whose owning runtime was released is exactly the closed typed result: the write reported {describeNetError error}"
              pure false
    catch error => do
      IO.println s!"FAIL run-fresh-closed: {error}"
      pure false
  SuitePeer.withCleanup (pure ()) #[("fixture peer", peer.stop)]
  LeanIn.Runtime.Io.stop
  pure (if result then 0 else 1)


end SuiteMain

def main (args : List String) : IO UInt32 :=
  match args with
  | ["--deadline-case", kind, portText] => SuiteMain.runDeadlineChild kind portText
  | ["--websocket-close-case"] => SuiteMain.runWebsocketCloseCase
  | ["--engine-takeover-case"] => SuiteMain.runEngineTakeoverCase
  | ["--websocket-std-case", name] => do
    try
      let ok ← SuiteWebSocket.runStdCase name
      pure (if ok then 0 else 1)
    catch error => do
      IO.println s!"FAIL {name}: {error}"
      pure 1
  | ["--websocket-std-raw", name] => do
    try
      let ok ← SuiteWebSocket.runStdCase name
      pure (if ok then 0 else 1)
    catch error => do
      IO.println s!"FAIL {name}: {error}"
      pure 1
  | ["--pool4-case"] => do
    try
      let ok ← SuiteMain.runPool4
      pure (if ok then 0 else 1)
    catch error => do
      IO.println s!"FAIL POOL4: {error}"
      pure 1
  | ["--pool-stream-std-case"] => SuiteMain.runPoolStreamStdCase
  | ["--pool-stream-gap-case"] => SuiteMain.runPoolStreamGapCase
  | ["--run-fresh-closed"] => SuiteMain.runFreshClosedCase
  | ["--trace-pair-case"] => do
    let ok ← TracePair.run
    pure (if ok then 0 else 1)
  | _ => do
    try
      let ok ← SuiteMain.runAll
      pure (if ok then 0 else 1)
    catch error => do
      IO.println s!"FAIL suite-bootstrap: {error}"
      pure 1
