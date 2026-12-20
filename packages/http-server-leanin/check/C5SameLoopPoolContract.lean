/-
  C3: a handler served by the caller-owned route performs its pooled upstream exchange on the
  caller's worker-0 lane. C5: that served handler forwards one pooled upstream response through
  the public route.

  Actor: a package consumer that owns one caller-thread `Runtime.withCarrierLoop` continuation,
  its two-worker executor with one carrier started at executor index 1, and a `ServerContext`
  built with the public `ServerContext.create` over that same loop and executor.

  Boundary: the public `HttpServerLeanin.serveH1SinglePinnedBuffered` route, called on the owner thread of the
  caller's continuation with `loopback 0`, `count? = some 2`, and an `announce` callback that the
  check's dedicated client task waits on. That served handler calls the public
  `Http.Session.Pool.sendBounded context.pool` against the same public route at the
  `/c5/upstream` target, then returns the pool response. The scenario never calls factory
  internals, never supplies a pool of its own, and never builds a nested `Runtime.runOn` client:
  the context's pool is the one `ServerContext.create` built for that loop and executor.

  Given: one caller-owned loop, one two-worker executor with one carrier active at index 1, and
  one `ServerContext` over that pair, all inside the same continuation; the routed handler answers
  `/c5/upstream` with the upstream response and `/c5` with the downstream pool call. The upstream
  response has status 201 whose body source is a finite, in-memory, one-piece source carrying the
  exact bytes `C5-upstream-handler-result`. The downstream handler's pool request names the
  announced port; a pool call that returns an error becomes a distinct 599 fallback, so the same
  parsed-response relation assertions run and fail rather than aborting setup. The caller reads
  its own thread ID on the loop's owner thread before the route starts, and the `/c5` handler
  reads its own thread ID at entry, before its pool call. The route is count-bounded to the two
  connections the scenario causes: the external client's request and the pool's loopback upstream
  exchange.

  When: the dedicated client task waits for `announce`, connects to the announced address, sends
  one `GET /c5` request, and reads the single response through connection close.

  Then: the count-bounded route returns successfully, the pool-backed exchange succeeds, and the
  downstream wire response is parsed. The parsed status code and parsed body bytes are bound to the
  status of the exact upstream handler response and to the bytes its own body source yields;
  presence of expected text in the raw bytes is not the assertion. Independently, the `/c5`
  handler's entry thread ID equals the caller's worker-0 TID, so the handler that issued the pool
  call ran on the caller's own lane while the carrier at executor index 1 was active. Only the
  entry thread ID is compared: the pinned runtime documents the continuation placement of a nested
  `Runtime.runOn` as unclaimed, so a thread the handler observes after its pool call is not part of
  this outcome. The route's `onBodyFailure` recorder is passed and neither read nor asserted here;
  package C4 pins that callback's behavior.

  Clocks: the context's `Controls` are backed by a `HarnessClock` and the pool configuration's
  `now` is the fixed function `pure 0`, so no assertion here reads elapsed time and no test
  advances a clock. The production `TransportLeanin` connect timeout and the public `serveH1SinglePinnedBuffered`
  route's accept polling run on their own production clocks, as they do outside this check.

  Why: the handler's client pool must reach the loop and executor the caller gave the context, a
  response built from the pool's result must reach the client through the same route, and the
  handler that issues the pool call must run on the caller's own lane. C4 never uses the
  context's pool.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-c5-check && lake exe http-server-leanin-c5-check'
-/
import Http.H1
import Http.Server
import Http.Session.Pool
import Http.Wire
import HttpServerLeanin
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import TransportLeanin.Config
import TransportLeanin.Pool

open Http
open Http.Server

namespace C5SameLoopPoolContract

/-! ## Reporting -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEq (label : String) (expected actual : Nat) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {expected}, got {actual}"
    pure false

/-- A readable rendering of body bytes for failure messages. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-- Assert one condition, reporting a caller-supplied detail when it does not hold. -/
def checkTrue (label : String) (condition : Bool) (detail : String) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label detail
    pure false

/-! ## The upstream handler's response -/

/-- A finite, in-memory body source: its reader yields the one piece and then reports the end.
Each `openReader` starts a fresh cursor, so opening the source does not consume the response. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

/-- A finite body source that knows its exact byte count. -/
def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

/-- Drain a body source the way the adapter does, returning exactly the bytes its reader yields.
A reader that reports an error fails here rather than yielding a partial body. -/
partial def drainSource (source : BodySource) : IO ByteArray := do
  let reader ← source.openReader
  let rec go (acc : ByteArray) : IO ByteArray := do
    match ← reader.next with
    | .piece piece => go (acc ++ piece)
    | .end => pure acc
    | .error detail =>
      throw (IO.userError s!"the handler's body source reported the error {detail}")
  go ByteArray.empty

/-! ## The wire response -/

/-- The status code and body bytes the downstream wire carries, parsed by the shared response
decoder rather than by reading substrings of the raw bytes. -/
structure ParsedResponse where
  statusCode : Nat
  body : ByteArray

def parseWireResponse (wire : ByteArray) : Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor .get
  match Http.Wire.Decoder.step {} start wire with
  | .error error => throw s!"the served response does not parse: {repr error}"
  | .needMore _ => throw "the served response ended inside its head or body framing"
  | .terminal _ => throw "the served response ended without a parsed status line"
  | .data body next =>
    match next.head? with
    | none => throw "the served response did not deliver a parsed head"
    | some head =>
      match Http.Wire.Decoder.endOfInput next with
      | .terminal _ => pure { statusCode := head.status.code, body := body }
      | .error error =>
        throw s!"the served response body does not complete: {repr error}"
      | _ => throw "the served response body did not reach its terminal state"

/-! ## The loopback client -/

def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

/-- Put a transport-channel client operation on this check's `IO.Error` channel. -/
def liftNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

/-- One external request to the route's downstream target: a fixed target and a request-side
close so the connection's end marks the response's end. -/
def c5Request : ByteArray :=
  "GET /c5 HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

/-- Read every byte the served connection sends until it ends. -/
def readToEnd (client : LeanIn.Net.Tcp.Client) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-- One external connection to the route's announced port: connect, send the fixed downstream
request, and read the response until the connection ends. The native client closes on every path
out of this helper: after a completed read, and after a send or receive failure, so a failed
exchange never leaves its socket open. -/
def exchange (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let outcome : Except IO.Error ByteArray ← try do
      let _ ← LeanIn.Net.Tcp.send client c5Request
      let wire ← readToEnd client
      pure (.ok wire)
    catch error => pure (.error error)
  LeanIn.Net.Tcp.close client
  match outcome with
  | .ok wire => pure wire
  | .error error => throw error

/-! ## The route's startup handshake -/

/-- The address the route binds, or the failure of a route that stopped before announcing one. -/
structure Announce where
  state : Std.Mutex (Option (Except IO.Error Std.Net.SocketAddress))
  cv : Std.Condvar

def Announce.new : IO Announce := do
  let state ← Std.Mutex.new none
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Announce.publish (announce : Announce) (address : Std.Net.SocketAddress) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.ok address) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.fail (announce : Announce) (error : IO.Error) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.error error) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
        return (Except.error (.userError "the route startup wait woke without a state")))

/-- One served run under the caller-owned route: the caller's worker-0 thread ID, the
count-bounded route's own result, the client task's value, and whether the carrier at executor
index 1 stopped and joined after both. -/
structure ServedRun (α : Type) where
  callerTid : Nat
  route : Except IO.Error Unit
  client : Except IO.Error α
  carrierTeardown : Except IO.Error Unit

/-- Serve `handler` through the public `serveH1SinglePinnedBuffered` route on the calling thread's own
`withCarrierLoop` loop, with one carrier active at executor index 1, and run the check's client on
a dedicated IO task once the route announces its address. `connections` bounds the route's
accepts, so the external request and the handler's pool-backed upstream exchange each admit one
connection and the route returns once both are served. The announced port is published to
`announcedPort` for the handler's own upstream request. The recorder passed as `onBodyFailure`
contains every per-connection failure; this scenario passes it and reads no count from it. -/
def withServedSharedRoute {α : Type} (connections : Nat)
    (announcedPort : IO.Ref (Option Nat))
    (handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256))
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (ServedRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let bodyFailures ← IO.mkRef (#[] : Array IO.Error)
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let hooks ← LeanIn.Runtime.Hooks.new
    -- A `HarnessClock` gives the pool controls a fixed instant, so pool timing is deterministic;
    -- no assertion in this scenario reads elapsed time. The route binds and accepts on this
    -- caller-owned loop with its own hooks, not with the pool's harness clock.
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
      (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    -- The caller's worker-0 TID: this continuation is the loop's owner thread and worker 0's
    -- driver, so the served handler's entry thread is compared with it.
    let callerTid := (← IO.getTID).toNat
    -- One carrier active at executor index 1: the caller keeps worker 0, and the route's
    -- admitted handler must still run on the caller's lane.
    let carriers ← LeanIn.Runtime.startCarriersFrom executor 1 1
    let clientTask ← IO.asTask (do
        match ← Announce.wait announce with
        | .error error => throw error
        | .ok address => do
            let port :=
              match address with
              | .v4 bound => bound.port.toNat
              | .v6 bound => bound.port.toNat
            LeanIn.Runtime.withCarrierLoop fun clientLoop => do
              let result : Except IO.Error α ← try
                  LeanIn.Runtime.runOn clientLoop clientExecutor (client port)
                catch error => pure (.error error)
              match result with
              | .ok value => do
                  clientExecutor.stop
                  pure value
              | .error error => do
                  -- Best-effort cleanup only: a client that stopped early left fewer than
                  -- `connections` accepts, so the serving call would otherwise wait for
                  -- connections that never arrive. Throwaway loopback connect/close attempts
                  -- let a live route reach its bound; the original client error is rethrown
                  -- whatever the cleanup does.
                  let retire : LeanIn.Task.EAsync IO.Error Unit := do
                    for _ in List.range connections do
                      let attempt : LeanIn.Task.EAsync IO.Error Unit := do
                        let probe ← liftNet
                          (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
                        LeanIn.Net.Tcp.close probe
                      let _ : Except IO.Error Unit ← try
                          attempt
                          pure (.ok ())
                        catch error => pure (.error error)
                      pure ()
                  try
                    let _ ← LeanIn.Runtime.runOn clientLoop clientExecutor retire
                    pure ()
                  catch _ => pure ()
                  clientExecutor.stop
                  throw error)
      _root_.Task.Priority.dedicated
    let route : Except IO.Error Unit ← try
        HttpServerLeanin.serveH1SinglePinnedBuffered context (LeanIn.Runtime.loopback 0) (some connections)
          (fun address _ => do
            match address with
            | .v4 bound => announcedPort.set (some bound.port.toNat)
            | .v6 bound => announcedPort.set (some bound.port.toNat)
            Announce.publish announce address)
          handler {}
          (fun error => bodyFailures.modify fun failures => failures.push error)
      catch error => pure (.error error)
    -- A route that stopped before announcing settles the wait with its own failure instead of
    -- leaving the client task blocked on an address that will never be published.
    match route with
    | .error error => Announce.fail announce error
    | .ok () => pure ()
    let clientOutcome : Except IO.Error α ← match ← IO.wait clientTask with
      | .ok value => pure (.ok value)
      | .error error => pure (.error error)
    executor.stop
    LeanIn.Runtime.Carriers.stop carriers
    let carrierTeardown : Except IO.Error Unit ← try
        LeanIn.Runtime.Carriers.join carriers
        pure (.ok ())
      catch error => pure (.error error)
    pure { callerTid := callerTid, route := route, client := clientOutcome,
           carrierTeardown := carrierTeardown }

/-! ## The scenario -/

/-- The downstream target the external client requests. -/
def c5DownstreamTarget : String := "/c5"

/-- The upstream target the pool request names inside the downstream handler. -/
def c5UpstreamTarget : String := "/c5/upstream"

/-- The distinct fallback a failed pool call becomes, so the parsed downstream response runs the
same relation assertions and fails on its status and body rather than aborting setup. -/
def poolFailureResponse (failure : Http.Session.BoundedFailure TransportLeanin.Error) :
    Http.Server.Response :=
  { status := { code := 599 }
    body := some (finiteSource s!"C5-pool-call-failed: {reprStr failure}".toUTF8) }

def runCheck : IO Bool := do
  -- The exact upstream handler response: its status is the value the downstream assertion reads,
  -- and its source is the source whose yielded bytes the assertion binds to.
  let upstreamBody : ByteArray := "C5-upstream-handler-result".toUTF8
  let upstreamSource : BodySource :=
    { length := some upstreamBody.size, openReader := onePieceReader upstreamBody }
  let upstreamResponse : Http.Server.Response :=
    { status := { code := 201 }, body := some upstreamSource }
  -- The bytes the upstream handler's own body source yields, not a retyped literal.
  let expectedBody ← drainSource upstreamSource
  -- The port the route announced, for the handler's own pool request.
  let announcedPort ← IO.mkRef (none : Option Nat)
  -- The `/c5` handler's entry thread ID and its pool result, read after the served run.
  let handlerEntryTid ← IO.mkRef (none : Option Nat)
  let poolSucceeded ← IO.mkRef false
  -- One served handler carries both targets: `/c5/upstream` is the upstream response, and
  -- `/c5` calls the context's own pool and re-serves the pool's response to the external
  -- client — status, fields, and the bytes the pool assembled. The pool call is an `IO` action,
  -- lifted onto the served handler's `LeanIn.Task.EAsync` channel.
  let handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun innerContext request => do
      if request.head.target == c5UpstreamTarget then
        pure upstreamResponse
      else if request.head.target == c5DownstreamTarget then do
        -- The handler's entry thread, read before the pool call; the pool call's own continuation
        -- placement is not part of this outcome.
        let entryTid ← monadLift (show BaseIO UInt64 from IO.getTID)
        handlerEntryTid.set (some entryTid.toNat)
        let port ←
          match ← announcedPort.get with
          | some port => pure port
          | none =>
            throw (IO.userError
              "the downstream handler ran before the route announced its address")
        -- The pool request names the announced port the route is serving on.
        let poolRequest : Http.Request :=
          { method := .get
            url := { scheme := "http", host := "127.0.0.1", port := some port,
                     path := c5UpstreamTarget } }
        let outcome ←
          (monadLift
            (Http.Session.Pool.sendBounded innerContext.pool poolRequest :
              IO (Except (Http.Session.BoundedFailure TransportLeanin.Error)
                Http.Response)) :
            LeanIn.Task.EAsync IO.Error
              (Except (Http.Session.BoundedFailure TransportLeanin.Error)
                Http.Response))
        match outcome with
        | .ok response => do
            poolSucceeded.set true
            pure { status := response.status, headers := response.headers,
                   body := some (finiteSource response.body) }
        | .error failure => pure (poolFailureResponse failure)
      else
        pure { status := { code := 404 } }
  -- Two connections: the external client's request and the handler's pool-backed loopback
  -- upstream exchange.
  let run ← withServedSharedRoute 2 announcedPort handler exchange
  let routeOk ← checkTrue
    "C3: the count-bounded route returns successfully after the downstream and upstream connections"
    (match run.route with
     | .ok () => true
     | .error _ => false)
    (match run.route with
     | .ok () => ""
     | .error error => toString error)
  let teardownOk ← checkTrue
    "C3: the carrier at executor index 1 stops and joins after the route returns"
    (match run.carrierTeardown with
     | .ok () => true
     | .error _ => false)
    (match run.carrierTeardown with
     | .ok () => ""
     | .error error => toString error)
  match run.client with
  | .error error => do
    reportFailure "C5: the external exchange through the served route completes"
      s!"the route failed: {error}"
    pure false
  | .ok wire => do
    IO.println "PASS C5: the served route returns after the one external exchange"
    let entryTid? ← handlerEntryTid.get
    let entryOk ← checkTrue
      "C3: the served handler entered on the downstream target"
      entryTid?.isSome
      s!"the `/c5` handler never ran; the entry TID was {entryTid?}"
    let tidOk ← checkEq
      "C3: the handler entry TID is the caller's worker-0 TID"
      run.callerTid (entryTid?.getD 0)
    let poolOk ← checkTrue
      "C3: the handler's pool-backed exchange to the check-owned local upstream succeeds"
      (← poolSucceeded.get)
      "the handler's pool call returned an error instead of an upstream response"
    match parseWireResponse wire with
    | .error detail => do
      reportFailure "C5: the downstream response parses" detail
      pure false
    | .ok parsed => do
      let statusOk ← checkEq
        "C5: the downstream status is the status of the exact upstream handler response"
        upstreamResponse.status.code parsed.statusCode
      let bodyOk ← checkEqBytes
        "C5: the downstream body is the bytes the upstream handler's body source yields"
        expectedBody parsed.body
      pure (routeOk && teardownOk && entryOk && tidOk && poolOk && statusOk && bodyOk)

end C5SameLoopPoolContract

open C5SameLoopPoolContract

def main : IO UInt32 := do
  let ok ← runCheck
  if ok then do
    IO.println "C5 same-loop pool contract: all assertions passed"
    pure 0
  else do
    IO.println "C5 same-loop pool contract: at least one assertion failed"
    pure 1
