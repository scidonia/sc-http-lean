/-
  C5: a served handler forwards one pooled upstream response through the public route.

  Actor: a package consumer that owns one caller-thread `Runtime.withCarrierLoop` continuation
  and its executor, creates `ServerContext` with the public `ServerContext.create`, and binds its
  local loopback listener inside that continuation.

  Boundary: one external loopback client request through the public `HttpServerLeanin.serveShared`
  route on the listener's `/c5` target. That served handler calls the public
  `Http.Session.Pool.sendBounded context.pool` against the same public `serveShared` route on the
  same loop at the `/c5/upstream` target, then returns the pool response. The scenario never calls
  factory internals and never supplies a pool of its own: the context's pool is the one
  `ServerContext.create` built for that loop and executor.

  Given: one caller-owned loop, one executor, and one loopback listener bound at an ephemeral
  port, all inside the same continuation; the routed handler answers `/c5/upstream` with the
  upstream response and `/c5` with the downstream pool call. The upstream response has status 201
  whose body source is a finite, in-memory, one-piece source carrying the exact bytes
  `C5-upstream-handler-result`. The downstream handler's pool request names the listener's own
  port; a pool call that returns an error becomes a distinct 599 fallback, so the same
  parsed-response relation assertions run and fail rather than aborting setup.

  When: the consumer's loopback client sends one `GET /c5` request to the listener and reads the
  single response through connection close.

  Then: the downstream wire response is parsed, and the parsed status code and parsed body bytes
  are bound to the status of the exact upstream handler response and to the bytes its own body
  source yields. Presence of expected text in the raw bytes is not the assertion.

  Clocks: the context's `Controls` are backed by a `HarnessClock` and the pool configuration's
  `now` is the fixed function `pure 0`, so no assertion here reads elapsed time and no test
  advances a clock. The production `TransportLeanin` connect timeout and the public `serveShared`
  route's accept polling run on their own production clocks, as they do outside this check.

  Why: the handler's client pool must reach the loop and executor the caller gave the context, and
  a response built from the pool's result must reach the client through the same route. C3 and C4
  never use the context's pool.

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

/-- One external request to the listener's downstream target: a fixed target and a request-side
close so the connection's end marks the response's end. -/
def c5Request : ByteArray :=
  "GET /c5 HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

/-- The port a listener is bound to. -/
def listenerPort (listener : LeanIn.Runtime.Listener) : IO Nat := do
  let address ← LeanIn.Runtime.Listener.sockName listener
  match address with
  | .v4 bound => pure bound.port.toNat
  | .v6 bound => pure bound.port.toNat

/-- The `Runtime.runOn` program: start the documented `serveShared` route on the caller's loop and
executor, run the one external exchange, then stop the executor and drain the serve task. The
route start is the program's setup, not the boundary action; the client's request to the
listener's `/c5` target is the sole boundary action. -/
def serveAndExchange (context : HttpServerLeanin.ServerContext 256)
    (listener : LeanIn.Runtime.Listener)
    (handler : HttpServerLeanin.SharedHandler (HttpServerLeanin.ServerContext 256))
    (executor : LeanIn.Runtime.Executor 256) (port : Nat) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let serveHandle ← LeanIn.Task.MonadAsync.spawn
    (HttpServerLeanin.serveShared context listener handler)
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send client c5Request
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  LeanIn.Net.Tcp.close client
  monadLift executor.stop
  let _ ← (LeanIn.Task.MonadAwait.await serveHandle : LeanIn.Task.EAsync IO.Error Unit)
  pure wire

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
  -- One executor; the listener is bound inside the loop continuation below, so its accept and
  -- every connection operation, the handler's pooled call included, belong to the loop the
  -- context names.
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
    let port ← listenerPort listener
    let hooks ← LeanIn.Runtime.Hooks.new
    -- A `HarnessClock` gives the pool controls a fixed instant, so pool timing is deterministic;
    -- no assertion in this scenario reads elapsed time, and the test never advances the clock.
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
      (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    -- The exact upstream handler response: its status is the value the downstream assertion reads,
    -- and its source is the source whose yielded bytes the assertion binds to.
    let upstreamBody : ByteArray := "C5-upstream-handler-result".toUTF8
    let upstreamSource : BodySource :=
      { length := some upstreamBody.size, openReader := onePieceReader upstreamBody }
    let upstreamResponse : Http.Server.Response :=
      { status := { code := 201 }, body := some upstreamSource }
    -- The bytes the upstream handler's own body source yields, not a retyped literal.
    let expectedBody ← drainSource upstreamSource
    -- The pool request names the same loopback listener the consumer bound on this loop.
    let poolRequest : Http.Request :=
      { method := .get
        url := { scheme := "http", host := "127.0.0.1", port := some port,
                 path := c5UpstreamTarget } }
    -- One served handler carries both targets: `/c5/upstream` is the upstream response, and
    -- `/c5` calls the context's own pool and re-serves the pool's response to the external
    -- client — status, fields, and the bytes the pool assembled. The pool call is an `IO` action,
    -- lifted onto the served handler's `LeanIn.Task.EAsync` channel.
    let handler : HttpServerLeanin.SharedHandler (HttpServerLeanin.ServerContext 256) :=
      fun innerContext request => do
        if request.head.target == c5UpstreamTarget then
          pure upstreamResponse
        else if request.head.target == c5DownstreamTarget then
          let outcome ←
            (monadLift
              (Http.Session.Pool.sendBounded innerContext.pool poolRequest :
                IO (Except (Http.Session.BoundedFailure TransportLeanin.Error)
                  Http.Response)) :
              LeanIn.Task.EAsync IO.Error
                (Except (Http.Session.BoundedFailure TransportLeanin.Error)
                  Http.Response))
          match outcome with
          | .ok response =>
              pure { status := response.status, headers := response.headers,
                     body := some (finiteSource response.body) }
          | .error failure => pure (poolFailureResponse failure)
        else
          pure { status := { code := 404 } }
    let exchange ← LeanIn.Runtime.runOn loop executor
      (serveAndExchange context listener handler executor port)
    match exchange with
    | .error error => do
      reportFailure "C5: the external exchange through the served route completes"
        s!"the route failed: {error}"
      pure false
    | .ok wire => do
      IO.println "PASS C5: the served route returns after the one external exchange"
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
        pure (statusOk && bodyOk)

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
