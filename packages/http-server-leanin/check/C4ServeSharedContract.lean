/-
  C4: the package-local `serveShared` route forwards its handler's response to a real client.

  Actor: a consumer of `http-server-leanin` that owns a `ServerContext`, a bound
  `LeanIn.Runtime.Listener`, and the caller thread's runtime loop.

  Boundary: the public `HttpServerLeanin.serveShared` route, started with `LeanIn.Runtime.runOn`
  on the caller's `Runtime.withCarrierLoop` continuation and serving the consumer's already-bound
  listener; one ordinary exchange crosses that listener over `127.0.0.1`.

  Given: one caller-owned loop, one executor, a listener bound on `127.0.0.1` at an ephemeral
  port, and a `ServerContext` whose loop and executor are that same pair. The context's client
  pool is constructed for the same pair because the public context carries it; the handler never
  uses it. The handler returns a response with status 207 whose body source is a finite,
  in-memory, one-piece source carrying the exact bytes `C4-shared-handler-result`. The consumer
  runs `HttpServerLeanin.serveShared context listener handler` with `LeanIn.Runtime.runOn`.

  When: the consumer's deterministic loopback client sends one `GET /c4` request to the bound
  listener and reads the single response through connection close.

  Then: the actual wire response is parsed, and the parsed status code and parsed body bytes are
  bound to the status of the exact response the handler returned and to the bytes its body source
  yields. Presence of expected text in the raw bytes is not the assertion.

  Why: C4 pins the shared-scheduled route forwarding the handler's result through the
  caller-owned listener and loop. It does not assert a handler-result type or an internal
  scheduling call, and it is not C5 pool evidence: the pool is context data and is never used.
  No keep-alive, streaming, malformed-request or limit behavior is covered.

  Run from the package directory:
    lake build http-server-leanin-c4-check && lake exe http-server-leanin-c4-check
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

namespace C4ServeSharedContract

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

/-! ## The handler's response -/

/-- A finite, in-memory body source: its reader yields the one piece and then reports the end.
Each `openReader` starts a fresh cursor, so opening the source does not consume the response. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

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

/-- The status code and body bytes the wire carries, parsed by the shared response decoder
rather than by reading substrings of the raw bytes. -/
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

/-- One ordinary request: a fixed target and a request-side close so the connection's end marks
the response's end. -/
def c4Request : ByteArray :=
  "GET /c4 HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

/-- The `Runtime.runOn` program: it starts the documented route on the caller's loop and executor
and keeps the serve task active on that loop. That start is the program's setup, not a boundary
action. The sole boundary action is then the check-owned loopback client sending one `GET /c4` to
the bound listener and reading every response byte until the connection closes. Teardown stops the
serving loop, whose accept loop drains and returns, and the wire bytes are returned as a value. -/
def serveAndExchange (context : HttpServerLeanin.ServerContext 256)
    (listener : LeanIn.Runtime.Listener)
    (handler : HttpServerLeanin.SharedHandler (HttpServerLeanin.ServerContext 256))
    (executor : LeanIn.Runtime.Executor 256) (port : Nat) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let serveHandle ← LeanIn.Task.MonadAsync.spawn
    (HttpServerLeanin.serveShared context listener handler)
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send client c4Request
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  monadLift executor.stop
  let _ ← (LeanIn.Task.MonadAwait.await serveHandle : LeanIn.Task.EAsync IO.Error Unit)
  pure wire

/-! ## The scenario -/

def runCheck : IO Bool := do
  -- One executor; the listener is bound inside the loop continuation below, so its accept and
  -- every connection operation belong to the loop the context names.
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
    let address ← LeanIn.Runtime.Listener.sockName listener
    let port :=
      match address with
      | .v4 bound => bound.port.toNat
      | .v6 bound => bound.port.toNat
    let hooks ← LeanIn.Runtime.Hooks.new
    let clock := LeanIn.Runtime.Clock.live hooks
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let pool ← TransportLeanin.pooledPool poolConfig {} executor loop (pure controls)
    let context : HttpServerLeanin.ServerContext 256 :=
      { loop := loop, executor := executor, pool := pool }
    let handlerBody : ByteArray := "C4-shared-handler-result".toUTF8
    let bodySource : BodySource :=
      { length := some handlerBody.size, openReader := onePieceReader handlerBody }
    let handlerResponse : Http.Server.Response :=
      { status := { code := 207 }, body := some bodySource }
    let handler : HttpServerLeanin.SharedHandler (HttpServerLeanin.ServerContext 256) :=
      fun _context _request => pure handlerResponse
    -- The bytes the handler's own body source yields, not a retyped literal.
    let expectedBody ← drainSource bodySource
    let exchange ← LeanIn.Runtime.runOn loop executor
      (serveAndExchange context listener handler executor port)
    match exchange with
    | .error error => do
      reportFailure "C4: the consumer's one exchange completes" s!"the route failed: {error}"
      pure false
    | .ok wire => do
      IO.println "PASS C4: the serveShared route returns after its one exchange"
      match parseWireResponse wire with
      | .error detail => do
        reportFailure "C4: the served response parses" detail
        pure false
      | .ok parsed => do
        let statusOk ← checkEq
          "C4: the promised status is the status code of the response the handler returned"
          handlerResponse.status.code parsed.statusCode
        let bodyOk ← checkEqBytes
          "C4: the promised body is the bytes the handler's body source yields"
          expectedBody parsed.body
        pure (statusOk && bodyOk)

end C4ServeSharedContract

open C4ServeSharedContract

def main : IO UInt32 := do
  let ok ← runCheck
  if ok then do
    IO.println "C4 serveShared contract: all assertions passed"
    pure 0
  else do
    IO.println "C4 serveShared contract: at least one assertion failed"
    pure 1
