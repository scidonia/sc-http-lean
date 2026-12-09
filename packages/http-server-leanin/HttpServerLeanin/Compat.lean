/-
  The buffered `Std.Http.Server.Handler` compatibility route.

  A stock handler takes a `Std.Http.Request Std.Http.Body.Stream` whose body is read through the
  stock body interface and returns a `Std.Http.Response` whose body is drained before the
  response is written. This route runs such a handler on this package's `VM` streaming driver: the
  request body is read to completion through the connection's `BodyReader`, the stock body stream
  is built from those bytes, the handler runs to completion in one lifted IO step on the
  connection, and the drained response is written through the driver's writer.

  This is a compatibility path, not a streaming one: the whole request body is buffered before the
  stock handler starts, so the protocol's body ceiling applies to it. The stock handler's
  `onContinue` and `onFailure` are not consulted, because the body is already complete before the
  handler runs and a refusal could not be honoured here; code that needs `Std`'s continue and
  failure contract uses `HttpServerLeanin.StdHandler` and its streaming route. No `Date` is
  generated: the stock handler's response head is written as the handler returned it.
-/
import HttpServerLeanin.Context
import LeanIn.Http.Compat
import LeanIn.Http.H1
import LeanIn.Http.Server
import LeanIn.Runtime.Net
import LeanIn.Runtime.VM
import LeanIn.Task.Error
import Std.Http.Server

namespace HttpServerLeanin.Compat

open LeanIn.Http
open LeanIn.Runtime
open LeanIn.Task

/-! ## The route's options -/

/-- The bounds one compatibility serving route applies.

`limits` is handed to the pinned H1 machine unchanged: the caller's `LeanIn.Http.H1.Limits` keep their values,
`autoContinue` among them. The machine writes its automatic interim `100 Continue` itself when that
field is true, which it is in the default configuration, so a caller suppresses the interim
response with `autoContinue := false`. `stallTimeout` bounds one connection read.

The stock handler's `onContinue` and `onFailure` hooks are never consulted, because the body is
buffered before the handler runs. -/
structure Config where
  /-- The protocol limits the H1 machine applies to each request. -/
  limits : LeanIn.Http.H1.Limits := {}
  /-- The longest a single connection read may wait for bytes or EOF. -/
  stallTimeout : Std.Time.Millisecond.Offset := 12000

/-! ## Running a stock handler -/

/-- Run a stock handler on one buffered request and return its converted response: the request
head and the bytes of the request body become the stock request's `Body.Stream`, the handler runs
under a fresh cancellation context, and its response is drained through the response body
instance into the H1 head and the whole response body. An exception the handler raises stays on
the `VM` error channel. -/
def runStockHandlerVm {σ : Type} [Std.Http.Server.Handler σ] (state : σ)
    (line : Std.Http.Request.Head) (body : ByteArray) : VM (LeanIn.Http.H1.ResponseHead × ByteArray) := do
  let inst : Std.Http.Server.Handler σ := inferInstance
  monadLift (show IO (LeanIn.Http.H1.ResponseHead × ByteArray) from do
    let stream ← LeanIn.Http.Compat.bodyStream body
    let ctx ← BaseIO.toIO Std.CancellationContext.new
    let request : Std.Http.Request Std.Http.Body.Stream := { line, body := stream }
    let response ← Std.Async.Async.block
      (ReaderT.run (inst.onRequest state request) ctx)
    Std.Async.Async.block
      (LeanIn.Http.Compat.responseToLeanIn inst.responseBodyInstance response))

/-- The buffered conversion as the driver's streaming handler: convert the parsed head to the
stock head, read the whole request body, run the stock handler, and write its response. A head the
conversion cannot represent is thrown unchanged, so the driver answers it as the connection's
failure. -/
def ofStockVm {σ : Type} [Std.Http.Server.Handler σ] (state : σ) :
    Server.VmStreamHandler :=
  fun head reader writer => do
    let line ← match LeanIn.Http.Compat.headToStock head with
      | .ok line => pure line
      | .error error => throw error
    let body ← Server.BodyReader.readAll reader
    let (rh, respBody) ← runStockHandlerVm state line body
    Server.Stream.respond writer rh respBody

/-! ## The route -/

/-- Serve a stock handler on the caller-owned loop.

The caller binds the listener and runs this route with `LeanIn.Runtime.runOn` on the same
`Runtime.withCarrierLoop` loop and executor its `ServerContext` names; the route accepts until the
executor is stopping and drains the connections already in flight. Each connection is handed to
LeanIn's H1 streaming driver with the buffered conversion above. -/
def serve {cap : Nat} {σ : Type} [Std.Http.Server.Handler σ] (context : ServerContext cap)
    (listener : LeanIn.Runtime.Listener) (state : σ) (config : Config := {}) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let hooks ← (monadLift (LeanIn.Runtime.Hooks.new : IO LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error LeanIn.Runtime.Hooks)
  let driver : Server.Config :=
    { clock := LeanIn.Runtime.Clock.live hooks
      h1 := config.limits
      stallTimeout := config.stallTimeout }
  let body : LeanIn.Runtime.Conn → LeanIn.Task.EAsync IO.Error Unit := fun conn =>
    Server.serveConnStreamVm driver conn (ofStockVm state)
  LeanIn.Runtime.serveUntilStopped hooks context.executor listener
    (Std.Time.Millisecond.Offset.ofNat 10) body []

end HttpServerLeanin.Compat
