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

  Adapted from the LeanIn `v0.10.1` release (`ec6b1f40`), Apache-2.0, copyright 2026 Scidonia
  Limited: `LeanIn/Http/Compat.lean` (blob
  `a56f1776742c52e4b51c2c4cb77795e5c704d008`), whose buffered stock-handler and body conversion
  were adapted to this package's `VM` and H1 route rather than copied verbatim. That source blob
  is byte-identical in `v0.9.2`. `docs/THIRD_PARTY.md` records the mapping and the changes.
-/
import HttpServerLeanin.Context
import HttpServerLeanin.Dispatch
import HttpServerLeanin.H1
import HttpServerLeanin.StdHandler
import LeanIn.Runtime.Net
import LeanIn.Runtime.VM
import LeanIn.Task.Error
import Std.Http.Server

namespace HttpServerLeanin.Compat

open LeanIn.Runtime
open LeanIn.Task

/-! ## The route's options -/

/-- The bounds one compatibility serving route applies.

`limits` is handed to the package-local H1 machine unchanged: the caller's
`HttpServerLeanin.H1.Limits` keep their values, `autoContinue` among them. The machine writes its
automatic interim `100 Continue` itself when that field is true, which it is in the default
configuration, so a caller suppresses the interim response with `autoContinue := false`.
`stallTimeout` bounds one connection read.

The stock handler's `onContinue` and `onFailure` hooks are never consulted, because the body is
buffered before the handler runs. -/
structure Config where
  /-- The protocol limits the H1 machine applies to each request. -/
  limits : H1.Limits := {}
  /-- The longest a single connection read may wait for bytes or EOF. -/
  stallTimeout : Std.Time.Millisecond.Offset := 12000
  /-- The server telemetry seam. `none` is inert: no hook, clock read, route-template lookup or
  lifecycle is used. -/
  telemetry? : Option ServerTelemetry := none

/-! ## Stock conversions

  These mirror the pinned v0.9.2 `Compat` conversions: the parsed head becomes a stock
  `Std.Http.Request.Head` through the conversion the `Std`-shaped handler layer owns, the request
  body becomes a stock body stream over the bytes already buffered, and a stock response is
  drained through its body instance into a buffered head and body. -/

/-- A stock body stream over bytes this route has already buffered. -/
private def bodyStream (body : ByteArray) : IO Std.Http.Body.Stream :=
  Std.Async.Async.block (Std.Http.Body.stream fun s => do
    unless body.isEmpty do s.send ⟨body, #[]⟩
    s.close)

/-- Drain a stock response body through its `Std.Http.Body` instance. -/
private partial def readBody {α : Type} (inst : Std.Http.Body α) (body : α)
    (acc : ByteArray := .empty) : Std.Async.Async ByteArray := do
  match ← Std.Http.Body.recv (self := inst) body with
  | some chunk => readBody inst body (acc ++ chunk.data)
  | none => pure acc

/-- Convert a stock response to the compatibility head and its buffered body. The stock body is
closed after its bytes are read and also when reading them fails. A close failure after a
successful read propagates unchanged. When the read failed and the close then succeeds, the read
error is rethrown unchanged; when the close fails as well, one `userError` names the read failure
first and the close failure after it, since `IO.Error` has no cause field. -/
private def responseToLeanIn {α : Type} (inst : Std.Http.Body α) (r : Std.Http.Response α) :
    Std.Async.Async (H1.ResponseHead × ByteArray) := do
  let body ← try
      readBody inst r.body
    catch readError => do
      -- Only a close failure is captured here, so a successful close still leaves the read error
      -- as the one this conversion raises.
      let closed : Except IO.Error Unit ← try
          Std.Http.Body.close (self := inst) r.body
          pure (.ok ())
        catch closeError => pure (.error closeError)
      match closed with
      | .ok () => throw readError
      | .error closeError =>
          throw (.userError
            s!"Http.Compat: primary response body read failure: {readError}; additional cleanup failure while closing response body: {closeError}")
  Std.Http.Body.close (self := inst) r.body
  let headers := (r.line.headers.toList.map (fun (n, v) => (n.value, v.value))).toArray
  return ({ status := r.line.status.toCode.toNat, reason := r.line.status.reasonPhrase, headers },
    body)

/-- Read a request body to completion through the driver's reader. The route buffers the whole
body before the stock handler starts; the reader enforces `Limits.maxBody` and reports a
transport failure or abort as usual. -/
private partial def readAll (reader : H1.BodyReader) (acc : ByteArray := .empty) : VM ByteArray := do
  match ← reader.recv 65536 with
  | some chunk => readAll reader (acc ++ chunk)
  | none => pure acc

/-! ## Running a stock handler -/

/-- Run a stock handler on one buffered request and return its converted response: the request
head and the bytes of the request body become the stock request's `Body.Stream`, the handler runs
under a fresh cancellation context, and its response is drained through the response body
instance into the compatibility head and the whole response body. An exception the handler raises
stays on the `VM` error channel. -/
def runStockHandlerVm {σ : Type} [Std.Http.Server.Handler σ] (state : σ)
    (line : Std.Http.Request.Head) (body : ByteArray) : VM (H1.ResponseHead × ByteArray) := do
  let inst : Std.Http.Server.Handler σ := inferInstance
  monadLift (show IO (H1.ResponseHead × ByteArray) from do
    let stream ← bodyStream body
    let ctx ← BaseIO.toIO Std.CancellationContext.new
    let request : Std.Http.Request Std.Http.Body.Stream := { line, body := stream }
    let response ← Std.Async.Async.block
      (ReaderT.run (inst.onRequest state request) ctx)
    Std.Async.Async.block
      (responseToLeanIn inst.responseBodyInstance response))

/-- The buffered conversion as the driver's streaming handler: convert the parsed head to the
stock head, read the whole request body, run the stock handler, and write its response. A head the
conversion cannot represent is thrown unchanged, so the driver answers it as the connection's
failure. -/
def ofStockVm {σ : Type} [Std.Http.Server.Handler σ] (state : σ) : H1.StreamHandler :=
  fun head reader writer => do
    let line ← match StdHandler.headToStock head with
      | .ok line => pure line
      | .error error => throw error
    let body ← readAll reader
    let (rh, respBody) ← runStockHandlerVm state line body
    H1.respond writer rh respBody

/-- The compatibility head's method in the shared core method vocabulary. A method token that is
not valid UTF-8 falls back to `GET`, since the core type has no representation for it. -/
private def coreMethod (h : H1.RequestHead) : Http.Method :=
  match h.method with
  | .get => .get
  | .head => .head
  | .post => .post
  | .put => .put
  | .delete => .delete
  | .patch => .patch
  | .options | .trace | .connect | .other =>
      (Http.Method.ofString? h.methodTokenString).getD .get

/-- The compatibility version in the shared core vocabulary. -/
private def coreVersion (v : H1.Version) : Http.Version :=
  match v with
  | .v10 => { major := 1, minor := some 0 }
  | .v11 => .http11

/-- The decoded request header pairs handed to `ServerStart.headers`, in received order. -/
private def compatStartHeaders (h : H1.RequestHead) : Array (String × String) :=
  h.headers.map fun (name, value) =>
    ((H1.Slice.toString? h.buf name).getD "", (H1.Slice.toString? h.buf value).getD "")

/-- Present a compatibility route's parsed head to the shared application route-template hook,
with decoded headers that validate in the shared `Http.Header` model. -/
private def coreRequestHead (h : H1.RequestHead) : Http.H1.RequestHead :=
  { method := coreMethod h
    target := h.targetString
    version := coreVersion h.version
    headers := h.headers.filterMap fun (name, value) =>
      match H1.Slice.toString? h.buf name, H1.Slice.toString? h.buf value with
      | some name, some value =>
          match Http.Header.ofText? name value with
          | .ok header => some header
          | .error _ => none
      | _, _ => none }

/-- Whether the H1 machine refuses this parsed head with `413` before it invokes its handler. -/
private def fixedBodyOverLimit (limits : H1.Limits) (head : H1.RequestHead) : Bool :=
  let chunked := H1.chunked? head
  let cl := if chunked then 0 else (H1.contentLength? head.buf head.headers).getD 0
  !chunked && cl > limits.maxBody

/-- Classify a raise-channel failure from the compatibility driver; transport failures arrive on
the abort channel instead. -/
private def compatibilityFailureOutcome (error : IO.Error) : Http.Telemetry.Outcome :=
  if H1.isBodyTooLarge error then .failure .bodyTooLarge
  else match error with
  | .userError message =>
      if message.contains "malformed chunk size" || message.contains "body framing" then
        .failure .parse
      else .failure .handler
  | _ => .failure .handler

/-- Wrap the request body reader so decoded body octets read through it are counted for the
request's lifecycle. -/
private def countedReader (state : ServerLifecycleState) (reader : H1.BodyReader) :
    H1.BodyReader :=
  { reader with
    recv := fun n => do
      let chunk? ← reader.recv n
      match chunk? with
      | some chunk =>
          if chunk.isEmpty then pure (some chunk)
          else do
            (monadLift (state.addRequestBytes chunk.size) : VM Unit)
            pure (some chunk)
      | none => pure none }

/-- Wrap the response writer so a successful head records its status and a successful write adds
its payload octets, excluding heads, chunk framing and terminal chunks. A body-forbidden status
or `HEAD` request writes no payload and counts zero. -/
private def countedWriter (state : ServerLifecycleState) (method : H1.Method)
    (statusRef : IO.Ref (Option Nat)) (writer : H1.ResponseWriter) : H1.ResponseWriter :=
  { sendContinue := writer.sendContinue
    start := fun head => do
      writer.start head
      (monadLift (statusRef.set (some head.status) : IO Unit) : VM Unit)
    write := fun bytes => do
      writer.write bytes
      let status? ← (monadLift (statusRef.get : IO (Option Nat)) : VM (Option Nat))
      let allowed := method != .head &&
        match status? with
        | some status => !H1.bodyForbidden status
        | none => false
      if allowed && !bytes.isEmpty then
        (monadLift (state.addResponseBytes bytes.size) : VM Unit)
    finish := writer.finish
    status := writer.status }

/-- The buffered conversion for an active telemetry route: wrap the request reader and response
writer for payload-byte and status accounting, then complete the request's lifecycle once. The
stock `Std.Http.Server.Handler` has no local parameter, so no `Task.Local` is installed on its
computation; the lifecycle's local context is still built and recorded at request start. -/
private def ofStockVmTelemetry {σ : Type} [Std.Http.Server.Handler σ] (state : σ)
    (lifecycles : IO.Ref (Option ServerLifecycleState)) : H1.LocalStreamHandler :=
  fun head _localCtx reader writer => do
    let lifecycle? ← (monadLift (lifecycles.get : IO (Option ServerLifecycleState)) :
      VM (Option ServerLifecycleState))
    (monadLift (lifecycles.set none : IO Unit) : VM Unit)
    let statusRef ← (monadLift (IO.mkRef (none : Option Nat)) : VM (IO.Ref (Option Nat)))
    let reader := match lifecycle? with
      | some lifecycle => countedReader lifecycle reader
      | none => reader
    let writer := match lifecycle? with
      | some lifecycle => countedWriter lifecycle head.method statusRef writer
      | none => writer
    let complete (outcome : Http.Telemetry.Outcome) : VM Unit :=
      match lifecycle? with
      | some lifecycle => (monadLift (lifecycle.complete outcome) : VM Unit)
      | none => pure ()
    VM.tryAbort
      (try
        let line ← match StdHandler.headToStock head with
          | .ok line => pure line
          | .error error => throw error
        let body ← readAll reader
        let (rh, respBody) ← runStockHandlerVm state line body
        H1.respond writer rh respBody
        let status? ← (monadLift (statusRef.get : IO (Option Nat)) : VM (Option Nat))
        match status? with
        | some status => complete (.response { code := status })
        | none => complete (.failure .handler)
      catch error => do
        complete (compatibilityFailureOutcome error)
        throw error)
      fun reason => do
        complete (.failure .transport)
        VM.abort reason

/-- Emit the parse-refusal lifecycle for a compatibility H1 head refused before a parsed head,
matching the driver's `400`/`431`/`413` refusal response. -/
private def refuseHeadLifecycle (runtime : ServerTelemetryRuntime)
    (refusal : H1.HeadRefusal) : IO Unit := do
  let state ← runtime.startRequest fun id =>
    { requestId := id, parseRefusal := true }
  let status : Nat :=
    match refusal with
    | .malformed => 400
    | .headersTooLarge => 431
    | .bodyTooLarge => 413
  state.complete (.response { code := status })

/-- Start the per-request lifecycle for a parsed compatibility head, reporting the route template
once, storing the state for the handler wrapper, and completing a `413` that the driver refuses
before dispatch. -/
private def startParsedLifecycle (runtime : ServerTelemetryRuntime) (limits : H1.Limits)
    (head : H1.RequestHead) (lifecycles : IO.Ref (Option ServerLifecycleState)) :
    IO (Option LeanIn.Task.Local) := do
  let coreHead := coreRequestHead head
  let state ← runtime.startRequest fun id =>
    { requestId := id
      parseRefusal := false
      method := some coreHead.method
      routeTemplate := runtime.config.routeTemplate coreHead
      headers := compatStartHeaders head }
  if fixedBodyOverLimit limits head then
    state.complete (.response { code := 413 })
    lifecycles.set none
  else
    lifecycles.set (some state)
  pure state.local?

/-! ## The route -/

/-- Serve a stock handler on the caller-owned loop (`h1` / `single` / `pinned` / `buffered`).

The caller binds the listener and runs this route with `LeanIn.Runtime.runOn` on the same
`Runtime.withCarrierLoop` loop and executor its `ServerContext` names; the route accepts until the
executor is stopping and drains the connections already in flight. Each connection is handed to
the package-local H1 streaming driver with the buffered conversion above, and the continue
decision is the driver's own automatic answer, so the stock handler's hook is not consulted. -/
def serveH1SinglePinnedBuffered {cap : Nat} {σ : Type} [Std.Http.Server.Handler σ]
    (context : ServerContext cap)
    (listener : LeanIn.Runtime.Listener) (state : σ) (config : Config := {}) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let hooks ← (monadLift (LeanIn.Runtime.Hooks.new : IO LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error LeanIn.Runtime.Hooks)
  let runtime? ← (monadLift (ServerTelemetryRuntime.new config.telemetry?) :
    LeanIn.Task.EAsync IO.Error (Option ServerTelemetryRuntime))
  let driver : H1.Config :=
    { limits := config.limits
      stallTimeout := config.stallTimeout
      continuePolicy := .automatic
      headRefusal? := match runtime? with
        | none => none
        | some runtime => some (refuseHeadLifecycle runtime) }
  let body : LeanIn.Runtime.Conn → LeanIn.Task.EAsync IO.Error Unit := fun conn =>
    match runtime? with
    | none =>
        H1.serveConn driver (LeanIn.Runtime.Clock.live hooks) conn (ofStockVm state)
    | some runtime => do
        let lifecycles ← (monadLift
          (IO.mkRef (none : Option ServerLifecycleState)) :
          LeanIn.Task.EAsync IO.Error (IO.Ref (Option ServerLifecycleState)))
        let localFor : H1.RequestHead → IO (Option LeanIn.Task.Local) :=
          fun head => startParsedLifecycle runtime config.limits head lifecycles
        H1.serveConnWithLocal driver (LeanIn.Runtime.Clock.live hooks) conn localFor
          (ofStockVmTelemetry state lifecycles)
  LeanIn.Runtime.serveUntilStopped hooks context.executor listener
    (Std.Time.Millisecond.Offset.ofNat 10) body []

/-- Deprecated alias of `HttpServerLeanin.Compat.serveH1SinglePinnedBuffered`. -/
@[deprecated "use HttpServerLeanin.Compat.serveH1SinglePinnedBuffered" (since := "2026-12-20")]
abbrev serve := @serveH1SinglePinnedBuffered

end HttpServerLeanin.Compat
