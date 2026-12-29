/-
  The package-local `Std.Http`-shaped streaming route.

  A `Handler` here takes a `Std.Http.Request` and returns a `Std.Http.Response`, so code written
  against `Std.Http.Server`'s request and response metadata runs on this package's caller-owned
  LeanIn loop with only its monad and body types changed: the request body is a live
  `HttpServerLeanin.H1.BodyReader` and the response body a push `ResponseBody`. The route is a
  conversion at dispatch, not a second protocol driver: `serveH1SinglePinnedStreaming` hands each accepted connection to
  the package-local streaming driver, whose handler is the `Std`-shaped conversion below, so the
  request head, body framing, keep-alive, and interim-response decisions stay with the
  compatibility policy the rest of this package's LeanIn serving applies.

  The writer in this module is the route's own policy. It is deliberately not the core
  `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming`/`serveH1SinglePinnedBuffered` final-response writer: those routes write one final
  response and refuse a handler-returned informational status, while this compatibility route
  preserves the pinned v0.9.2 `StdHandler` behavior, including a returned 1xx head as the
  handler's answered response and a 205 that still carries its body. A generated `Date` comes
  only from the clock in `Config.date?`, whose default reads the host clock; the writer reads no
  clock of its own.

  Adapted from the LeanIn `v0.10.1` release (`ec6b1f40`), Apache-2.0, copyright 2026 Scidonia
  Limited: `LeanIn/Http/StdHandler.lean` (blob
  `4aa03948f8778f7801acc9c4498a027359f12da2`), whose `Std.Http` conversions, `Date` and response
  policy, and streaming handler were adapted to this package's driver rather than copied
  verbatim. That source blob is byte-identical in `v0.9.2`. `docs/THIRD_PARTY.md` records the mapping
  and the changes.
-/
import HttpServerLeanin.Context
import HttpServerLeanin.Dispatch
import HttpServerLeanin.H1
import LeanIn.Runtime.Net
import LeanIn.Runtime.VM
import LeanIn.Task.Error
import Std.Http.Server

namespace HttpServerLeanin.StdHandler

open LeanIn.Runtime
open LeanIn.Task

/-! ## The handler shape -/

/-- A response body as the Std-shaped handler returns it: the whole body, or a producer that is
handed a chunk sink and runs once the head is sent. A streamed body with a known length declares
it; otherwise the driver chunks it on HTTP/1.1 and close-delimits it on HTTP/1.0. -/
inductive ResponseBody where
  /-- A response whose body is already complete. -/
  | bytes (data : ByteArray)
  /-- A response produced after its head: the declared length, when it is known, and the writer
  that emits the pieces. -/
  | stream (length? : Option Nat) (write : (ByteArray → VM Unit) → VM Unit)

instance : Inhabited ResponseBody := ⟨.bytes .empty⟩

/-- A request handler over `Std.Http`'s request and response types, with the two hooks the stock
handler has. `onRequest` runs the request; `onContinue` answers an HTTP/1.1
`Expect: 100-continue` before the request body is dispatched; `onFailure` is a notification. -/
structure Handler where
  /-- Answer one request. -/
  onRequest : Std.Http.Request H1.BodyReader → VM (Std.Http.Response ResponseBody)
  /-- Whether to accept `Expect: 100-continue`. -/
  onContinue : Std.Http.Request.Head → VM Bool := fun _ => pure true
  /-- A notification of a handler, head, or transport failure. The failure still takes its usual
  course. -/
  onFailure : IO.Error → VM Unit := fun _ => pure ()
  /-- Answer one request with the per-request ambient `Task.Local` supplied by the route. When
  `some`, the route calls this instead of `onRequest`; when `none`, `onRequest` runs unchanged. -/
  onRequestWithLocal : Option (LeanIn.Task.Local → Std.Http.Request H1.BodyReader →
    VM (Std.Http.Response ResponseBody)) := none

/-! ## The route's options -/

/-- The bounds and clock one `StdHandler` serving route applies.

`limits` is handed to the package-local compatibility driver unchanged. `stallTimeout` bounds one
connection read. `date?` is the route's only source of a generated `Date`, and a provider is the
default: a response that carries no `Date` of its own receives the IMF-fixdate of the instant the
provider reports. An explicit provider is used in place of the default, and `none` disables
generation entirely. -/
structure Config where
  /-- The protocol limits the driver applies to each request. -/
  limits : H1.Limits := {}
  /-- The longest a single connection read may wait for bytes or EOF. -/
  stallTimeout : Std.Time.Millisecond.Offset := 12000
  /-- The wall clock a generated `Date` is read from, as seconds since the Unix epoch. The default
  reads the host clock; `none` disables generation. -/
  date? : Option (IO Int) :=
    some (do return (← Std.Time.Timestamp.now).toSecondsSinceUnixEpoch.val)
  /-- The server telemetry seam. `none` is inert: no hook, clock read, route-template lookup or
  lifecycle is used. -/
  telemetry? : Option ServerTelemetry := none

/-! ## Stock conversions

  These mirror the pinned v0.9.2 `StdHandler` conversions: the parsed head becomes a stock
  `Std.Http.Request.Head`, a stock response head becomes the compatibility head the driver writes,
  and the peer address becomes the stock `RemoteAddr` extension. A head the conversion cannot
  represent is reported as an ordinary error, which the route answers with `400` after notifying
  `onFailure`, as upstream does. -/

/-- The codec's method to the stock method. A token the parser did not classify goes through
`Std.Http.Method.ofString?`. -/
private def methodToStock (h : H1.RequestHead) : Except IO.Error Std.Http.Method :=
  match h.method with
  | .get => .ok .get
  | .head => .ok .head
  | .post => .ok .post
  | .put => .ok .put
  | .delete => .ok .delete
  | .options => .ok .options
  | .patch => .ok .patch
  | .trace => .ok .trace
  | .connect => .ok .connect
  | .other =>
      match Std.Http.Method.ofString? h.methodTokenString with
      | some method => .ok method
      | none => .error (.userError s!"Http.StdHandler: unknown method {h.methodTokenString}")

/-- The codec's protocol version to the stock version. -/
private def versionToStock (v : H1.Version) : Std.Http.Version :=
  match v with | .v10 => .v10 | .v11 => .v11

/-- The request head, with the field slices resolved to stock names and values. The buffered
`Compat` route shares this conversion, as the pinned layer shares it between its two routes. -/
def headToStock (h : H1.RequestHead) : Except IO.Error Std.Http.Request.Head := do
  let method ← methodToStock h
  let uri ← match Std.Http.RequestTarget.parse? h.targetString with
    | some uri => pure uri
    | none => throw (.userError s!"Http.StdHandler: invalid request target {h.targetString}")
  let mut headers := Std.Http.Headers.empty
  for (name, value) in h.headers do
    let name ← match H1.Slice.toString? h.buf name with
      | some name => pure name
      | none => throw (.userError "Http.StdHandler: a header name is not UTF-8")
    let value ← match H1.Slice.toString? h.buf value with
      | some value => pure value
      | none => throw (.userError "Http.StdHandler: a header value is not UTF-8")
    let some stockName := Std.Http.Header.Name.ofString? name
      | throw (.userError s!"Http.StdHandler: invalid header name {name}")
    let some stockValue := Std.Http.Header.Value.ofString? value
      | throw (.userError s!"Http.StdHandler: invalid header value {value}")
    headers := headers.insert stockName stockValue
  return { method, version := versionToStock h.version, uri, headers }

/-- The response head the driver sends for a stock response head. -/
private def responseHead (line : Std.Http.Response.Head) : H1.ResponseHead :=
  { status := line.status.toCode.toNat
    reason := line.status.reasonPhrase
    headers := line.headers.toArray.map fun (name, value) => (name.value, value.value) }

/-- Whether a response head already carries `name` (ASCII case-insensitive). -/
private def hasHeader (rh : H1.ResponseHead) (name : String) : Bool :=
  rh.headers.any fun (field, _) => field.toLower == name

/-- The response's supplied `Content-Length` as one decimal field, or a loud failure for a
repeated field or a value that is not a plain decimal count. -/
private def suppliedContentLength? (rh : H1.ResponseHead) :
    Except IO.Error (Option Nat) :=
  let values := rh.headers.filterMap fun (name, value) =>
    if name.toLower == "content-length" then some value else none
  if values.size > 1 then
    .error (.userError
      s!"Http.StdHandler: the response carries {values.size} Content-Length fields")
  else
    match values[0]? with
    | none => .ok none
    | some text =>
        match text.trimAscii.toString.toNat? with
        | some length => .ok (some length)
        | none => .error (.userError
            s!"Http.StdHandler: the response declares an invalid Content-Length: {reprStr text}")

/-- The `Extensions` a request starts with: the peer's address as
`Std.Http.Server.RemoteAddr`, where `Std.Http.Server` puts it. -/
private def extensionsOf (reader : H1.BodyReader) : Std.Http.Extensions :=
  match reader.peer with
  | some addr => Std.Http.Extensions.empty.insert (Std.Http.Server.RemoteAddr.mk addr)
  | none => Std.Http.Extensions.empty

/-! ## The `Date` header

  The value is an IMF-fixdate (RFC 9110 §5.6.7), `Sun, 06 Nov 1994 08:49:37 GMT`, formatted from
  the instant the route's provider reports. The civil-date conversion is Hinnant's
  `civil_from_days`, so no time zone database is read and the provider is the only clock. -/

/-- A decimal field padded to two digits. -/
private def pad2 (n : Nat) : String := if n < 10 then s!"0{n}" else toString n

/-- Seconds since the Unix epoch as an IMF-fixdate. -/
private def imfFixdate (secs : Int) : String :=
  let days := secs / 86400
  let rem := (secs % 86400).toNat
  let weekday := ((days + 4) % 7).toNat                     -- 1970-01-01 was a Thursday
  let z := days + 719468
  let era := (if z ≥ 0 then z else z - 146096) / 146097
  let doe := (z - era * 146097).toNat
  let yoe := (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365
  let doy := doe - (365 * yoe + yoe / 4 - yoe / 100)
  let mp := (5 * doy + 2) / 153
  let day := doy - (153 * mp + 2) / 5 + 1
  let month := if mp < 10 then mp + 3 else mp - 9
  let year := yoe + era * 400 + (if month ≤ 2 then 1 else 0)
  let wd := #["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"][weekday]!
  let mon := #["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"][month - 1]!
  s!"{wd}, {pad2 day} {mon} {year} {pad2 (rem / 3600)}:{pad2 (rem % 3600 / 60)}:{pad2 (rem % 60)} GMT"

/-- Add a generated `Date` when the route has a clock and the head carries none. -/
private def withDate (date? : Option (IO Int)) (rh : H1.ResponseHead) : VM H1.ResponseHead := do
  match date? with
  | some now =>
      if hasHeader rh "date" then pure rh
      else
        let secs ← (monadLift now : VM Int)
        pure { rh with headers := rh.headers.push ("Date", imfFixdate secs) }
  | none => pure rh

/-! ## The response writer

  This is the route's own writer policy, mirroring the pinned v0.9.2 `StdHandler.writeResponse`: a
  handler's response head is written as given, a known streamed length is declared and enforced,
  and a status that forbids a body suppresses the bytes while the writer still frames the head.
  A 205 is not one of those statuses, so a 205 response streams its body, and a handler's returned
  1xx status is written as its answered head. -/

/-- Write a stock response through the driver's writer, adding a generated `Date` when the route
has a clock and the handler gave none. A supplied `Content-Length` the writer retains is parsed
as one decimal field and validated against the body it would frame: it must equal a `.bytes`
body's size or a `.stream (some n)` declared length, and with a `.stream none` source it is the
only declaration, so the writer counts the pieces against it and requires the total to end
exactly there. A non-decimal or repeated value fails before the head. A `HEAD` response or a
status that forbids a body skips the producer; a known stream length is still declared, and a
forbidden status's supplied length is suppressed unread, as the pinned writer does. -/
private def writeResponse (w : H1.ResponseWriter)
    (response : Std.Http.Response ResponseBody) (date? : Option (IO Int))
    (headOnly : Bool := false) : VM Unit := do
  let rh ← withDate date? (responseHead response.line)
  let forbidden := H1.bodyForbidden response.line.status.toCode.toNat
  -- A forbidden status's supplied length is stripped rather than framing a body, so the pinned
  -- suppression leaves it unread.
  let declared ←
    if forbidden then pure (none : Option Nat)
    else match suppliedContentLength? rh with
      | .error error => throw error
      | .ok declared => pure declared
  let withoutLength (rh : H1.ResponseHead) : H1.ResponseHead :=
    { rh with headers := rh.headers.filter fun (name, _) => name.toLower != "content-length" }
  match response.body with
  | .bytes data =>
      if forbidden then
        w.start (withoutLength rh)
        w.finish
      else do
        match declared with
        | some length =>
            if length != data.size then
              throw (.userError
                s!"Http.StdHandler: the response declares Content-Length {length}, but its body supplies {data.size} bytes")
        | none => pure ()
        H1.respond w rh data
  | .stream length? write =>
      match declared with
      | some supplied =>
          match length? with
          | some n =>
              if supplied != n then
                throw (.userError
                  s!"Http.StdHandler: the response declares Content-Length {supplied}, but its body source supplies {n} bytes")
          | none => pure ()
      | none => pure ()
      let rh := match length? with
        | some n => if hasHeader rh "content-length" then rh
                    else { rh with headers := rh.headers.push ("Content-Length", toString n) }
        | none => rh
      let rh := if forbidden then withoutLength rh else rh
      w.start rh
      if headOnly || forbidden then
        w.finish
      else
        match length? with
        | none =>
            match declared with
            | some supplied =>
                let sent ← (monadLift (IO.mkRef 0) : VM (IO.Ref Nat))
                let checked (bytes : ByteArray) : VM Unit := do
                  let already ← (monadLift (sent.get : IO Nat) : VM Nat)
                  if already + bytes.size > supplied then
                    throw (.userError
                      s!"Http.StdHandler: streamed body exceeds the supplied Content-Length {supplied}")
                  w.write bytes
                  (monadLift (sent.set (already + bytes.size) : IO Unit) : VM Unit)
                write checked
                let total ← (monadLift (sent.get : IO Nat) : VM Nat)
                unless total == supplied do
                  throw (.userError
                    s!"Http.StdHandler: streamed body ended after {total} of the supplied {supplied} bytes")
                w.finish
            | none =>
                write w.write
                w.finish
        | some n =>
            let sent ← (monadLift (IO.mkRef 0) : VM (IO.Ref Nat))
            let checked (bytes : ByteArray) : VM Unit := do
              let already ← (monadLift (sent.get : IO Nat) : VM Nat)
              if already + bytes.size > n then
                throw (.userError s!"Http.StdHandler: streamed body exceeds Content-Length {n}")
              w.write bytes
              (monadLift (sent.set (already + bytes.size) : IO Unit) : VM Unit)
            write checked
            let total ← (monadLift (sent.get : IO Nat) : VM Nat)
            unless total == n do
              throw (.userError s!"Http.StdHandler: streamed body ended after {total} of {n} bytes")
            w.finish

/-- A response the route answers itself, without the handler. The connection is closed
(`Connection: close`, and the unread body keeps the driver from reusing it) unless the body has
already been read in full. The pinned writer appends its own `Connection: close` when the head
already carries one, so refusing an undrained body, as a refused `Expect` does, sends both
directives; that duplication is the pinned writer's output. -/
private def refuse (reader : H1.BodyReader) (w : H1.ResponseWriter)
    (status : Nat) (reason : String) (date? : Option (IO Int)) : VM Unit := do
  let drained ← reader.drained
  let rh : H1.ResponseHead := { status, reason }
  let rh := if drained then rh else { rh with headers := rh.headers.push ("Connection", "close") }
  let rh ← withDate date? rh
  H1.respond w rh .empty

/-- Tell `onFailure` of a failure, discarding any error the hook raises itself. -/
private def notify (handler : Handler) (error : IO.Error) : VM Unit := do
  let _ ← VM.attempt (handler.onFailure error)

/-! ## The streaming conversion -/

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

/-- The streaming handler the driver runs: build the stock request, answer `Expect: 100-continue`
before the body is dispatched, run the handler, and write its response through this route's
writer. `onContinue` decides the interim answer: accepted sends `100 Continue` and runs the
handler; refused, or raising, answers `417 Expectation Failed` without running it. `onFailure` is
told of the failure and the failure then takes its usual course; a transport abort is told once
and kept as the connection's outcome. When `onRequestWithLocal` is supplied, it receives the
per-request local instead of `onRequest`. -/
private def toStreamWithLocal (handler : Handler) (date? : Option (IO Int)) :
    H1.LocalStreamHandler :=
  fun head localCtx reader writer =>
    VM.tryAbort
      (try
        match headToStock head with
        | .error error =>
            notify handler error
            refuse reader writer 400 "Bad Request" date?
        | .ok line =>
            let proceed ←
              if head.version == .v11 && H1.expectsContinue head then do
                match ← VM.attempt (handler.onContinue line) with
                | .ok true => writer.sendContinue; pure true
                | _ => pure false
              else pure true
            if proceed then
              let request : Std.Http.Request H1.BodyReader :=
                { line, body := reader, extensions := extensionsOf reader }
              let response ←
                match handler.onRequestWithLocal with
                | some onRequestWithLocal => onRequestWithLocal localCtx request
                | none => handler.onRequest request
              writeResponse writer response date? (line.method == .head)
            else
              refuse reader writer 417 "Expectation Failed" date?
      catch error => do
        notify handler error
        throw error)
      fun reason => do
        notify handler reason
        VM.abort reason

/-- The streaming handler for the inert route, with the default local value and no telemetry
bookkeeping. -/
private def toStream (handler : Handler) (date? : Option (IO Int)) : H1.StreamHandler :=
  fun head reader writer => toStreamWithLocal handler date? head {} reader writer

/-- The streaming handler for an active telemetry route: wrap the request reader and response
writer for payload-byte and status accounting, then complete the request's lifecycle once with
the response status or the handler/transport failure. -/
private def toStreamTelemetry (handler : Handler) (date? : Option (IO Int))
    (lifecycles : IO.Ref (Option ServerLifecycleState)) : H1.LocalStreamHandler :=
  fun head localCtx reader writer => do
    let state? ← (monadLift (lifecycles.get : IO (Option ServerLifecycleState)) :
      VM (Option ServerLifecycleState))
    (monadLift (lifecycles.set none : IO Unit) : VM Unit)
    let statusRef ← (monadLift (IO.mkRef (none : Option Nat)) : VM (IO.Ref (Option Nat)))
    let reader := match state? with
      | some state => countedReader state reader
      | none => reader
    let writer := match state? with
      | some state => countedWriter state head.method statusRef writer
      | none => writer
    let complete (outcome : Http.Telemetry.Outcome) : VM Unit :=
      match state? with
      | some state => (monadLift (state.complete outcome) : VM Unit)
      | none => pure ()
    VM.tryAbort
      (try
        toStreamWithLocal handler date? head localCtx reader writer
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

/-- Serve a `Std.Http`-shaped streaming handler on the caller-owned loop (`h1` / `single` /
`pinned` / `streaming`).

The caller binds the listener and runs this route with `LeanIn.Runtime.runOn` on the same
`Runtime.withCarrierLoop` loop and executor its `ServerContext` names; the route accepts until the
executor is stopping and drains the connections already in flight. Each connection is handed to
the package-local compatibility driver with the Std conversion above, and the continue decision
is the handler's `onContinue`, so the driver's own automatic answer is off. -/
def serveH1SinglePinnedStreaming {cap : Nat} (context : ServerContext cap)
    (listener : LeanIn.Runtime.Listener)
    (handler : Handler) (config : Config := {}) : LeanIn.Task.EAsync IO.Error Unit := do
  let hooks ← (monadLift (LeanIn.Runtime.Hooks.new : IO LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error LeanIn.Runtime.Hooks)
  let runtime? ← (monadLift (ServerTelemetryRuntime.new config.telemetry?) :
    LeanIn.Task.EAsync IO.Error (Option ServerTelemetryRuntime))
  let driver : H1.Config :=
    { limits := config.limits
      stallTimeout := config.stallTimeout
      continuePolicy := .application
      headRefusal? := match runtime? with
        | none => none
        | some runtime => some (refuseHeadLifecycle runtime) }
  let body : LeanIn.Runtime.Conn → LeanIn.Task.EAsync IO.Error Unit := fun conn =>
    match runtime? with
    | none =>
        H1.serveConn driver (LeanIn.Runtime.Clock.live hooks) conn
          (toStream handler config.date?)
    | some runtime => do
        let lifecycles ← (monadLift
          (IO.mkRef (none : Option ServerLifecycleState)) :
          LeanIn.Task.EAsync IO.Error (IO.Ref (Option ServerLifecycleState)))
        let localFor : H1.RequestHead → IO (Option LeanIn.Task.Local) :=
          fun head => startParsedLifecycle runtime config.limits head lifecycles
        H1.serveConnWithLocal driver (LeanIn.Runtime.Clock.live hooks) conn localFor
          (toStreamTelemetry handler config.date? lifecycles)
  LeanIn.Runtime.serveUntilStopped hooks context.executor listener
    (Std.Time.Millisecond.Offset.ofNat 10) body []

/-- Deprecated alias of `HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming`. -/
@[deprecated "use HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming" (since := "2026-12-20")]
def serve {cap : Nat} (context : ServerContext cap) (listener : LeanIn.Runtime.Listener)
    (handler : Handler) (config : Config := {}) : LeanIn.Task.EAsync IO.Error Unit :=
  serveH1SinglePinnedStreaming context listener handler config

end HttpServerLeanin.StdHandler
