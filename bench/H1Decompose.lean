/-
  HTTP/1.1 serving-cost decomposition instrument.

  Actor: a benchmark driver that starts `bench-serving --mode h1-single-pinned-buffered` with
  piped stdin
  (FIFO-held), reads its `PORT <n>` line, invokes this executable with `--port <n>`, and closes the
  peer's stdin to end the run.

  Boundary: the executable's stdout (keyed `h1-decomp-meta ...`, one `h1-decomp validation ...` line
  per component row, `h1-decomp component ...`, `h1-decomp cycle ...`, and
  `h1-decomp remainder ...` lines), its exit status, and the loopback TCP connections it opens: the
  warm keep-alive client connection to the `h1-single-pinned-buffered` peer and the per-pass
  loopback pair the
  `socket-write` row writes to.

  Measurement construction: four component rows, one op covering one request cycle's work in that
  stage on one thread, over the fixed in-memory workload — four fixed four-header GET request heads
  (the same heads `bench-h1-head-parse` parses) and the fixed 200-byte `bench-serving` response
  (status 200, `Content-Length: 200`, body prefixed
  `sc-http-lean bench-serving fixed 200-byte response body ` padded with `x`). Every component row
  uses the two-pass discipline: a fixed call count (`iterations`) per pass declared in the meta
  output, two separately timed passes, iteration-index rotation where an input varies, every timed
  call sanity-checked and folded into a checksum that must equal the call count, a precondition run
  before each timed pass, and `small-allocs/op` from two `IO.getNumHeartbeats` reads taken around the
  timed pass (outside the nanosecond interval) divided by the iteration count. The four rows:

  * `parse-head` — `Http.H1.parseRequestHead` with default `Http.Wire.Limits` over the four fixed
    GET request heads (Host, User-Agent, Accept, Connection), rotated by iteration index.
  * `handler` — a trivial fixed-response handler shaped like the shared route's handler: it ignores
    the context and request and returns the prebuilt fixed 200 response.
  * `response-encode` — bench-side mirror of the private
    `HttpServerLeanin.Server.writeResponseBuffered` validation, filtering, body drain, and head
    encode path over public `Http.Server.Response`, `Http.Header`, `Http.BodyReader`/`Http.BodySource`,
    and `Http.H1.encodeResponseHead`, isolated from the socket. It mirrors the informational-status
    refusal, the `Transfer-Encoding` refusal, the 204 and 205 branches, unique decimal
    `Content-Length` validation, body drain, Connection filtering and close framing, and the missing
    `Content-Length` addition for the fixed persist=true bodyless GET workload. It excludes
    `Conn.send` and the route's `reusableConnection` decision.
  * `socket-write` — a real one-way loopback write: open a draining loopback peer once per pass
    through a LeanIn listener and outbound connect, write the prepared fixed response bytes (head
    plus body) once per iteration, shut down the write side, and validate that total drained octets
    equal `iterations × responseBytes.size`. It contains real socket/loopback cost and is reported
    alongside, never subtracted from the cycle.

  Warm full-cycle: the `cycle` rows use the public persistent HTTP/1.1 carrier,
  `TransportLeanin.connect` → `Connection.start` (keep-alive) → `Stream.read?` until `none` →
  `Connection.reusable?` between requests → `Connection.close` at pass end, all issued through
  `Runtime.runOn` on a fresh carrier loop and executor per pass. One connection is opened per pass
  before warmup; 10 discard warmup requests are excluded from timing and sample collection; then
  1000 timed sequential requests run strictly one at a time on the same warm connection. Per-request
  latency runs from just before `Connection.start` until response body completion; connect/accept
  and close are excluded. `ns/op` is the mean per-request duration; p50 and p99 are nearest-rank.
  `small-allocs/op` is the sum of per-request heartbeat deltas over the request count; the two
  heartbeat reads are outside the timed interval. Each pass is bounded by a 30-second timeout, and a
  connect refusal, typed exchange or connection failure, wrong status or body size, false
  `reusable?`, timeout, or nonzero close failure is a named failure and a nonzero exit.

  Remainder: per pass, `h1-decomp remainder <pass> ns=<n>` is that pass's cycle `ns/op` minus the sum
  of the `parse-head`, `handler`, and `response-encode` `ns/op` values from the same pass. It is
  printed keyed and never asserted; `socket-write` is reported alongside and never subtracted. Its
  measurement content is the client request encode/write and response read/decode, the server route's
  read/framing/body/reuse dispatch and `ServerContext`/blocking-pool crossings, the kernel loopback
  round trips, executor scheduling and event/channel crossings, GC and allocator work, and
  everything else the in-memory mirror does not model.

  Allocations: `small-allocs/op` reports the `IO.getNumHeartbeats` per-thread small-object allocation
  event count (Lean's heartbeat counter). It excludes `lean_alloc_object` allocations (arrays,
  strings, byte arrays, closures), exposes no allocation bytes, and claims no complete allocation
  count or proxy.

  Metadata: `timestamp`, `lean_version`, and `git_head` are each a separate `h1-decomp-meta` line
  following the other bench executables' metadata-command convention; the caveat records that these
  are workstation development-loop baselines and canonical figures come from the leased reference
  gcloud instance. The executable has no stdin monitor.
-/
import Http.H1
import Http.Server
import HttpServerLeanin
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import TransportLeanin

open Http

namespace H1Decompose

/-! ## Fixed workload -/

/-- The parsed command-line options: the required peer port. -/
structure Options where
  port : Nat

/-- The exact byte count of the fixed response body: 200 bytes. -/
def fixedBodySize : Nat := 200

/-- The fixed 200-byte body `bench-serving` serves, constructed from a prefix padded to the exact
length. -/
def fixedBody : ByteArray :=
  let baseText := "sc-http-lean bench-serving fixed 200-byte response body "
  (baseText ++ String.ofList (List.replicate (fixedBodySize - baseText.length) 'x')).toUTF8

/-- The fixed response status: 200. -/
def fixedStatus : Http.Status := { code := 200 }

/-- The fixed response headers: one exact `Content-Length: 200` field. -/
def fixedResponseHeaders : Array Http.Header :=
  #[Http.Header.ofValid "Content-Length" "200" (by decide)]

/-- Calls per timed component-row pass. -/
def componentIterations : Nat := 10000

/-- Timed passes per component row and per cycle section. -/
def passes : Nat := 2

/-- Discard warmup requests run on the opened cycle connection before timing. -/
def cycleWarmup : Nat := 10

/-- Timed sequential requests per cycle pass. -/
def cycleRequests : Nat := 1000

/-- Bounded wait for one cycle pass and for closing the pass's connection. -/
def passTimeoutMs : Nat := 30000

/-- The peer's fixed response status and body size. -/
def expectedStatus : Nat := 200

def expectedBodySize : Nat := 200

/-- One fixed four-header GET request head, matching the `bench-h1-head-parse` workload. -/
private def microRequestHead (tag : String) : ByteArray :=
  String.toUTF8 <| "GET /bench/head/" ++ tag ++ " HTTP/1.1\r\n" ++
    "Host: bench.example\r\n" ++
    "User-Agent: sc-http-bench/0.1\r\n" ++
    "Accept: text/plain\r\n" ++
    "Connection: keep-alive\r\n" ++
    "\r\n"

/-- The four rotated fixed request heads. -/
private def requestHeads : Array ByteArray :=
  #["0", "1", "2", "3"].map microRequestHead

/-- The default wire limits `bench-h1-head-parse` parses with. -/
private def defaultLimits : Http.Wire.Limits := ({} : Http.Wire.Limits)

/-- The fixed response body source: one piece then end, fresh cursor per open. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

/-- Build the fixed response every row models: status 200, `Content-Length: 200`, the fixed body. -/
def makeFixedResponse : IO Http.Server.Response := do
  if fixedBody.size != fixedBodySize then
    throw (IO.userError
      s!"the fixed body is {fixedBody.size} bytes, expected {fixedBodySize}")
  pure
    { status := fixedStatus
      headers := fixedResponseHeaders
      body := some
        { length := some fixedBodySize
          openReader := onePieceReader fixedBody } }

/-- The trivial shared-route-shaped handler: it ignores the context and request and returns the
prebuilt fixed response. -/
def sharedShapeHandler (response : Http.Server.Response) :
    HttpServerLeanin.SharedHandler Unit :=
  fun _context _request => pure response

/-! ## Response-preparation mirror -/

/-- The bytes produced by the bench-side response-preparation mirror. -/
structure EncodedResponse where
  head : ByteArray
  body : ByteArray

/-- Whether a header with this name is already present, matched case-insensitively. Mirrors the
private `HttpServerLeanin.Server.hasHeader`. -/
private def hasHeader (headers : Array Http.Header) (name : String) : Bool :=
  headers.any fun header => header.nameEq name

/-- The handler's declared `Content-Length`, or a refusal for more than one field or a value that is
not a decimal count. Mirrors the private `HttpServerLeanin.Server.declaredContentLengthValue`. -/
private def declaredContentLengthValue (headers : Array Http.Header) :
    Except String (Option Nat) :=
  let values := headers.filterMap fun header =>
    if header.nameEq "content-length" then some header.value else none
  if values.size > 1 then
    .error s!"the response carries {values.size} Content-Length fields; a response must carry at most one"
  else
    match values[0]? with
    | none => .ok none
    | some text =>
        match text.trimAscii.toString.toNat? with
        | some length => .ok (some length)
        | none =>
            .error s!"the response declares an invalid Content-Length: {reprStr text}"

/-- Build one response header, or report loudly on a name or value this wire cannot carry. Mirrors
the private `HttpServerLeanin.Server.makeHeaderValue`. -/
private def makeHeaderMirror (name value : String) : Except String Http.Header :=
  match Http.Header.of? name value with
  | .ok header => .ok header
  | .error error => .error s!"invalid response header {name}: {reprStr error}"

/-- Whether the status carries no content whatever the handler's body source holds (205). Mirrors
the private `HttpServerLeanin.Server.statusForbidsContent`. -/
private def statusForbidsContent (status : Http.Status) : Bool :=
  status.code == 205

/-- A 205 response may declare no length or exactly zero; any other declared length is refused
before the head because a 205 never carries content. Mirrors the private
`HttpServerLeanin.Server.checkNoContentLength?`. -/
private def checkNoContentLength? (declared : Option Nat) : Except String Unit :=
  match declared with
  | some length =>
      if length == 0 then .ok ()
      else .error s!"a 205 response must not declare Content-Length {length}; it carries no content"
  | none => .ok ()

/-- The zero-length framing header a 205 response needs when the handler declared no length. Mirrors
the private `HttpServerLeanin.Server.noContentFramingHeader`. -/
private def noContentFramingHeader (declared : Option Nat) : Option (String × String) :=
  match declared with
  | some _ => none
  | none => some ("Content-Length", "0")

/-- Remove handler `Connection` fields and add `Connection: close` only when the connection must not
persist. Mirrors the private route's response-head filtering rule. -/
private def finishConnectionHeaders (persist : Bool) (headers : Array Http.Header) :
    Except String (Array Http.Header) := do
  let mut filtered := headers.filter fun header => !header.nameEq "connection"
  if !persist then
    let close ← makeHeaderMirror "Connection" "close"
    filtered := filtered.push close
  pure filtered

/-- Encode the response head with the shared H1 encoder. Mirrors the private route's encode call. -/
private def encodeHeadMirror (response : Http.Server.Response)
    (headers : Array Http.Header) : Except String ByteArray :=
  match Http.H1.encodeResponseHead response.status headers response.version "" with
  | .error error => .error s!"cannot encode the response head: {reprStr error}"
  | .ok head => .ok head

/-- Pull a response body reader to its end, concatenating pieces in delivery order. Mirrors the
private `HttpServerLeanin.Server.drainReader` over the public `Http.BodyReader`. -/
private partial def drainReaderMirror (reader : Http.BodyReader) (acc : ByteArray) :
    IO (Except String ByteArray) := do
  let outcome : Except String Http.BodyRead ←
    try
      pure (.ok (← reader.next))
    catch error =>
      pure (.error s!"the response body source failed: {error}")
  match outcome with
  | .error message => pure (.error message)
  | .ok (.piece piece) => drainReaderMirror reader (acc ++ piece)
  | .ok .end => pure (.ok acc)
  | .ok (.error detail) =>
      pure (.error s!"the response body source failed: {detail}")

/-- Drain a response body source into one body array. Mirrors the private
`HttpServerLeanin.Server.drainBodySource`. -/
private def drainBodySourceMirror (source : Http.BodySource) :
    IO (Except String ByteArray) := do
  let outcome : Except String Http.BodyReader ←
    try
      pure (.ok (← source.openReader))
    catch error =>
      pure (.error s!"the response body source failed to open: {error}")
  match outcome with
  | .error message => pure (.error message)
  | .ok reader => drainReaderMirror reader ByteArray.empty

/-- Add the missing `Content-Length` framing when the handler declared none, then apply the
connection-field filtering. -/
private def finishOrdinaryHeaders (persist : Bool) (declared : Option Nat)
    (headers : Array Http.Header) (bodySize : Nat) : Except String (Array Http.Header) := do
  if declared.isNone then
    let header ← makeHeaderMirror "Content-Length" (toString bodySize)
    finishConnectionHeaders persist (headers.push header)
  else
    finishConnectionHeaders persist headers

/-- Mirror the response-preparation path of the private
`HttpServerLeanin.Server.writeResponseBuffered`, isolated from the socket. It refuses an
informational status and a `Transfer-Encoding` response field; handles the 204 and 205 branches;
for every other status it parses the unique decimal `Content-Length`, drains the body source,
checks the declared length against the drained body, adds `Content-Length` when absent, filters
handler `Connection` fields, adds `Connection: close` when `!persist`, and encodes the head with
`Http.H1.encodeResponseHead`. It returns the head and body bytes; the route's socket send and
`reusableConnection` decision are excluded. -/
def encodeResponseMirror (persist : Bool) (response : Http.Server.Response) :
    IO (Except String EncodedResponse) := do
  if Http.Status.isInformational response.status then
    return .error s!"the response status {response.status.code} is informational; this route writes one final response"
  if hasHeader response.headers "transfer-encoding" then
    return .error "the response carries Transfer-Encoding, which this route does not write"
  if response.status.code == 204 then
    match declaredContentLengthValue response.headers with
    | .error message => pure (.error message)
    | .ok (some length) =>
        pure (.error s!"a 204 response must not declare Content-Length {length}; it carries no content")
    | .ok none =>
        match finishConnectionHeaders persist response.headers with
        | .error message => pure (.error message)
        | .ok headers =>
            match encodeHeadMirror response headers with
            | .error message => pure (.error message)
            | .ok head => pure (.ok { head := head, body := ByteArray.empty })
  else if statusForbidsContent response.status then
    match declaredContentLengthValue response.headers with
    | .error message => pure (.error message)
    | .ok declared =>
        match checkNoContentLength? declared with
        | .error message => pure (.error message)
        | .ok () =>
            let framing : Except String (Option Http.Header) :=
              match noContentFramingHeader declared with
              | some (name, value) =>
                  match makeHeaderMirror name value with
                  | .ok header => .ok (some header)
                  | .error message => .error message
              | none => .ok none
            match framing with
            | .error message => pure (.error message)
            | .ok extra? =>
                let withFraming :=
                  match extra? with
                  | some header => response.headers.push header
                  | none => response.headers
                match finishConnectionHeaders persist withFraming with
                | .error message => pure (.error message)
                | .ok headers =>
                    match encodeHeadMirror response headers with
                    | .error message => pure (.error message)
                    | .ok head => pure (.ok { head := head, body := ByteArray.empty })
  else
    match declaredContentLengthValue response.headers with
    | .error message => pure (.error message)
    | .ok declared =>
        let bodyResult ←
          match response.body with
          | none => pure (.ok (ByteArray.empty : ByteArray))
          | some source => drainBodySourceMirror source
        match bodyResult with
        | .error message => pure (.error message)
        | .ok body =>
            match declared with
            | some length =>
                if length != body.size then
                  pure (.error s!"the response declares Content-Length {length}, but its body supplies {body.size} bytes")
                else
                  match finishOrdinaryHeaders persist declared response.headers body.size with
                  | .error message => pure (.error message)
                  | .ok headers =>
                      match encodeHeadMirror response headers with
                      | .error message => pure (.error message)
                      | .ok head => pure (.ok { head := head, body := body })
            | none =>
                match finishOrdinaryHeaders persist declared response.headers body.size with
                | .error message => pure (.error message)
                | .ok headers =>
                    match encodeHeadMirror response headers with
                    | .error message => pure (.error message)
                    | .ok head => pure (.ok { head := head, body := body })

/-! ## Component rows -/

/-- The four component rows in pipeline order. -/
inductive Row where
  | parseHead
  | handler
  | responseEncode
  | socketWrite

def Row.name : Row → String
  | .parseHead => "parse-head"
  | .handler => "handler"
  | .responseEncode => "response-encode"
  | .socketWrite => "socket-write"

def rows : Array Row :=
  #[.parseHead, .handler, .responseEncode, .socketWrite]

/-- One request cycle's fixed workloads, built once at startup from the peer port. -/
structure Workload where
  port : Nat
  requestHeads : Array ByteArray
  fixedRequestHead : Http.H1.RequestHead
  serverRequest : Http.Server.Request
  response : Http.Server.Response
  encoded : EncodedResponse
  responseBytes : ByteArray

/-- Build all fixed workloads and validate the fixed response encoding once. -/
def makeWorkload (port : Nat) : IO Workload := do
  let response ← makeFixedResponse
  let fixedInput ←
    match requestHeads[0]? with
    | some input => pure input
    | none => throw (IO.userError "the fixed request-head workload is empty")
  let fixedRequestHead : Http.H1.RequestHead ←
    match Http.H1.parseRequestHead defaultLimits fixedInput with
    | .ok (head, rest) =>
        if rest.size != 0 then
          throw (IO.userError
            s!"the fixed request head left {rest.size} remainder octets")
        pure head
    | .error error =>
        throw (IO.userError s!"the fixed request head was refused: {reprStr error}")
  let serverRequest : Http.Server.Request :=
    { head := fixedRequestHead
      body := { next := pure Http.BodyRead.end } }
  let encoded ←
    match ← encodeResponseMirror true response with
    | .ok encoded => pure encoded
    | .error message =>
        throw (IO.userError
          s!"the fixed response was refused by the response-encode mirror: {message}")
  if encoded.body.size != fixedBodySize then
    throw (IO.userError
      s!"the fixed response body is {encoded.body.size} bytes, expected {fixedBodySize}")
  if encoded.body != fixedBody then
    throw (IO.userError "the fixed response body differs from the fixed workload bytes")
  let responseBytes := encoded.head ++ encoded.body
  if responseBytes.isEmpty then
    throw (IO.userError "the fixed response encoded to zero octets")
  pure
    { port := port
      requestHeads := requestHeads
      fixedRequestHead := fixedRequestHead
      serverRequest := serverRequest
      response := response
      encoded := encoded
      responseBytes := responseBytes }

/-- Parse-head op over one rotated fixed request head. -/
def parseHeadOp (work : Workload) (i : Nat) : Nat :=
  let input := work.requestHeads[i % work.requestHeads.size]!
  match Http.H1.parseRequestHead defaultLimits input with
  | .ok (head, rest) => if head.headers.size == 4 && rest.size == 0 then 1 else 0
  | .error _ => 0

/-- Run one immediate asynchronous computation under a context whose steps must not park; a parking
step is a named failure because the fixed handler workload always returns immediately. -/
def runAsyncNow {α : Type} (ctx : LeanIn.Task.Ctx) (a : LeanIn.Task.Async α) : IO α := do
  let cell ← IO.mkRef (none : Option α)
  a.step (fun value _ => cell.set (some value)) ctx
  match ← cell.get with
  | some value => pure value
  | none =>
      throw (IO.userError
        "an immediate asynchronous step parked; the fixed workload expects a ready result")

/-- Handler op: call the trivial fixed-response handler and check its returned response. -/
def handlerOp (work : Workload) (ctx : LeanIn.Task.Ctx)
    (handler : HttpServerLeanin.SharedHandler Unit) (_i : Nat) : IO Nat := do
  match ← runAsyncNow ctx (handler () work.serverRequest) with
  | .error _ => pure 0
  | .ok response =>
      if response.status == fixedStatus && response.headers == fixedResponseHeaders
          && response.body.isSome then
        pure 1
      else pure 0

/-- Response-encode op: run the in-memory response-preparation mirror over the fixed persist=true
fixed 200 response and check its produced head and body sizes. -/
def responseEncodeOp (work : Workload) (_i : Nat) : IO Nat := do
  match ← encodeResponseMirror true work.response with
  | .error _ => pure 0
  | .ok encoded =>
      if !encoded.head.isEmpty && encoded.body.size == fixedBodySize then pure 1 else pure 0

/-! ## Socket-write row -/

/-- Lift one IO action into the failing async computation. -/
private def eio {α : Type} (act : IO α) : LeanIn.Task.EAsync IO.Error α := monadLift act

/-- Drain the accepted loopback peer into a byte-count sink until end of stream. -/
partial def drainPeer (peer : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (sink : IO.Ref Nat) : LeanIn.Task.EAsync IO.Error Unit := do
  match ← LeanIn.Runtime.Conn.recv peer hooks 65536 with
  | none => pure ()
  | some bytes => do
      sink.modify fun total => total + bytes.size
      drainPeer peer hooks sink

/-- The result of one timed component row pass: elapsed nanoseconds, accumulated heartbeats, and
the sanity checksum. -/
structure PassMeasurement where
  elapsed : Nat
  heartbeats : Nat
  checksum : Nat

/-- One timed socket-write pass: open the loopback pair once, write the prepared fixed response
bytes once per iteration to the draining peer, shut the write side down, and validate that total
drained octets equal `iterations × responseBytes.size`. -/
def socketProgram (pass iterations : Nat) (work : Workload)
    (listener : LeanIn.Runtime.Listener) (port : UInt16) :
    LeanIn.Task.EAsync IO.Error PassMeasurement := do
  let hooks ← eio LeanIn.Runtime.Hooks.new
  let client ← LeanIn.Runtime.Io.connect (LeanIn.Runtime.loopback port) 10000
  let peer ← LeanIn.Runtime.Listener.accept listener hooks
  let sink ← eio (IO.mkRef (0 : Nat))
  let drainer ← LeanIn.Task.MonadAsync.spawn (drainPeer peer hooks sink)
  let hbBefore ← eio IO.getNumHeartbeats
  let start ← eio IO.monoNanosNow
  let mut checksum := 0
  for _ in [0:iterations] do
    LeanIn.Runtime.Conn.send client hooks work.responseBytes
    if !work.responseBytes.isEmpty then
      checksum := checksum + 1
  let stop ← eio IO.monoNanosNow
  let hbAfter ← eio IO.getNumHeartbeats
  LeanIn.Runtime.Conn.shutdown client hooks
  let _ ← LeanIn.Task.MonadAwait.await drainer
  let received ← eio sink.get
  let expected := iterations * work.responseBytes.size
  if received != expected then
    throw (IO.userError
      s!"h1-decomp socket-write pass {pass}: the draining peer received {received} octets, expected {expected}")
  eio (LeanIn.Runtime.Io.close client)
  eio (LeanIn.Runtime.Io.close peer)
  eio (LeanIn.Runtime.Listener.close listener)
  pure { elapsed := stop - start, heartbeats := hbAfter - hbBefore, checksum := checksum }

/-- Run one socket-write pass on a fresh carrier loop, executor, listener, and connection pair. -/
def runSocketPass (pass iterations : Nat) (work : Workload) : IO PassMeasurement := do
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
    let address ← LeanIn.Runtime.Listener.sockName listener
    let port : UInt16 :=
      match address with
      | .v4 bound => bound.port
      | .v6 bound => bound.port
    let outcome : Except IO.Error PassMeasurement ←
      try
        LeanIn.Runtime.runOn lp executor (socketProgram pass iterations work listener port)
      catch error => pure (.error error)
    executor.stop
    match outcome with
    | .ok result => pure result
    | .error error =>
        try LeanIn.Runtime.Listener.close listener catch _ => pure ()
        throw (IO.userError s!"socket-write pass {pass}: {error}")

/-! ## Preconditions and component passes -/

/-- Check one precondition failure loudly. -/
def require (label : String) (ok : Bool) : IO Unit := do
  unless ok do
    throw (IO.userError s!"validation failed: {label}")

/-- Whether `needle` occurs inside `haystack` as a substring. -/
private def containsText (haystack needle : String) : Bool :=
  (haystack.splitOn needle).length > 1

/-- Whether `text` begins with `pre`. -/
private def startsWithText (text pre : String) : Bool :=
  match text.splitOn pre with
  | head :: _ => head.isEmpty
  | [] => false

/-- Precondition for the parse-head row: all four fixed heads parse with four fields and zero
remainder, and every rotated op accepts its head. -/
def validateParseHead (work : Workload) : IO Unit := do
  for input in work.requestHeads do
    match Http.H1.parseRequestHead defaultLimits input with
    | .ok (head, rest) =>
        if head.headers.size != 4 || rest.size != 0 then
          throw (IO.userError
            s!"request head parsed with {head.headers.size} fields and {rest.size} remainder octets")
    | .error error =>
        throw (IO.userError s!"request head refused: {reprStr error}")
  for i in [0:work.requestHeads.size] do
    require s!"parse-head op rotation {i}" (parseHeadOp work i == 1)

/-- Precondition for the handler row: the trivial handler returns the fixed status 200, the exact
fixed headers, and a body source. -/
def validateHandler (work : Workload) : IO Unit := do
  let cancel ← LeanIn.Task.Cancel.new
  let ctx := LeanIn.Task.Ctx.unbound cancel (fun _ => pure ())
  let handler := sharedShapeHandler work.response
  let checksum ← handlerOp work ctx handler 0
  require "handler fixed response" (checksum == 1)

/-- Precondition for the response-encode row: the fixed response encodes to the expected status
line, `Content-Length: 200`, and 200-byte body; the mirror handles the 204/205 branches and
Connection filtering; and negative controls confirm it refuses an informational status, a
`Transfer-Encoding` field, a 204 with `Content-Length`, and a mismatched declared length. -/
def validateResponseEncode (work : Workload) : IO Unit := do
  match ← encodeResponseMirror true work.response with
  | .error message =>
      throw (IO.userError
        s!"the fixed response was refused by the response-encode mirror: {message}")
  | .ok encoded =>
      match String.fromUTF8? encoded.head with
      | none =>
          throw (IO.userError "the encoded response head is not valid UTF-8")
      | some headText =>
          require "response head status line" (startsWithText headText "HTTP/1.1 200 ")
          require "response head Content-Length"
            (containsText headText "\r\nContent-Length: 200\r\n")
          require "response head terminator" (containsText headText "\r\n\r\n")
      require "response body size" (encoded.body.size == fixedBodySize)
      require "response body bytes" (encoded.body == fixedBody)
  -- Positive controls for the remaining response-preparation branches.
  let bodyless204 : Http.Server.Response :=
    { version := Version.http11, status := { code := 204 }, headers := #[], body := none }
  match ← encodeResponseMirror true bodyless204 with
  | .error message =>
      throw (IO.userError s!"the 204 branch was refused: {message}")
  | .ok encoded =>
      require "204 body empty" encoded.body.isEmpty
      match String.fromUTF8? encoded.head with
      | none => throw (IO.userError "the 204 response head is not valid UTF-8")
      | some text => require "204 status line" (startsWithText text "HTTP/1.1 204 ")
  let response205 : Http.Server.Response :=
    { version := Version.http11, status := { code := 205 }, headers := #[], body := none }
  match ← encodeResponseMirror true response205 with
  | .error message =>
      throw (IO.userError s!"the 205 branch was refused: {message}")
  | .ok encoded =>
      require "205 body empty" encoded.body.isEmpty
      match String.fromUTF8? encoded.head with
      | none => throw (IO.userError "the 205 response head is not valid UTF-8")
      | some text =>
          require "205 Content-Length 0" (containsText text "\r\nContent-Length: 0\r\n")
  let connectionHeader := Http.Header.ofValid "Connection" "keep-alive" (by decide)
  let withConnection : Http.Server.Response :=
    { work.response with headers := work.response.headers.push connectionHeader }
  match ← encodeResponseMirror false withConnection with
  | .error message =>
      throw (IO.userError s!"the Connection filtering branch was refused: {message}")
  | .ok encoded =>
      match String.fromUTF8? encoded.head with
      | none => throw (IO.userError "the Connection response head is not valid UTF-8")
      | some text =>
          require "handler Connection field filtered"
            (!containsText text "keep-alive")
          require "close framing added" (containsText text "\r\nConnection: close\r\n")
  -- Negative controls: each malformed response must be refused.
  let informational : Http.Server.Response :=
    { work.response with status := { code := 102 } }
  match ← encodeResponseMirror true informational with
  | .error _ => pure ()
  | .ok _ =>
      throw (IO.userError
        "validation failed: the response-encode mirror accepted an informational status")
  let transferEncoding :=
    Http.Header.ofValid "Transfer-Encoding" "chunked" (by decide)
  let withTransferEncoding : Http.Server.Response :=
    { work.response with headers := work.response.headers.push transferEncoding }
  match ← encodeResponseMirror true withTransferEncoding with
  | .error _ => pure ()
  | .ok _ =>
      throw (IO.userError
        "validation failed: the response-encode mirror accepted a Transfer-Encoding field")
  let noContentWithLength : Http.Server.Response :=
    { work.response with status := { code := 204 } }
  match ← encodeResponseMirror true noContentWithLength with
  | .error _ => pure ()
  | .ok _ =>
      throw (IO.userError
        "validation failed: the response-encode mirror accepted a 204 with Content-Length")
  let mismatchedLength := Http.Header.ofValid "Content-Length" "100" (by decide)
  let mismatched : Http.Server.Response :=
    { work.response with headers := #[mismatchedLength] }
  match ← encodeResponseMirror true mismatched with
  | .error _ => pure ()
  | .ok _ =>
      throw (IO.userError
        "validation failed: the response-encode mirror accepted a mismatched declared length")
  require "response encode op rotation" ((← responseEncodeOp work 0) == 1)

/-- Precondition for the socket-write row: one loopback round trip drains exactly the prepared
fixed response octets. -/
def validateSocketWrite (work : Workload) : IO Unit := do
  require "response bytes non-empty" (!work.responseBytes.isEmpty)
  let result ← runSocketPass 0 1 work
  require "socket-write round trip" (result.checksum == 1)

/-- Run one component row's precondition. -/
def validateRow (row : Row) (work : Workload) : IO Unit := do
  match row with
  | .parseHead => validateParseHead work
  | .handler => validateHandler work
  | .responseEncode => validateResponseEncode work
  | .socketWrite => validateSocketWrite work

/-- Time `iterations` IO ops, passing each call its iteration index and folding the 0/1 sanity
results into the checksum; the two heartbeat reads sit outside the nanosecond interval. -/
def timePassIO (iterations : Nat) (op : Nat → IO Nat) : IO PassMeasurement := do
  let hbBefore ← IO.getNumHeartbeats
  let start ← IO.monoNanosNow
  let mut sink := 0
  for i in [0:iterations] do
    sink := sink + (← op i)
  let stop ← IO.monoNanosNow
  let hbAfter ← IO.getNumHeartbeats
  pure { elapsed := stop - start, heartbeats := hbAfter - hbBefore, checksum := sink }

/-- Run one component row's timed pass. -/
def runComponentPass (row : Row) (pass : Nat) (work : Workload) : IO PassMeasurement := do
  match row with
  | .parseHead =>
      timePassIO componentIterations fun i => pure (parseHeadOp work i)
  | .handler => do
      let cancel ← LeanIn.Task.Cancel.new
      let ctx := LeanIn.Task.Ctx.unbound cancel (fun _ => pure ())
      let handler := sharedShapeHandler work.response
      timePassIO componentIterations fun i => handlerOp work ctx handler i
  | .responseEncode =>
      timePassIO componentIterations fun i => responseEncodeOp work i
  | .socketWrite =>
      runSocketPass pass componentIterations work

/-- Require the checksum to equal the iteration count and return integer ns/op and the pass
heartbeat count. -/
def finishComponentPass (row : Row) (pass : Nat) (m : PassMeasurement) :
    IO (Nat × Nat) := do
  if m.checksum != componentIterations then
    throw (IO.userError
      s!"h1-decomp component {row.name} pass {pass}: {componentIterations - m.checksum} of {componentIterations} calls failed")
  pure (m.elapsed / componentIterations, m.heartbeats)

/-! ## Warm full-cycle section -/

/-- One measured cycle pass's summary. -/
structure CycleResult where
  requests : Nat
  meanNanos : Nat
  p50Nanos : Nat
  p99Nanos : Nat
  heartbeats : Nat

/-- The fixed bodyless `GET /` request the cycle sends to `127.0.0.1:<port>`. -/
def cycleRequest (port : Nat) : Http.Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/" } }

/-- Lift one `TransportLeanin.Error` carrier computation into the instrument's `IO.Error`
channel, handing back its typed refusal as a value. -/
private def liftCarrier {α : Type} (action : LeanIn.Task.EAsync TransportLeanin.Error α) :
    LeanIn.Task.EAsync IO.Error (Except TransportLeanin.Error α) :=
  LeanIn.Task.EAsync.ofAsync action

/-- Start one keep-alive exchange over the warm connection, reporting typed failures loudly. -/
def startExchangeEA (connection : TransportLeanin.Connection) (request : Http.Request)
    (controls : TransportLeanin.Controls) (label : String) :
    LeanIn.Task.EAsync IO.Error TransportLeanin.Stream := do
  match ← liftCarrier (TransportLeanin.Connection.start connection request controls) with
  | .error error =>
      throw (IO.userError
        s!"{label}: Connection.start failed: {TransportLeanin.Error.toString error}")
  | .ok (.error refusal) =>
      throw (IO.userError
        s!"{label}: Connection.start refused: {TransportLeanin.ConnectionError.toString refusal}")
  | .ok (.ok stream) => pure stream

/-- Verify the response head carries status 200. -/
def checkResponseStatus (stream : TransportLeanin.Stream) (label : String) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let response := TransportLeanin.Stream.response stream
  if response.status.code != expectedStatus then
    throw (IO.userError
      s!"{label}: response status {response.status.code}, expected {expectedStatus}")

/-- Pull the exchange stream's body pieces until completion, returning the accumulated body size. -/
partial def drainExchangeEA (stream : TransportLeanin.Stream) (label : String)
    (bodySize : Nat := 0) : LeanIn.Task.EAsync IO.Error Nat := do
  match ← liftCarrier (TransportLeanin.Stream.read? stream) with
  | .error error =>
      throw (IO.userError
        s!"{label}: Stream.read? failed: {TransportLeanin.Error.toString error}")
  | .ok none => pure bodySize
  | .ok (some (.data bytes)) => drainExchangeEA stream label (bodySize + bytes.size)
  | .ok (some (.trailers _)) => drainExchangeEA stream label bodySize

/-- Confirm the connection remains reusable between exchanges. -/
def confirmReusableEA (connection : TransportLeanin.Connection) (label : String) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← liftCarrier (TransportLeanin.Connection.reusable? connection) with
  | .error error =>
      throw (IO.userError
        s!"{label}: Connection.reusable? failed: {TransportLeanin.Error.toString error}")
  | .ok true => pure ()
  | .ok false =>
      throw (IO.userError s!"{label}: Connection.reusable? returned false")

/-- One discard warmup request on the opened connection. -/
def warmupRequestEA (connection : TransportLeanin.Connection) (request : Http.Request)
    (controls : TransportLeanin.Controls) (label : String) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let stream ← startExchangeEA connection request controls label
  checkResponseStatus stream label
  let bodySize ← drainExchangeEA stream label
  if bodySize != expectedBodySize then
    throw (IO.userError
      s!"{label}: response body {bodySize} octets, expected {expectedBodySize}")
  confirmReusableEA connection label

/-- One timed keep-alive request: heartbeat reads sit outside the nanosecond interval; the timer
runs from before `Connection.start` until the response body completes. -/
def timedRequestEA (connection : TransportLeanin.Connection) (request : Http.Request)
    (controls : TransportLeanin.Controls) (label : String) :
    LeanIn.Task.EAsync IO.Error (Nat × Nat) := do
  let hbBefore ← eio IO.getNumHeartbeats
  let start ← eio IO.monoNanosNow
  let stream ← startExchangeEA connection request controls label
  checkResponseStatus stream label
  let bodySize ← drainExchangeEA stream label
  let stop ← eio IO.monoNanosNow
  let hbAfter ← eio IO.getNumHeartbeats
  if bodySize != expectedBodySize then
    throw (IO.userError
      s!"{label}: response body {bodySize} octets, expected {expectedBodySize}")
  confirmReusableEA connection label
  pure (stop - start, hbAfter - hbBefore)

/-- Nearest-rank percentile over an ascending-sorted array of nanosecond samples. -/
def percentile (sorted : Array Nat) (percent : Nat) : Nat :=
  if sorted.isEmpty then
    0
  else
    let n := sorted.size
    let rank := (percent * n + 99) / 100
    let index := if rank == 0 then 0 else rank - 1
    sorted[index.min (n - 1)]!

/-- Open the persistent connection, run the discard warmup and the timed sequential requests, and
return the still-open connection with the pass summary. Each exchange runs on the carrier owner
lane of the enclosing `Runtime.runOn`, so every pinned carrier operation stays owner-affine. -/
def cycleProgram (label : String) (options : Options) :
    LeanIn.Task.EAsync IO.Error (TransportLeanin.Connection × CycleResult) := do
  let hooks ← eio LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let controls ← eio (TransportLeanin.Controls.withoutStop hooks clock)
  let config : TransportLeanin.Config := { clientKind := .pinned }
  let request := cycleRequest options.port
  let connection ←
    match ← liftCarrier (TransportLeanin.connect config request controls) with
    | .error error =>
        throw (IO.userError
          s!"{label}: connect to 127.0.0.1:{options.port} failed: {TransportLeanin.Error.toString error}")
    | .ok connection => pure connection
  for k in [0:cycleWarmup] do
    warmupRequestEA connection request controls s!"{label} warmup request {k + 1}"
  let mut durations : Array Nat := #[]
  let mut heartbeats := 0
  for k in [0:cycleRequests] do
    let (duration, hbDelta) ←
      timedRequestEA connection request controls s!"{label} request {k + 1}"
    durations := durations.push duration
    heartbeats := heartbeats + hbDelta
  if durations.size != cycleRequests then
    throw (IO.userError
      s!"{label}: collected {durations.size} samples, expected {cycleRequests}")
  let total := durations.foldl (fun acc duration => acc + duration) 0
  let sorted := durations.qsort (fun a b => a < b)
  pure (connection,
    { requests := cycleRequests
      meanNanos := total / cycleRequests
      p50Nanos := percentile sorted 50
      p99Nanos := percentile sorted 99
      heartbeats := heartbeats })

/-- Close the pass's connection cleanly, reporting a typed refusal or close failure loudly. -/
def closeConnectionProgram (connection : TransportLeanin.Connection) (label : String) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← liftCarrier (TransportLeanin.Connection.close connection) with
  | .error error =>
      throw (IO.userError
        s!"{label}: Connection.close failed: {TransportLeanin.Error.toString error}")
  | .ok (.error refusal) =>
      throw (IO.userError
        s!"{label}: Connection.close returned {TransportLeanin.ConnectionError.toString refusal}")
  | .ok (.ok ()) => pure ()

/-- Run one warm-cycle pass on a fresh carrier loop, executor, and freshly connected persistent
connection to `127.0.0.1:<port>`, with a 30-second pass bound and a 30-second close bound, closing
the connection cleanly at the end. -/
def measureCyclePass (label : String) (options : Options) :
    IO (Except IO.Error CycleResult) := do
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let hooks ← LeanIn.Runtime.Hooks.new
    let clock := LeanIn.Runtime.Clock.live hooks
    let timeout := Std.Time.Millisecond.Offset.ofNat passTimeoutMs
    let outcome ←
      try
        let passWait ← LeanIn.Runtime.runOn lp executor
          (LeanIn.Runtime.Time.withTimeout clock timeout (cycleProgram label options))
        match passWait with
        | none =>
            pure (.error (IO.userError
              s!"{label}: pass timed out after {passTimeoutMs}ms waiting for {cycleRequests} requests"))
        | some (.error error) => pure (.error error)
        | some (.ok (connection, result)) => do
            let closeWait ← LeanIn.Runtime.runOn lp executor
              (LeanIn.Runtime.Time.withTimeout clock timeout
                (closeConnectionProgram connection label))
            match closeWait with
            | none =>
                pure (.error (IO.userError
                  s!"{label}: Connection.close timed out after {passTimeoutMs}ms"))
            | some (.error error) => pure (.error error)
            | some (.ok ()) => pure (.ok result)
      catch error => pure (.error error)
    executor.stop
    pure outcome

/-! ## Output formatting -/

private def padLeft2 (n : Nat) : String :=
  let text := toString n
  if text.length >= 2 then text else "0" ++ text

private def padLeft3 (n : Nat) : String :=
  let text := toString n
  if text.length >= 3 then text
  else if text.length == 2 then "0" ++ text
  else if text.length == 1 then "00" ++ text
  else text

/-- A count per operation as a decimal number with two fractional digits. -/
def formatPerOp (count ops : Nat) : String :=
  if ops == 0 then
    "0.00"
  else
    let scaled := (count * 100) / ops
    s!"{scaled / 100}.{padLeft2 (scaled % 100)}"

/-- A nanosecond duration as a decimal number with a unit: ns, us, ms, or s. -/
def formatLatencyNanos (nanos : Nat) : String :=
  if nanos < 1000 then
    s!"{nanos}ns"
  else if nanos < 1_000_000 then
    s!"{nanos / 1000}.{padLeft3 (nanos % 1000)}us"
  else if nanos < 1_000_000_000 then
    let millis := nanos / 1_000_000
    let fraction := (nanos % 1_000_000) / 1000
    s!"{millis}.{padLeft3 fraction}ms"
  else
    let seconds := nanos / 1_000_000_000
    let fraction := (nanos % 1_000_000_000) / 1_000_000
    s!"{seconds}.{padLeft3 fraction}s"

/-- Run a metadata command and return the trimmed first line of its stdout, reporting a nonzero
exit status or empty output as a named failure. -/
def runMetaCommand (label cmd : String) (args : Array String) : IO String := do
  let output ←
    try
      IO.Process.output { cmd := cmd, args := args }
    catch error =>
      throw (IO.userError s!"{label}: could not run {cmd}: {error}")
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{label}: {cmd} exited {output.exitCode}: {output.stderr.trimAscii.toString}")
  let trimmed :=
    match output.stdout.splitOn "\n" with
    | line :: _ => line.trimAscii.toString
    | [] => ""
  if trimmed.isEmpty then
    throw (IO.userError s!"{label}: {cmd} printed no output line")
  pure trimmed

/-! ## Command line -/

def usage : String :=
  "usage: bench-h1-decomp --port <n>"

private def parseNatural (flag value : String) : IO Nat := do
  match value.toNat? with
  | some n => pure n
  | none =>
      throw (IO.userError
        s!"{flag} expects a natural number, got {reprStr value}")

private def parseArgsAux (args : List String) (port? : Option Nat) : IO Options := do
  match args with
  | [] =>
      match port? with
      | some port => pure { port := port }
      | none =>
          throw (IO.userError s!"--port is required\n{usage}")
  | "--port" :: value :: rest => do
      let port ← parseNatural "--port" value
      parseArgsAux rest (some port)
  | arg :: _ =>
      throw (IO.userError
        s!"missing value or unexpected argument {reprStr arg}\n{usage}")

def parseArgs (args : List String) : IO Options := do
  let options ← parseArgsAux args none
  if options.port == 0 || options.port > 65535 then
    throw (IO.userError
      s!"--port expects a port in 1..65535, got {options.port}")
  pure options

/-! ## Entry point -/

def run (options : Options) : IO UInt32 := do
  let work ← makeWorkload options.port
  let timestamp ← runMetaCommand "timestamp" "date" #["-u", "+%Y-%m-%dT%H:%M:%SZ"]
  let leanVersion ← runMetaCommand "lean_version" "lean" #["--version"]
  let gitHead ← runMetaCommand "git_head" "git" #["rev-parse", "--short", "HEAD"]
  let rowNames := String.intercalate " " (rows.toList.map Row.name)
  IO.println s!"h1-decomp-meta timestamp={timestamp}"
  IO.println s!"h1-decomp-meta lean_version={leanVersion}"
  IO.println s!"h1-decomp-meta git_head={gitHead}"
  IO.println s!"h1-decomp-meta rows={rowNames}"
  IO.println s!"h1-decomp-meta passes={passes} iterations={componentIterations}"
  IO.println s!"h1-decomp-meta warmup={cycleWarmup}"
  IO.println "h1-decomp-meta cycle=warm loopback keep-alive connection to h1-single-pinned-buffered peer: sequential one outstanding request at a time; connection accept/connect and warmup requests excluded; ns/op is mean per-request duration, p50/p99 nearest-rank"
  IO.println "h1-decomp-meta peer=bench-serving --mode h1-single-pinned-buffered (1 carrier, fixed 200-byte body)"
  IO.println "h1-decomp-meta remainder=cycle ns/op minus the in-memory component rows (parse-head, handler, response-encode) from the same pass; socket-write reported alongside, not subtracted"
  IO.println "h1-decomp-meta allocations=IO.getNumHeartbeats per-thread small-object allocation event count (Lean heartbeat counter); excludes lean_alloc_object allocations and exposes no allocation bytes; no complete allocation count or proxy is claimed"
  IO.println "h1-decomp-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance"
  (← IO.getStdout).flush

  for row in rows do
    validateRow row work
    IO.println s!"h1-decomp validation {row.name}=ok"
  (← IO.getStdout).flush

  let mut componentByPass : Array (Array Nat) := #[]
  for pass in [1:passes + 1] do
    let mut passValues : Array Nat := #[]
    for row in rows do
      validateRow row work
      let measurement ← runComponentPass row pass work
      let (ns, heartbeats) ← finishComponentPass row pass measurement
      let small := formatPerOp heartbeats componentIterations
      IO.println s!"h1-decomp component {row.name} {pass} ns/op={ns} small-allocs/op={small}"
      (← IO.getStdout).flush
      passValues := passValues.push ns
    componentByPass := componentByPass.push passValues

  for pass in [1:passes + 1] do
    let cycleLabel := s!"cycle pass {pass}"
    let cycle ←
      match ← measureCyclePass cycleLabel options with
      | .ok result => pure result
      | .error error =>
          throw (IO.userError s!"bench-h1-decomp: {error}")
    let small := formatPerOp cycle.heartbeats cycle.requests
    IO.println s!"h1-decomp cycle {pass} requests={cycle.requests} ns/op={cycle.meanNanos} p50={formatLatencyNanos cycle.p50Nanos} p99={formatLatencyNanos cycle.p99Nanos} small-allocs/op={small}"
    (← IO.getStdout).flush
    let values := componentByPass[pass - 1]!
    let parseHeadNs := values[0]!
    let handlerNs := values[1]!
    let responseEncodeNs := values[2]!
    let componentSum := parseHeadNs + handlerNs + responseEncodeNs
    let remainder : Int := Int.ofNat cycle.meanNanos - Int.ofNat componentSum
    IO.println s!"h1-decomp remainder {pass} ns={remainder}"
    (← IO.getStdout).flush
  LeanIn.Runtime.Io.stop
  pure 0

end H1Decompose

open H1Decompose

def main (args : List String) : IO UInt32 := do
  try
    let options ← parseArgs args
    let code ← run options
    (← IO.getStdout).flush
    (← IO.getStderr).flush
    IO.Process.exit code.toUInt8
  catch error =>
    IO.eprintln s!"bench-h1-decomp: {error}"
    (← IO.getStderr).flush
    IO.Process.exit (1 : UInt8)
