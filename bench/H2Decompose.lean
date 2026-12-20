/-
  HTTP/2 serving-cost decomposition instrument.

  Actor: a benchmark driver that starts `bench-serving --mode h2-carrier-group-pinned-streaming`
  with piped stdin (FIFO-held),
  reads its `PORT <n>` line, invokes this executable with `--port <n>`, and closes the peer's stdin to
  end the run.

  Boundary: the executable's stdout (keyed `decomp-meta ...`, one `decomp validation ...` line per
  component row, `decomp component ...`, `decomp cycle ...`, `decomp throughput ...`, and
  `decomp remainder ...` lines), its exit status, and the loopback TCP connections it opens: the
  `HttpServerLeanin.H2Handler`-shaped peer session of the outbound dispatcher rows and the per-pass
  loopback pair the `socket-write` row writes to.

  Measurement construction: six component rows, one op covering one request cycle's work in that
  stage on one thread, over the fixed in-memory matrix payload — a bodyless `GET /` with the four
  pseudo-header fields (`:method`, `:scheme`, `:authority`, `:path`) and the fixed 200-byte
  `bench-serving` response (status 200, `Content-Length: 200`, body prefixed
  `sc-http-lean bench-serving fixed 200-byte response body ` padded with `x`). Every component row
  uses the microbench two-pass discipline: a fixed call count (`iterations`) per pass declared in the
  meta output, two separately timed passes, iteration-index rotation where an input varies, every
  timed call sanity-checked and folded into a checksum that must equal the call count, passes never
  averaged, and a precondition run before each timed pass. The once-per-connection handshake
  (`acceptClientHandshake` over the fixed client preface and SETTINGS frame) is processed once in
  setup; the timed request rows cover the request HEADERS frame (END_STREAM) only. The six rows:

  * `frame-decode` — `Http.H2.Codec.decodeHeader` plus `Http.H2.Codec.decode` over the fixed request
    HEADERS frame (END_STREAM | END_HEADERS), rotated across stream identifiers 1, 3, 5, 7 — the
    mirror of the route's `parseOneFrame`.
  * `hpack-decode` — `Http.H2.Server.decodeRequestHead` over the fixed request header block with one
    connection-wide dynamic table held across the pass. The fixed request block is encoded
    `withoutIndexing` (the outbound stack's request encoding), so the held table stays at its
    steady-state empty contents; the table is still threaded through every op exactly as the route's
    connection-wide `State.table` is.
  * `stream-state-offer` — `Http.H2.Server.step` over the request HEADERS frame event from the
    post-handshake state, plus `LeanIn.Task.Sync.Channel.new` at the route's per-stream mailbox
    capacity (8) and a `trySend`-only offer of a work-item-shaped message — the mirror of
    `openStreamIO`.
  * `drain-await-handler` — one `Channel.recv` of the offered item, the trivial handler call returning
    the prebuilt fixed response, the drain-after-work `recv` returning closed for a bodyless request,
    and a per-stream outcome cell resolve/await shaped like the route's publish handling.
  * `response-encode` — `Http.H2.Server.encodeResponseHead` for the fixed response head plus
    `Http.H2.Codec.encode` of the response HEADERS frame and the one END_STREAM DATA frame,
    rotated across stream identifiers 1, 3, 5, 7 so each op encodes the runtime-selected head
    and frame pair.
  * `socket-write` — the response-side core work through `Http.H2.Server.step` over the response
    events (`responseHead`, `responseChunk` carrying the 200-byte body, and `bodyConsumed` of 0 octets),
    producing the HEADERS and END_STREAM DATA write actions, plus a real loopback TCP write of the
    encoded response frame bytes to a draining peer opened once per pass through a LeanIn listener
    and outbound connect inside the executable. For the bodyless fixed payload the shipped route
    emits no `WINDOW_UPDATE`; the credit-return path runs through the `bodyConsumed` bookkeeping and
    produces no frame, so that is the matrix payload's true flow-control-update contribution. The
    pass validates that total drained octets equal the encoded response octets.

  The bench-side message shape offered through the mailbox is this file's own (`StreamMessage.work`
  carrying a stream identifier and the decoded request head); the route's `H2WorkItem` and
  `StreamMessage` types are package-private, so the channel capacity and offer discipline are the
  route's while the payload shape is bench-side.

  Cycle and throughput: the `cycle` section opens one freshly connected pinned session per pass
  through `TransportLeanin.H2.Outbound` (`Outbound.connect` → `Session.openStream` →
  `StreamHandle.await` → `Session.close`) and submits `requests` bodyless `GET /` requests strictly
  one at a time from one dedicated non-owner OS thread (the idle-connection single-request cycle).
  Per-request latency runs from just before `Session.openStream` until complete response return from
  `StreamHandle.await`; p50 and p99 are nearest-rank. The `throughput` section opens its own freshly
  connected pinned session per pass and submits the same request count from four dedicated non-owner
  OS threads with at most one outstanding stream per thread (the dispatcher's matched `-m 1`
  construction); req/s is completed streams over the elapsed time from first submission to last
  completion. Each response's status (200) and body size (200 octets) are verified and a mismatch is
  a named failure with a nonzero exit.

  Remainder: per pass, `decomp remainder <pass> ns=<n>` is that pass's cycle p50 latency in
  nanoseconds minus the sum of the six component rows' ns/op values from the same pass. It is printed
  keyed and never asserted; its measurement content is the client stack, the kernel loopback round
  trip, executor scheduling, channel and event crossings, the blocking-pool dispatch, GC pauses, and
  everything else the in-memory mirror does not model.

  Metadata: `timestamp`, `lean_version`, and `git_head` are each a separate `decomp-meta` line
  following the dispatcher executable's `runMetaCommand` convention; the allocations statement records
  that the Lean toolchain exposes no per-op allocation counter and no proxy is claimed; the caveat
  records that these are workstation development-loop baselines and canonical figures come from the
  leased reference gcloud instance.

  Bounds and failures: component rows run a fixed finite iteration count and two passes; each pass
  timeout for the cycle/throughput sections and the session close is 30 seconds, reported as a named
  failure; a connect refusal, stream refusal, typed stream failure, unexpected status or body size,
  validation failure, checksum mismatch, or nonzero close note is a named failure and a nonzero exit.
  The executable has no stdin monitor.
-/
import Http.H2
import Http.H2.Codec
import Http.H2.Codec.Hpack
import Http.H2.Codec.Hpack.Encode
import Http.H2.Codec.Hpack.Decode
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
import LeanIn.Task.Sync
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.H2.Outbound

open Http

namespace H2Decompose

private instance : Inhabited Http.H2.Codec.Frame :=
  ⟨{ frameType := .data
     flags := Http.H2.Codec.Flags.none
     streamId := 0
     payload := ByteArray.empty }⟩

/-- Lift one IO action into the failing async computation. -/
private def eio {α : Type} (act : IO α) : LeanIn.Task.EAsync IO.Error α := monadLift act

/-- Fetch an array element by index or fail loudly, avoiding an inhabited-element requirement. -/
private def elementAt {α : Type} (label : String) (items : Array α) (index : Nat) : IO α := do
  match items[index]? with
  | some item => pure item
  | none =>
      throw (IO.userError
        s!"{label}: index {index} outside array of {items.size} elements")

/-! ## Fixed workload -/

/-- The exact byte count of the fixed response body: 200 bytes. -/
def fixedBodySize : Nat := 200

/-- The fixed 200-byte body every mode serves, constructed from a prefix padded to the exact length. -/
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

/-- Timed passes per component row and per cycle/throughput section. -/
def passes : Nat := 2

/-- Requests submitted per cycle pass and streams submitted per throughput pass. -/
def requestCount : Nat := 200

/-- Dedicated non-owner OS threads submitting streams in one throughput pass. -/
def nonOwnerThreads : Nat := 4

/-- The peer's fixed response status and body size. -/
def expectedStatus : Nat := 200

def expectedBodySize : Nat := 200

/-- Bounded wait for one cycle/throughput pass and for closing the pass's session. -/
def passTimeoutMs : Nat := 30000

/-- The route's per-stream mailbox capacity (`HttpServerLeanin/H2.lean`'s
`streamMailboxCapacity`). -/
def streamMailboxCapacity : Nat := 8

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

/-- A HPACK field built from UTF-8 text. -/
def headerField (name value : String) : Http.H2.Codec.Hpack.HeaderField :=
  ⟨name.toUTF8, value.toUTF8⟩

/-- The fixed request fields: the four pseudo-header fields of a bodyless `GET /` to the peer. -/
def requestHeaderFields (authority : String) : Array Http.H2.Codec.Hpack.HeaderField :=
  #[headerField ":method" "GET",
    headerField ":scheme" "http",
    headerField ":authority" authority,
    headerField ":path" "/"]

/-- The rotated stream identifiers for the decode and state rows. -/
def rotatedStreamIds : Array UInt32 := #[1, 3, 5, 7]

/-- A HEADERS frame carrying `block` for `streamId` with `END_STREAM | END_HEADERS`. -/
def requestHeadersFrame (streamId : UInt32) (block : ByteArray) : Http.H2.Codec.Frame :=
  { frameType := .headers
    flags := Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endStream
      Http.H2.Codec.Flags.endHeaders
    streamId := streamId
    payload := block }

/-- Encode one frame through the public codec, failing loudly on a refusal. -/
def encodeFrame (label : String) (frame : Http.H2.Codec.Frame)
    (maxFrameSize : Nat := Http.H2.Codec.defaultMaxFrameSize) : IO ByteArray := do
  match Http.H2.Codec.encode frame maxFrameSize with
  | .ok bytes => pure bytes
  | .error error =>
      throw (IO.userError s!"{label}: frame encode refused: {reprStr error}")

/-- The write-frame actions of one step, in order. -/
def writeFrames (actions : Array Http.H2.Server.Action) : Array Http.H2.Codec.Frame :=
  actions.filterMap fun action =>
    match action with
    | .writeFrame frame => some frame
    | _ => none

/-- The response-side core events for the fixed bodyless request cycle: response head,
200-byte final chunk, and the zero-octet body-consumed report. Returns the write-frame actions
produced by the three steps. -/
def responseEventFrames (state : Http.H2.Server.State) :
    Except Http.H2.Server.ServerError (Array Http.H2.Codec.Frame) := do
  let (afterHead, headActions) ←
    Http.H2.Server.step state
      (.responseHead 1 fixedStatus fixedResponseHeaders false)
  let (afterChunk, chunkActions) ←
    Http.H2.Server.step afterHead (.responseChunk 1 fixedBody true)
  let (_, consumedActions) ←
    Http.H2.Server.step afterChunk (.bodyConsumed 1 0)
  pure (writeFrames (headActions ++ chunkActions ++ consumedActions))

/-- One request cycle's fixed workloads, built once at startup from the peer port. -/
structure Workload where
  port : Nat
  authority : String
  requestHead : Http.H2.Server.RequestHead
  headerBlock : ByteArray
  settingsFrame : Http.H2.Codec.Frame
  settingsBytes : ByteArray
  headersFrames : Array Http.H2.Codec.Frame
  headersFrameBytes : Array ByteArray
  postHandshakeState : Http.H2.Server.State
  openRequestState : Http.H2.Server.State
  response : Http.Server.Response
  responseFrames : Array Http.H2.Codec.Frame
  responseBytes : ByteArray
  responseHeadersRotations : Array (Array Http.Header)
  bodylessRequest : HttpServerLeanin.H2Request

/-- Build all fixed workloads and validate the handshake and response framing once. -/
def makeWorkload (port : Nat) : IO Workload := do
  let authority := s!"127.0.0.1:{port}"
  let fields := requestHeaderFields authority
  let headerBlock :=
    (Http.H2.Codec.Hpack.encodeHeaderList fields Http.H2.Codec.Hpack.DynamicTable.empty
      .withoutIndexing false).1
  let settingsFrame ←
    match Http.H2.Codec.Settings.frame Http.H2.clientSettings with
    | .ok frame => pure frame
    | .error error =>
        throw (IO.userError s!"fixed client SETTINGS refused: {reprStr error}")
  let settingsBytes ← encodeFrame "fixed client SETTINGS" settingsFrame
  let (clientSettings, answer) ←
    match Http.H2.Server.acceptClientHandshake {} Http.H2.connectionPreface settingsFrame with
    | .ok result => pure result
    | .error error =>
        throw (IO.userError s!"fixed client handshake refused: {reprStr error}")
  if answer.size != 2 then
    throw (IO.userError
      s!"fixed client handshake produced {answer.size} answer frames, expected 2")
  let postHandshakeState := Http.H2.Server.initialState {} clientSettings
  let requestHead ←
    match Http.H2.Server.decodeRequestHead headerBlock with
    | .ok (head, _) => pure head
    | .error error =>
        throw (IO.userError
          s!"fixed request head refused: {reprStr error}")
  if requestHead.method != .get || requestHead.scheme != "http"
      || requestHead.authority != authority || requestHead.path != "/"
      || !requestHead.headers.isEmpty then
    throw (IO.userError
      s!"fixed request head decoded to a different request: {reprStr requestHead}")
  let mut headersFrames : Array Http.H2.Codec.Frame := #[]
  let mut headersFrameBytes : Array ByteArray := #[]
  for streamId in rotatedStreamIds do
    let frame := requestHeadersFrame streamId headerBlock
    let bytes ← encodeFrame s!"fixed request HEADERS {streamId}" frame
    headersFrames := headersFrames.push frame
    headersFrameBytes := headersFrameBytes.push bytes
  let openRequestState ←
    match Http.H2.Server.step postHandshakeState
        (.frame (requestHeadersFrame 1 headerBlock)) with
    | .ok (state, actions) =>
        let delivered := actions.any fun action =>
          match action with
          | .deliverHead streamId head endStream =>
              streamId == 1 && head.path == "/" && endStream
          | _ => false
        if !delivered then
          throw (IO.userError
            "fixed request HEADERS did not deliver a stream 1 request head")
        pure state
    | .error error =>
        throw (IO.userError
          s!"fixed request HEADERS refused by the server core: {reprStr error}")
  let response ← makeFixedResponse
  let responseFrames ←
    match responseEventFrames openRequestState with
    | .ok frames => pure frames
    | .error error =>
        throw (IO.userError
          s!"fixed response events refused by the server core: {reprStr error}")
  if responseFrames.size != 2 then
    throw (IO.userError
      s!"fixed response events produced {responseFrames.size} write frames, expected 2")
  match responseFrames[0]!, responseFrames[1]! with
  | hero, data =>
      if hero.frameType != .headers
          || Http.H2.Codec.Flags.has hero.flags Http.H2.Codec.Flags.endStream
          || !Http.H2.Codec.Flags.has hero.flags Http.H2.Codec.Flags.endHeaders then
        throw (IO.userError "fixed response first frame is not a HEADERS block with END_HEADERS only")
      if data.frameType != .data
          || !Http.H2.Codec.Flags.has data.flags Http.H2.Codec.Flags.endStream
          || data.payload.size != fixedBodySize then
        throw (IO.userError "fixed response second frame is not the END_STREAM DATA frame")
  let maxFrame := Http.H2.Server.State.maxSendFrameSize openRequestState
  let mut responseBytes := ByteArray.empty
  for frame in responseFrames do
    let bytes ← encodeFrame "fixed response" frame maxFrame
    responseBytes := responseBytes ++ bytes
  if responseBytes.isEmpty then
    throw (IO.userError "fixed response encoded to zero octets")
  let bodylessRequest : HttpServerLeanin.H2Request :=
    { streamId := 1
      head := requestHead
      body := { next := pure HttpServerLeanin.H2BodyRead.end } }
  let responseHeadersRotations : Array (Array Http.Header) :=
    rotatedStreamIds.map fun _ => fixedResponseHeaders
  pure
    { port := port
      authority := authority
      requestHead := requestHead
      headerBlock := headerBlock
      settingsFrame := settingsFrame
      settingsBytes := settingsBytes
      headersFrames := headersFrames
      headersFrameBytes := headersFrameBytes
      postHandshakeState := postHandshakeState
      openRequestState := openRequestState
      response := response
      responseFrames := responseFrames
      responseBytes := responseBytes
      responseHeadersRotations := responseHeadersRotations
      bodylessRequest := bodylessRequest }

/-! ## Component rows -/

/-- The six component rows in pipeline order. -/
inductive Row where
  | frameDecode
  | hpackDecode
  | streamStateOffer
  | drainAwaitHandler
  | responseEncode
  | socketWrite

def Row.name : Row → String
  | .frameDecode => "frame-decode"
  | .hpackDecode => "hpack-decode"
  | .streamStateOffer => "stream-state-offer"
  | .drainAwaitHandler => "drain-await-handler"
  | .responseEncode => "response-encode"
  | .socketWrite => "socket-write"

def rows : Array Row :=
  #[.frameDecode, .hpackDecode, .streamStateOffer, .drainAwaitHandler, .responseEncode,
    .socketWrite]

/-- The bench-side message shape offered through the per-stream mailbox. The route's own
`StreamMessage` is package-private, so only the channel capacity and the `trySend`-only offer
discipline are shared with it. -/
structure WorkItem where
  streamId : UInt32
  head : Http.H2.Server.RequestHead

inductive StreamMessage where
  | work (item : WorkItem)
  | body (offset : Nat) (bytes : ByteArray) (endStream : Bool)
  | trailers (trailers : Array Http.Header)

/-- Frame-decode op over one rotated request HEADERS frame. -/
def frameDecodeOp (work : Workload) (i : Nat) : Nat :=
  let index := i % work.headersFrameBytes.size
  let bytes := work.headersFrameBytes[index]!
  let expected := work.headersFrames[index]!
  match Http.H2.Codec.decodeHeader bytes 0 with
  | .error _ => 0
  | .ok header =>
      if header.frameType != .headers || header.length != expected.payload.size then 0
      else if !Http.H2.Codec.Flags.has header.flags Http.H2.Codec.Flags.endStream
          || !Http.H2.Codec.Flags.has header.flags Http.H2.Codec.Flags.endHeaders then 0
      else
        match Http.H2.Codec.decode bytes 0 with
        | .error _ => 0
        | .ok (frame, consumed) =>
            if frame.frameType == .headers && frame.payload == expected.payload
                && consumed == bytes.size then 1 else 0

/-- Stream-state-offer op: step the request HEADERS event from the post-handshake state, then
create the per-stream mailbox at the route's capacity and offer one work-item-shaped message with
`trySend` only. -/
def streamStateOfferOp (work : Workload) (i : Nat) : IO Nat := do
  let index := i % work.headersFrames.size
  let frame := work.headersFrames[index]!
  match Http.H2.Server.step work.postHandshakeState (.frame frame) with
  | .error _ => pure 0
  | .ok (_, actions) =>
      let delivered := actions.any fun action =>
        match action with
        | .deliverHead streamId head endStream =>
            streamId == frame.streamId && head.method == .get && head.path == "/" && endStream
        | _ => false
      if !delivered then
        pure 0
      else do
        let mailbox ← LeanIn.Task.Sync.Channel.new StreamMessage streamMailboxCapacity
        let item : WorkItem := { streamId := frame.streamId, head := work.requestHead }
        match ← LeanIn.Task.Sync.Channel.trySend mailbox (.work item) (fun _ => pure ()) with
        | .sent => pure 1
        | _ => pure 0

/-- Response-encode op: encode the fixed response head block and both response frames, selecting
the runtime header list and stream identifier by the iteration index. -/
def responseEncodeOp (work : Workload) (i : Nat) : Nat :=
  let index := i % work.responseHeadersRotations.size
  let streamId := rotatedStreamIds[index]!
  let headers := work.responseHeadersRotations[index]!
  let block := Http.H2.Server.encodeResponseHead fixedStatus headers
  let headerFrame : Http.H2.Codec.Frame :=
    { frameType := .headers
      flags := Http.H2.Codec.Flags.endHeaders
      streamId := streamId
      payload := block }
  let dataFrame : Http.H2.Codec.Frame :=
    { frameType := .data
      flags := Http.H2.Codec.Flags.endStream
      streamId := streamId
      payload := fixedBody }
  match Http.H2.Codec.encode headerFrame Http.H2.Codec.defaultMaxFrameSize,
      Http.H2.Codec.encode dataFrame Http.H2.Codec.defaultMaxFrameSize with
  | .ok headerBytes, .ok dataBytes =>
      if !block.isEmpty && headerBytes.size == 9 + block.size
          && dataBytes.size == 9 + fixedBody.size then 1 else 0
  | _, _ => 0

/-- Run one immediate asynchronous computation under a context whose steps must not park; a
parking step is a named failure because the fixed workloads always have their queued value or
resolved outcome ready. -/
def runAsyncNow {α : Type} (ctx : LeanIn.Task.Ctx) (a : LeanIn.Task.Async α) : IO α := do
  let cell ← IO.mkRef (none : Option α)
  a.step (fun value _ => cell.set (some value)) ctx
  match ← cell.get with
  | some value => pure value
  | none =>
      throw (IO.userError
        "an immediate asynchronous step parked; the fixed workload expects a ready result")

/-- The trivial handler returning the prebuilt fixed response. -/
def trivialHandler (response : Http.Server.Response) : HttpServerLeanin.H2Handler Unit :=
  fun _ _ => pure response

/-- One prebuilt drain-await-handler input: a one-shot mailbox holding the offered work item and a
one-shot outcome cell. -/
structure DrainInput where
  mailbox : LeanIn.Task.Sync.Channel StreamMessage
  outcome : LeanIn.Task.Join (Except Http.H2.Server.ServerError Unit)

/-- Drain-await-handler op: receive the offered work item, call the trivial handler, close the
mailbox as publish does, receive the drain-after-work closed result, resolve the outcome cell, and
await it. -/
def drainAwaitHandlerOp (response : Http.Server.Response) (request : HttpServerLeanin.H2Request)
    (cancel : LeanIn.Task.Cancel) (input : DrainInput) : IO Nat := do
  let ctx := LeanIn.Task.Ctx.unbound cancel (fun _ => pure ())
  let handler := trivialHandler response
  match ← runAsyncNow ctx (LeanIn.Task.Sync.Channel.recv input.mailbox) with
  | .value (.work item) =>
      if item.streamId != 1 || item.head.path != "/" then
        pure 0
      else
        match ← runAsyncNow ctx (handler () request) with
        | .error _ => pure 0
        | .ok received =>
            if received.status != fixedStatus || received.headers != fixedResponseHeaders
                || received.body.isNone then
              pure 0
            else do
              LeanIn.Task.Sync.Channel.close input.mailbox
              match ← runAsyncNow ctx (LeanIn.Task.Sync.Channel.recv input.mailbox) with
              | .closed =>
                  LeanIn.Task.Join.resolve input.outcome (fun _ => pure ()) (.ok ())
                  let awaited ← runAsyncNow ctx
                    (LeanIn.Task.Async.await
                      (show LeanIn.Task.Task
                        (Except Http.H2.Server.ServerError Unit) from
                          ⟨input.outcome, cancel⟩))
                  match awaited with
                  | .ok () => pure 1
                  | .error _ => pure 0
              | _ => pure 0
  | _ => pure 0

/-- Prepare `iterations` one-shot drain inputs: each mailbox holds one offered work item and each
outcome cell is fresh. The preparation is outside the timed pass. -/
def prepareDrainInputs (iterations : Nat) (work : Workload) : IO (Array DrainInput) := do
  let mut inputs : Array DrainInput := #[]
  for _ in [0:iterations] do
    let mailbox ← LeanIn.Task.Sync.Channel.new StreamMessage streamMailboxCapacity
    let item : WorkItem := { streamId := 1, head := work.requestHead }
    match ← LeanIn.Task.Sync.Channel.trySend mailbox (.work item) (fun _ => pure ()) with
    | .sent => pure ()
    | _ =>
        throw (IO.userError
          "drain-await-handler preparation: the fresh mailbox refused its work item")
    let outcome ←
      (LeanIn.Task.Join.new : IO
        (LeanIn.Task.Join (Except Http.H2.Server.ServerError Unit)))
    inputs := inputs.push { mailbox := mailbox, outcome := outcome }
  pure inputs

/-! ## Socket-write row -/

/-- Drain the accepted loopback peer into a byte-count sink until end of stream. -/
partial def drainPeer (peer : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (sink : IO.Ref Nat) : LeanIn.Task.EAsync IO.Error Unit := do
  match ← LeanIn.Runtime.Conn.recv peer hooks 65536 with
  | none => pure ()
  | some bytes => do
      sink.modify fun total => total + bytes.size
      drainPeer peer hooks sink

/-- One timed socket-write pass: open the loopback pair once, write the fixed response frame bytes
once per iteration to the draining peer, shut the write side down, and validate that total drained
octets equal the encoded response octets. -/
def socketProgram (pass iterations : Nat) (work : Workload)
    (listener : LeanIn.Runtime.Listener) (port : UInt16) :
    LeanIn.Task.EAsync IO.Error (Nat × Nat) := do
  let hooks ← eio LeanIn.Runtime.Hooks.new
  let client ← LeanIn.Runtime.Io.connect (LeanIn.Runtime.loopback port) 10000
  let peer ← LeanIn.Runtime.Listener.accept listener hooks
  let sink ← eio (IO.mkRef (0 : Nat))
  let drainer ← LeanIn.Task.MonadAsync.spawn (drainPeer peer hooks sink)
  let start ← eio IO.monoNanosNow
  let mut checksum := 0
  for _ in [0:iterations] do
    let ok : Bool :=
      match responseEventFrames work.openRequestState with
      | .ok frames => frames == work.responseFrames
      | .error _ => false
    LeanIn.Runtime.Conn.send client hooks work.responseBytes
    if ok then
      checksum := checksum + 1
  let stop ← eio IO.monoNanosNow
  LeanIn.Runtime.Conn.shutdown client hooks
  let _ ← LeanIn.Task.MonadAwait.await drainer
  let received ← eio sink.get
  let expected := iterations * work.responseBytes.size
  if received != expected then
    throw (IO.userError
      s!"socket-write pass {pass}: the draining peer received {received} octets, expected {expected}")
  eio (LeanIn.Runtime.Io.close client)
  eio (LeanIn.Runtime.Io.close peer)
  eio (LeanIn.Runtime.Listener.close listener)
  pure (stop - start, checksum)

/-- Run one socket-write pass on a fresh carrier loop, executor, listener, and connection pair. -/
def runSocketPass (pass iterations : Nat) (work : Workload) : IO (Nat × Nat) := do
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
    let address ← LeanIn.Runtime.Listener.sockName listener
    let port : UInt16 :=
      match address with
      | .v4 bound => bound.port
      | .v6 bound => bound.port
    let outcome : Except IO.Error (Nat × Nat) ←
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

/-- Precondition for the frame-decode row: validate the once-per-connection SETTINGS frame and
every rotated request HEADERS frame. -/
def validateFrameDecode (work : Workload) : IO Unit := do
  match Http.H2.Codec.decodeHeader work.settingsBytes 0 with
  | .error error =>
      throw (IO.userError s!"SETTINGS header refused: {reprStr error}")
  | .ok header =>
      require "SETTINGS header type" (header.frameType == .settings)
  match Http.H2.Codec.decode work.settingsBytes 0 with
  | .error error =>
      throw (IO.userError s!"SETTINGS frame refused: {reprStr error}")
  | .ok (frame, consumed) => do
      require "SETTINGS frame type" (frame.frameType == .settings)
      require "SETTINGS frame length" (consumed == work.settingsBytes.size)
  for index in [0:work.headersFrameBytes.size] do
    let bytes := work.headersFrameBytes[index]!
    let expected := work.headersFrames[index]!
    match Http.H2.Codec.decodeHeader bytes 0 with
    | .error error =>
        throw (IO.userError s!"HEADERS header refused: {reprStr error}")
    | .ok header => do
        require "HEADERS header type" (header.frameType == .headers)
        require "HEADERS header length" (header.length == expected.payload.size)
        require "HEADERS END_STREAM"
          (Http.H2.Codec.Flags.has header.flags Http.H2.Codec.Flags.endStream)
        require "HEADERS END_HEADERS"
          (Http.H2.Codec.Flags.has header.flags Http.H2.Codec.Flags.endHeaders)
    match Http.H2.Codec.decode bytes 0 with
    | .error error =>
        throw (IO.userError s!"HEADERS frame refused: {reprStr error}")
    | .ok (frame, consumed) => do
        require "HEADERS frame payload"
          (frame.frameType == .headers && frame.payload == expected.payload)
        require "HEADERS frame length" (consumed == bytes.size)

/-- Precondition for the hpack-decode row: the fixed request head decodes to the expected
bodyless `GET /` against the empty dynamic table. -/
def validateHpackDecode (work : Workload) : IO Unit := do
  match Http.H2.Server.decodeRequestHead work.headerBlock .empty with
  | .error error =>
      throw (IO.userError s!"request head refused: {reprStr error}")
  | .ok (head, _) => do
      require "request head method" (head.method == .get)
      require "request head scheme" (head.scheme == "http")
      require "request head authority" (head.authority == work.authority)
      require "request head path" (head.path == "/")
      require "request head regular fields" head.headers.isEmpty

/-- Precondition for the stream-state-offer row: the post-handshake state accepts every rotated
request HEADERS frame and delivers its stream, and a fresh mailbox accepts a work item. -/
def validateStreamStateOffer (work : Workload) : IO Unit := do
  for frame in work.headersFrames do
    match Http.H2.Server.step work.postHandshakeState (.frame frame) with
    | .error error =>
        throw (IO.userError s!"request HEADERS step refused: {reprStr error}")
    | .ok (_, actions) => do
        let delivered := actions.any fun action =>
          match action with
          | .deliverHead streamId head endStream =>
              streamId == frame.streamId && head.method == .get && head.path == "/"
                && endStream
          | _ => false
        require s!"request HEADERS delivery for stream {frame.streamId}" delivered
  let mailbox ← LeanIn.Task.Sync.Channel.new StreamMessage streamMailboxCapacity
  let item : WorkItem := { streamId := 1, head := work.requestHead }
  match ← LeanIn.Task.Sync.Channel.trySend mailbox (.work item) (fun _ => pure ()) with
  | .sent => pure ()
  | _ => throw (IO.userError "a fresh mailbox refused its work item")

/-- Precondition for the drain-await-handler row: a fresh one-shot input completes the whole
receive/handler/drain/outcome path with the expected response. -/
def validateDrainAwaitHandler (work : Workload) : IO Unit := do
  let inputs ← prepareDrainInputs 1 work
  let cancel ← LeanIn.Task.Cancel.new
  let input ← elementAt "drain-await-handler validation" inputs 0
  let checksum ← drainAwaitHandlerOp work.response work.bodylessRequest cancel input
  require "drain-await-handler circuit" (checksum == 1)

/-- Precondition for the response-encode row: the fixed response encodes to the expected two
non-empty frames. -/
def validateResponseEncode (work : Workload) : IO Unit := do
  for i in [0:work.responseHeadersRotations.size] do
    require "response encode op" (responseEncodeOp work i == 1)
  let block := Http.H2.Server.encodeResponseHead fixedStatus fixedResponseHeaders
  require "response header block non-empty" (!block.isEmpty)
  let headerFrame : Http.H2.Codec.Frame :=
    { frameType := .headers
      flags := Http.H2.Codec.Flags.endHeaders
      streamId := 1
      payload := block }
  let dataFrame : Http.H2.Codec.Frame :=
    { frameType := .data
      flags := Http.H2.Codec.Flags.endStream
      streamId := 1
      payload := fixedBody }
  let mut frameCount := 0
  for frame in #[headerFrame, dataFrame] do
    match Http.H2.Codec.encode frame Http.H2.Codec.defaultMaxFrameSize with
    | .error error =>
        throw (IO.userError s!"response frame refused: {reprStr error}")
    | .ok bytes => do
        require "response frame non-empty" (!bytes.isEmpty)
        frameCount := frameCount + 1
  require "response frame count" (frameCount == 2)

/-- Precondition for the socket-write row: one loopback round trip drains exactly the encoded
response frame octets. -/
def validateSocketWrite (work : Workload) : IO Unit := do
  match responseEventFrames work.openRequestState with
  | .error error =>
      throw (IO.userError s!"response events refused: {reprStr error}")
  | .ok frames =>
      require "response events frame count" (frames.size == 2)
      require "response events frame shape" (frames == work.responseFrames)
  require "response bytes non-empty" (!work.responseBytes.isEmpty)
  let (_, checksum) ← runSocketPass 0 1 work
  require "socket-write round trip" (checksum == 1)

/-- Run one component row's precondition. -/
def validateRow (row : Row) (work : Workload) : IO Unit := do
  match row with
  | .frameDecode => validateFrameDecode work
  | .hpackDecode => validateHpackDecode work
  | .streamStateOffer => validateStreamStateOffer work
  | .drainAwaitHandler => validateDrainAwaitHandler work
  | .responseEncode => validateResponseEncode work
  | .socketWrite => validateSocketWrite work

/-- Time `iterations` IO ops, passing each call its iteration index and folding the 0/1 sanity
results into the checksum. -/
def timePassIO (iterations : Nat) (op : Nat → IO Nat) : IO (Nat × Nat) := do
  let mut sink := 0
  let start ← IO.monoNanosNow
  for i in [0:iterations] do
    sink := sink + (← op i)
  let stop ← IO.monoNanosNow
  pure (stop - start, sink)

/-- Run one component row's timed pass, returning elapsed nanoseconds and the checksum. -/
def runComponentPass (row : Row) (pass : Nat) (work : Workload) : IO (Nat × Nat) := do
  match row with
  | .frameDecode =>
      timePassIO componentIterations fun i => pure (frameDecodeOp work i)
  | .hpackDecode => do
      let mut table := Http.H2.Codec.Hpack.DynamicTable.empty
      let mut sink := 0
      let start ← IO.monoNanosNow
      for _ in [0:componentIterations] do
        match Http.H2.Server.decodeRequestHead work.headerBlock table with
        | .ok (head, nextTable) => do
            table := nextTable
            if head.method == .get && head.scheme == "http"
                && head.authority == work.authority && head.path == "/"
                && head.headers.isEmpty then
              sink := sink + 1
        | .error _ => pure ()
      let stop ← IO.monoNanosNow
      pure (stop - start, sink)
  | .streamStateOffer =>
      timePassIO componentIterations fun i => streamStateOfferOp work i
  | .drainAwaitHandler => do
      let inputs ← prepareDrainInputs componentIterations work
      let cancel ← LeanIn.Task.Cancel.new
      timePassIO componentIterations fun i => do
        let input ← elementAt "drain-await-handler" inputs i
        drainAwaitHandlerOp work.response work.bodylessRequest cancel input
  | .responseEncode =>
      timePassIO componentIterations fun i => pure (responseEncodeOp work i)
  | .socketWrite =>
      runSocketPass pass componentIterations work

/-- Require the checksum to equal the call count and return the integer ns/op. -/
def finishComponentPass (row : Row) (pass elapsed checksum : Nat) : IO Nat := do
  if checksum != componentIterations then
    throw (IO.userError
      s!"decomp component {row.name} pass {pass}: {componentIterations - checksum} of {componentIterations} calls failed")
  pure (elapsed / componentIterations)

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

/-- A rate as a decimal number with two fractional digits. -/
def formatRate (count durationNanos : Nat) : String :=
  if durationNanos == 0 then
    "0.00"
  else
    let scaled := (count * 1_000_000_000 * 100) / durationNanos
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

/-- Nearest-rank percentile over an ascending-sorted array of nanosecond samples. -/
def percentile (sorted : Array Nat) (percent : Nat) : Nat :=
  if sorted.isEmpty then
    0
  else
    let n := sorted.size
    let rank := (percent * n + 99) / 100
    let index := if rank == 0 then 0 else rank - 1
    sorted[index.min (n - 1)]!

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

/-! ## Cycle and throughput sections -/

/-- The executor capacity and worker count shape the outbound contracts use. -/
abbrev BenchExecutor := LeanIn.Runtime.Executor 256

/-- The parsed command-line options: the required peer port. -/
structure Options where
  port : Nat

def usage : String :=
  "usage: bench-h2-decomp --port <n>"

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

def peerAddress (port : Nat) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat port }

def streamRequest (port : Nat) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/" } }

/-- One stream's latency sample: the monotone nanosecond readings at submission and complete
response return. -/
structure StreamSample where
  submitAt : Nat
  doneAt : Nat

/-- One non-owner worker thread's share of the pass: it opens and completes streams
`workerIndex, workerIndex + workerCount, …`, so every open and await runs off the carrier loop's
owning thread and at most one stream per worker is outstanding. -/
def runStreamWorker (session : TransportLeanin.H2.Outbound.Session) (port : Nat)
    (streams : Nat) (workerIndex : Nat) (workerCount : Nat) :
    IO (Except String (Array StreamSample)) := do
  let mut samples : Array StreamSample := #[]
  let mut index := workerIndex
  let mut failure? : Option String := none
  while index < streams && failure?.isNone do
    let submitAt ← IO.monoNanosNow
    match ← TransportLeanin.H2.Outbound.Session.openStream session (streamRequest port) with
    | .error failure =>
        failure? := some
          s!"stream {index}: Session.openStream returned typed failure {reprStr failure}"
    | .ok handle =>
        match ← TransportLeanin.H2.Outbound.StreamHandle.await handle with
        | .error failure =>
            failure? := some
              s!"stream {index}: StreamHandle.await returned typed failure {reprStr failure}"
        | .ok response =>
            let doneAt ← IO.monoNanosNow
            if response.status.code != expectedStatus then
              failure? := some
                s!"stream {index}: response status {response.status.code}, expected {expectedStatus}"
            else if response.body.size != expectedBodySize then
              failure? := some
                s!"stream {index}: response body {response.body.size} octets, expected {expectedBodySize}"
            else do
              samples := samples.push { submitAt := submitAt, doneAt := doneAt }
              index := index + workerCount
  match failure? with
  | some detail => pure (.error detail)
  | none => pure (.ok samples)

/-- One measured pass's summary. -/
structure PassResult where
  samples : Nat
  durationNanos : Nat
  p50Nanos : Nat
  p99Nanos : Nat

/-- Summarise one pass's stream samples into completed count, duration, and p50/p99 latencies,
with pass duration measured from the first submission to the last completion. -/
def summarisePass (label : String) (samples : Array StreamSample) :
    IO (Except IO.Error PassResult) := do
  match samples[0]? with
  | none =>
      pure (.error (IO.userError s!"{label}: no stream samples"))
  | some first => do
      let mut minSubmit := first.submitAt
      let mut maxDone := first.doneAt
      let mut latencies : Array Nat := #[]
      for sample in samples do
        if sample.submitAt < minSubmit then
          minSubmit := sample.submitAt
        if sample.doneAt > maxDone then
          maxDone := sample.doneAt
        latencies := latencies.push (sample.doneAt - sample.submitAt)
      let sorted := latencies.qsort (fun a b => a < b)
      pure (.ok
        { samples := samples.size
          durationNanos := maxDone - minSubmit
          p50Nanos := percentile sorted 50
          p99Nanos := percentile sorted 99 })

/-- Close the pass's session from a non-owner thread while the owner keeps the loop driven,
bounded by `timeoutMs`. -/
def awaitCloseBounded (session : TransportLeanin.H2.Outbound.Session)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (executor : BenchExecutor)
    (label : String) (timeoutMs : Nat) :
    IO (Except IO.Error (Option TransportLeanin.Error)) := do
  let done ← (IO.Promise.new : IO (IO.Promise
    (Except IO.Error (Option TransportLeanin.Error))))
  let _ ← IO.asTask (do
      let outcome : Except IO.Error (Option TransportLeanin.Error) ←
        try pure (.ok (← TransportLeanin.H2.Outbound.Session.close session))
        catch error => pure (.error error)
      done.resolve outcome) _root_.Task.Priority.dedicated
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let timeout := Std.Time.Millisecond.Offset.ofNat timeoutMs
  let waited : Except IO.Error (Option (Except IO.Error
      (Option TransportLeanin.Error))) ←
    try
      pure (.ok (← LeanIn.Runtime.runOn lp executor
        (LeanIn.Runtime.Time.withTimeout clock timeout
          (LeanIn.Runtime.Leaf.awaitPromiseE hooks done))))
    catch error => pure (.error error)
  match waited with
  | .error error => pure (.error error)
  | .ok none =>
      pure (.error (IO.userError
        s!"{label}: Session.close timed out after {timeoutMs}ms"))
  | .ok (some outcome) => pure outcome

/-- Run one connected pass submitting `options`' request count across `workerCount` dedicated
non-owner threads, bounded by `passTimeoutMs`, then close the session cleanly. -/
def runConnectedPass (label : String) (options : Options) (workerCount : Nat)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (executor : BenchExecutor)
    (session : TransportLeanin.H2.Outbound.Session) :
    IO (Except IO.Error PassResult) := do
  let workerCount := workerCount.min requestCount
  let resultsMutex ← Std.Mutex.new ([] : List (Except String (Array StreamSample)))
  let remaining ← Std.Mutex.new workerCount
  let passDone ← (IO.Promise.new : IO (IO.Promise (Except IO.Error Unit)))
  let resolved ← Std.Mutex.new false
  let finish (outcome : Except IO.Error Unit) : IO Unit := do
    let first ← resolved.atomically do
      let already ← get
      if already then
        pure false
      else do
        set true
        pure true
    if first then
      passDone.resolve outcome
  let recordWorker (index : Nat) : IO Unit := do
    let outcome : Except String (Array StreamSample) ←
      try runStreamWorker session options.port requestCount index workerCount
      catch error =>
        pure (.error s!"worker {index}: the stream worker threw: {error}")
    let error? ← resultsMutex.atomically do
      let current ← get
      let next := current ++ [outcome]
      set next
      pure (next.findSome? fun entry =>
        match entry with
        | .error detail => some detail
        | .ok _ => none)
    match error? with
    | some detail =>
        finish (.error (IO.userError s!"{label}: {detail}"))
    | none =>
        let left ← remaining.atomically do
          let n ← get
          let next := if n > 0 then n - 1 else 0
          set next
          pure next
        if left == 0 then
          finish (.ok ())
  for index in [0:workerCount] do
    let _ ← IO.asTask (recordWorker index) _root_.Task.Priority.dedicated
  let waitHooks ← LeanIn.Runtime.Hooks.new
  let waitClock := LeanIn.Runtime.Clock.live waitHooks
  let timeout := Std.Time.Millisecond.Offset.ofNat passTimeoutMs
  let waited : Except IO.Error (Option (Except IO.Error Unit)) ←
    try
      pure (.ok (← LeanIn.Runtime.runOn lp executor
        (LeanIn.Runtime.Time.withTimeout waitClock timeout
          (LeanIn.Runtime.Leaf.awaitPromiseE waitHooks passDone))))
    catch error => pure (.error error)
  match waited with
  | .error error => pure (.error error)
  | .ok none =>
      pure (.error (IO.userError
        s!"{label}: timed out after {passTimeoutMs}ms waiting for {requestCount} streams"))
  | .ok (some (.error error)) => pure (.error error)
  | .ok (some (.ok ())) => do
      let entries ← resultsMutex.atomically do pure (← get)
      if entries.length != workerCount then
        pure (.error (IO.userError
          s!"{label}: recorded {entries.length} worker results, expected {workerCount}"))
      else
        match entries.findSome? (fun entry =>
            match entry with
            | .error detail => some detail
            | .ok _ => none) with
        | some detail => pure (.error (IO.userError s!"{label}: {detail}"))
        | none => do
            let mut samples : Array StreamSample := #[]
            for entry in entries do
              match entry with
              | .ok streamSamples => samples := samples ++ streamSamples
              | .error _ => pure ()
            if samples.size != requestCount then
              pure (.error (IO.userError
                s!"{label}: collected {samples.size} stream samples, expected {requestCount}"))
            else
              let closeOutcome ← awaitCloseBounded session lp executor label passTimeoutMs
              match closeOutcome with
              | .error error => pure (.error error)
              | .ok (some closeError) =>
                  pure (.error (IO.userError
                    s!"{label}: Session.close returned {reprStr closeError}"))
              | .ok none =>
                  summarisePass label samples

/-- Run one full pass on a fresh carrier loop, executor, and freshly connected pinned session
to `127.0.0.1:<port>`, closing the session cleanly at the end. -/
def measureSectionPass (label : String) (options : Options) (workerCount : Nat) :
    IO (Except IO.Error PassResult) := do
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let hooks ← LeanIn.Runtime.Hooks.new
    let clock := LeanIn.Runtime.Clock.live hooks
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let config : TransportLeanin.Config := { clientKind := .pinned }
    let outcome ←
      try
        match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
            (peerAddress options.port) with
        | .error error =>
            pure (.error (IO.userError
              s!"{label}: Outbound.connect to 127.0.0.1:{options.port} returned typed error {reprStr error}"))
        | .ok session =>
            runConnectedPass label options workerCount lp executor session
      catch error => pure (.error error)
    executor.stop
    pure outcome

/-! ## Entry point -/

def run (options : Options) : IO UInt32 := do
  let work ← makeWorkload options.port
  let timestamp ← runMetaCommand "timestamp" "date" #["-u", "+%Y-%m-%dT%H:%M:%SZ"]
  let leanVersion ← runMetaCommand "lean_version" "lean" #["--version"]
  let gitHead ← runMetaCommand "git_head" "git" #["rev-parse", "--short", "HEAD"]
  let rowNames := String.intercalate " " (rows.toList.map Row.name)
  IO.println s!"decomp-meta timestamp={timestamp}"
  IO.println s!"decomp-meta lean_version={leanVersion}"
  IO.println s!"decomp-meta git_head={gitHead}"
  IO.println s!"decomp-meta rows={rowNames}"
  IO.println s!"decomp-meta passes={passes} iterations={componentIterations}"
  IO.println "decomp-meta cycle=idle-connection single-request cycle: one outstanding request at a time; p50/p99 nearest-rank per pass"
  IO.println "decomp-meta throughput=four non-owner threads, at most one outstanding each, matched -m 1 construction"
  IO.println "decomp-meta peer=bench-serving --mode h2-carrier-group-pinned-streaming (1 carrier, fixed 200-byte body)"
  IO.println "decomp-meta allocations=not exposed: the Lean toolchain exposes no per-op allocation counter; no proxy is claimed"
  IO.println "decomp-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance"
  (← IO.getStdout).flush

  for row in rows do
    validateRow row work
    IO.println s!"decomp validation {row.name}=ok"
  (← IO.getStdout).flush

  let mut componentByPass : Array (Array Nat) := #[]
  for pass in [1:passes + 1] do
    let mut passValues : Array Nat := #[]
    for row in rows do
      validateRow row work
      let (elapsed, checksum) ← runComponentPass row pass work
      let ns := ← finishComponentPass row pass elapsed checksum
      IO.println s!"decomp component {row.name} {pass} ns/op={ns}"
      (← IO.getStdout).flush
      passValues := passValues.push ns
    componentByPass := componentByPass.push passValues

  for pass in [1:passes + 1] do
    let cycleLabel := s!"cycle pass {pass}"
    let cycle ←
      match ← measureSectionPass cycleLabel options 1 with
      | .ok result => pure result
      | .error error =>
          throw (IO.userError s!"bench-h2-decomp: {error}")
    IO.println s!"decomp cycle {pass} requests={cycle.samples} p50={formatLatencyNanos cycle.p50Nanos} p99={formatLatencyNanos cycle.p99Nanos}"
    (← IO.getStdout).flush
    let throughputLabel := s!"throughput pass {pass}"
    let throughput ←
      match ← measureSectionPass throughputLabel options nonOwnerThreads with
      | .ok result => pure result
      | .error error =>
          throw (IO.userError s!"bench-h2-decomp: {error}")
    IO.println s!"decomp throughput {pass} req_s={formatRate throughput.samples throughput.durationNanos}"
    (← IO.getStdout).flush
    let componentSum := (componentByPass[pass - 1]!).foldl (fun total ns => total + ns) 0
    let remainder : Int := Int.ofNat cycle.p50Nanos - Int.ofNat componentSum
    IO.println s!"decomp remainder {pass} ns={remainder}"
    (← IO.getStdout).flush
  LeanIn.Runtime.Io.stop
  pure 0

end H2Decompose

open H2Decompose

def main (args : List String) : IO UInt32 := do
  try
    let options ← parseArgs args
    let code ← run options
    (← IO.getStdout).flush
    (← IO.getStderr).flush
    IO.Process.exit code.toUInt8
  catch error =>
    IO.eprintln s!"bench-h2-decomp: {error}"
    (← IO.getStderr).flush
    IO.Process.exit (1 : UInt8)
