/-
  The connected byte-stream view over the message-level WebSocket client.

  `Socket` is a facade over `WebSocketLeanin.Client`, not a second connection path: its reads run
  over the same `receiveWith?`/`receive?` frame consumption the message API uses, and its writes
  run over `sendBinary`. Message boundaries are invisible at this surface — a read returns the
  stream's octets in order regardless of how the peer framed or split them into messages, and a
  write may fragment one buffer across several complete data messages. Control frames are handled
  inside the connection: pings are answered, pongs and continuations advance the message layer,
  and the close handshake surfaces as an ordinary end of stream. The deferred-pong resume is a
  property of the per-receive-controls route (`readWith?`); on the captured-controls route the
  connection-level stop is terminal, and a pending ping is answered inline exactly once before
  that terminal cancellation.

  Both surfaces may be used on the same `Client` with reads sequential by caller discipline. They
  drain the same cursor, so a message-level receive followed by a view read (or the reverse)
  delivers consecutive, non-duplicated, non-lossy octets; the view retains only what one read took
  past its request.

  The `{read, timer, stop}` composition is not composed locally. `readWith?` passes its
  `ReceiveControls` — the caller's stop token and relative `readDeadline` — unchanged to
  `WebSocketLeanin.Client.receiveWith?`. The client measures the relative budget once on the
  carrier's captured clock (`TransportLeanin.Takeover.readOrigin?`) and enforces it around each
  carrier read, reaching the carrier through `TransportLeanin.Takeover.readWith?` with the stop
  token and the remaining whole-millisecond bound. That carrier read is the runtime's cancelable
  receive: `LeanIn.Net.Tcp.recv?`/`LeanIn.Net.Tcp.PinnedClient.recv?` reach
  `LeanIn.Net.ReadSlot.recv?`. A stop or spent budget releases the receive admission and leaves
  the client and carrier usable, and this package writes no local select or first-wins wrapper.

  LeanIn v0.30.0 documents the heterogeneous-awaitable select idiom as `LeanIn.Runtime.select`
  over `SelectArm.cell` and `SelectArm.timer` arms (`docs/async-guide.md`, section "Spawn,
  select, and a timer"; `docs/interface.md` §4; `LeanIn/Runtime/VM.lean` `SelectArm`/`select`),
  with homogeneous `select!` as `Task.select` sum sugar and, for arbitrary heterogeneous awaited
  operations, the first-wins `RawCell` wrapper idiom (`docs/interface.md` §5). At v0.30.0 the
  runtime's `ReadSlot.recv?` races its readiness, stop, and optional deadline watcher handles
  with `Runtime.Leaf.race` (`LeanIn/Net/Transport.lean`), which `docs/interface.md` describes as
  `select` followed by loser cancellation. The view relies on that runtime operation rather than
  composing a select or wrapper itself.

  The upgrade stays hidden in `connect`: the request head, handshake validation, and carrier
  takeover all happen inside `Client.connect`, and no head, handshake, or takeover surface is
  exposed here. `stream` supplies the `LeanIn.Net.ConnectedStream` record LeanIn v0.30.0 expects —
  `read`, `write`, `flush`, `close`, and the optional `recv?` (and `recvUntil?`) — so LeanIn's
  `BufReader` and `BufferedWriter` wrap the view directly. The view supplies `recv?` over
  `readWith?`, delegating the caller's stop token and relative deadline through `ReceiveControls`
  and measuring the budget on the carrier's captured clock, so `BufReader.read?` and
  `BufReader.recvUntil?` observe stop, deadline, and typed outcomes through the view.
-/
import Http.WebSocket.ByteView
import Http.WebSocket.Session
import LeanIn.Net.Transport
import WebSocketLeanin.Client
import WebSocketLeanin.Config
import WebSocketLeanin.Error

namespace WebSocketLeanin

/-- A WebSocket connection presented as an ordinary connected byte stream.

The view holds the message-level client it draws from and the one retained suffix: octets one read
delivered past its request, kept for the next read. `unread` and the defaulted `retained` field are
public, and every operation is a function over them; `Socket.over` creates the retained-offset
ref alongside `unread`, while a socket literal that omits `retained` falls back to `unread`. -/
structure Socket where
  /-- The message-level client whose frame consumption and sends the view uses. -/
  client : Client
  /-- Octets one read delivered past its request, retained for the next read. -/
  unread : IO.Ref ByteArray
  /-- The retained-offset backing state, when the view was built by `Socket.over`. Its presence
  lets `readView?` and `readWithView?` take views without copying the unconsumed suffix.
  `Socket.over` creates it; a socket literal constructed without it falls back to `unread`. -/
  retained : Option (IO.Ref Http.WebSocket.RetainedBuffer) := none

namespace Socket

/-- Lift a `BaseIO` action into the view's error channel.

Mapping note: the lift is the library `EAsync.ofAsync (Async.ofIO (BaseIO.toIO action))` form; it
steps the action in the caller's `Task.Ctx` verbatim and wraps its result in the channel's `ok`,
with no `awaitOp` context synthesized, so the step's cancellation token and routes stay the
caller's own. An `IO.Error` thrown by the action propagates out of the step as before, not into the
`StreamError` channel. -/
private def liftBase {α : Type} (action : BaseIO α) :
    LeanIn.Task.EAsync StreamError α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (BaseIO.toIO action))

/-- Thread one message-level computation onto the view's `StreamError` channel, mapping a failure
through `Error.toStreamError` and leaving a value untouched.

Mapping note: the hand-written CPS constructor
`⟨fun k ctx => action.step (fun result ctx' => k (match result with ...) ctx') ctx⟩` is replaced
by the library's `EAsync.ofAsync` lift and a do-block that maps the inner result: `ofAsync action`
steps the message-level action in the caller's `Task.Ctx` verbatim and wraps the `Except Error α`
as the outer value, and the match maps a `.error error` through `Error.toStreamError`. The library
lift is used rather than a machine `awaitOp` because the action may reach owner-bound carrier
operations (`PinnedClient` steps compare the step's owner capability and identity) and `awaitOp`
synthesizes an ownerless context. -/
private def mapError {α : Type} (action : EA α) :
    LeanIn.Task.EAsync StreamError α := do
  match ← LeanIn.Task.EAsync.ofAsync action with
  | .ok value => pure value
  | .error error => throw (Error.toStreamError error)

/-- The largest payload one complete binary data message carries through this view. A write larger
than this is split across several complete data messages in order, because peers and intermediaries
enforce their own message-size limits. -/
def writeFrameBytes : Nat := 1048576

/-- Build a view over an existing message-level client.

Both surfaces drain the same frame cursor, so mixed use delivers contiguous octets when the caller
sequences its reads. The view starts with no retained bytes. -/
def over (client : Client) : BaseIO Socket := do
  let unread ← IO.mkRef ByteArray.empty
  let retained ← IO.mkRef Http.WebSocket.RetainedBuffer.empty
  return { client, unread, retained := some retained }

/-- Connect to `url`, complete the HTTP upgrade internally, and return the connected view.

The upgrade is `Client.connect`'s: the request head, handshake validation, subprotocol offer, and
carrier takeover all happen inside this call, so the view exposes no head, handshake, or takeover
surface. Errors map through `Error.toStreamError`. -/
def connect (config : Config) (url : String) (controls : TransportLeanin.Controls) :
    LeanIn.Task.EAsync StreamError Socket := do
  let client ← mapError (WebSocketLeanin.connect config url controls)
  liftBase (over client)

/-- Refuse a read after this side started `close` and the carrier's release completed. A
peer-initiated close never sets the local close bit, so it is not refused here. -/
private def refuseLocalClose (sock : Socket) : LeanIn.Task.EAsync StreamError Unit := do
  let closed ← liftBase (WebSocketLeanin.closed? sock.client)
  if closed then
    let localClosed ← liftBase (WebSocketLeanin.localClose? sock.client)
    if localClosed then
      throw .closed

/-- Refuse a write or flush after the carrier's release completed following either side's close:
this side's close handshake or an observed peer close. -/
private def refuseWrittenClose (sock : Socket) : LeanIn.Task.EAsync StreamError Unit := do
  let closed ← liftBase (WebSocketLeanin.closed? sock.client)
  if closed then
    let localClosed ← liftBase (WebSocketLeanin.localClose? sock.client)
    if localClosed then
      throw .closed
    let peerClosed ← liftBase (WebSocketLeanin.peerClosed? sock.client)
    if peerClosed then
      throw .closed

/-- Load the unconsumed bytes as a retained buffer. When the socket carries a retained-offset ref
it is read directly; a socket literal without one falls back to wrapping `unread` in a fresh
retained buffer, so no retained bytes are lost. -/
private def loadBuffer (sock : Socket) : BaseIO Http.WebSocket.RetainedBuffer := do
  match sock.retained with
  | some ref => ref.get
  | none => return Http.WebSocket.RetainedBuffer.ofByteArray (← sock.unread.get)

/-- Store a retained suffix taken by a view read. The retained ref is updated without copying the
suffix; the legacy `unread` mirror is updated only when no retained ref exists. -/
private def storeViewBuffer (sock : Socket)
    (buffer : Http.WebSocket.RetainedBuffer) : BaseIO Unit := do
  match sock.retained with
  | some ref => ref.set buffer
  | none => sock.unread.set buffer.view.toByteArray

/-- Store a retained suffix taken by a `ByteArray` read, updating both the retained ref and the
legacy `unread` mirror so the public field keeps its meaning. -/
private def storeByteArrayBuffer (sock : Socket)
    (buffer : Http.WebSocket.RetainedBuffer) : BaseIO Unit := do
  match sock.retained with
  | some ref =>
      ref.set buffer
      sock.unread.set buffer.view.toByteArray
  | none => sock.unread.set buffer.view.toByteArray

/-- Append one received message's octets to any retained bytes, take the leading `request` octets
of the result, and retain the rest; the returned `ByteArray` copies only the taken extent. The
message's octets stay in order whether they arrived as one message or a fragment sequence. -/
private def takeMessage (sock : Socket) (bytes : ByteArray) (request : Nat) :
    LeanIn.Task.EAsync StreamError (Option ByteArray) := do
  let buffer ← liftBase (loadBuffer sock)
  let combined := buffer.append bytes
  match combined.takeView? request with
  | none => pure none
  | some (taken, rest) =>
      liftBase (storeByteArrayBuffer sock rest)
      pure (some taken.toByteArray)

/-- Append one received message's octets to any retained bytes, take the leading `request` octets
of the result as a borrowed view, and retain the rest without copying the suffix. -/
private def takeMessageView (sock : Socket) (bytes : ByteArray) (request : Nat) :
    LeanIn.Task.EAsync StreamError (Option Http.WebSocket.ByteView) := do
  let buffer ← liftBase (loadBuffer sock)
  let combined := buffer.append bytes
  match combined.takeView? request with
  | none => pure none
  | some (taken, rest) =>
      liftBase (storeViewBuffer sock rest)
      pure (some taken)

/-- Read up to `size` octets of the stream. A delivered message whose octets are empty while no
bytes are retained is skipped by another receive on the same route; each skip consumes one frame
or performs one carrier read. -/
private partial def readImpl (sock : Socket) (controls : Option ReceiveControls) (size : UInt64) :
    LeanIn.Task.EAsync StreamError (Option ByteArray) := do
  refuseLocalClose sock
  if ← liftBase (WebSocketLeanin.pumpActive? sock.client) then
    throw (.busy : StreamError)
  let request := Http.WebSocket.Session.SocketView.readSize size
  let buffered ← liftBase (loadBuffer sock)
  if !buffered.isEmpty then
    match buffered.takeView? request with
    | none => pure ()
    | some (taken, rest) =>
        liftBase (storeByteArrayBuffer sock rest)
        return some taken.toByteArray
  let received ←
    match controls with
    | none => mapError (WebSocketLeanin.receive? sock.client)
    | some controls => mapError (WebSocketLeanin.receiveWith? sock.client controls)
  match received with
  | some (.text value) =>
      let octets := value.toUTF8
      if octets.isEmpty then readImpl sock controls size
      else takeMessage sock octets request
  | some (.binary value) =>
      if value.isEmpty then readImpl sock controls size
      else takeMessage sock value request
  | some (.close _ _) => pure none
  | none => do
      let peerClosed ← liftBase (WebSocketLeanin.peerClosed? sock.client)
      if peerClosed then
        pure none
      else
        throw (.protocol "the carrier ended without the peer's close frame")

/-- Borrowing-view counterpart of `readImpl`: the same local-close refusal, empty-message skip,
peer-close `none`, carrier-end protocol failure, and stop/deadline propagation, returning a
`ByteView` that borrows the immutable backing array without copying the taken or retained suffix
when the socket accumulates a retained offset. -/
private partial def readViewImpl (sock : Socket) (controls : Option ReceiveControls)
    (size : UInt64) : LeanIn.Task.EAsync StreamError (Option Http.WebSocket.ByteView) := do
  refuseLocalClose sock
  if ← liftBase (WebSocketLeanin.pumpActive? sock.client) then
    throw (.busy : StreamError)
  let request := Http.WebSocket.Session.SocketView.readSize size
  let buffered ← liftBase (loadBuffer sock)
  if !buffered.isEmpty then
    match buffered.takeView? request with
    | none => pure ()
    | some (taken, rest) =>
        liftBase (storeViewBuffer sock rest)
        return some taken
  let received ←
    match controls with
    | none => mapError (WebSocketLeanin.receive? sock.client)
    | some controls => mapError (WebSocketLeanin.receiveWith? sock.client controls)
  match received with
  | some (.text value) =>
      let octets := value.toUTF8
      if octets.isEmpty then readViewImpl sock controls size
      else takeMessageView sock octets request
  | some (.binary value) =>
      if value.isEmpty then readViewImpl sock controls size
      else takeMessageView sock value request
  | some (.close _ _) => pure none
  | none => do
      let peerClosed ← liftBase (WebSocketLeanin.peerClosed? sock.client)
      if peerClosed then
        pure none
      else
        throw (.protocol "the carrier ended without the peer's close frame")

/-- Read up to `size` octets of the stream, or `none` at end of stream.

The bytes returned are the stream's octets in order regardless of how the peer framed or split
them into messages; message boundaries are invisible. A zero `size` asks for at most 65,536 octets,
following the `normalizeReadSize` precedent's zero case; a nonzero `size` is taken as written —
this view deliberately does not adopt `normalizeReadSize`'s above-65,536 cap, because the view
slices messages itself and retains what one read took past its request. A short read carrying
fewer octets than requested is ordinary: one message can complete with fewer octets than asked
for.

A read after this side started `close` and released the carrier is the typed `.closed` refusal,
matching the ordinary carrier's post-close refusals; a peer-initiated close is not refused that
way. Retained bytes from an earlier read are returned first without touching the carrier. When
none are retained, the read performs message-level receives under the client's captured controls
until a message contributes octets or the stream ends: a text message becomes its UTF-8 octets
and a binary message its bytes; octets past the request are retained for the next read; a
peer-initiated close, already echoed and released by the receive path, is the ordinary end of
stream (`none`); and a receive that reports the end of the carrier with no peer close frame is
the typed `.protocol` failure, never a clean close. An empty message contributes no octets and is
skipped: the read continues to the next message, so an empty message never surfaces as an empty
chunk or as end of stream. A peer close observed earlier also reports `none`. After a `none`
result, `peerCloseInfo?` names the peer's close frame when one was observed.

Message, fragment, and protocol refusals and transport failures map through `Error.toStreamError`. -/
def read? (sock : Socket) (size : UInt64) :
    LeanIn.Task.EAsync StreamError (Option ByteArray) :=
  readImpl sock none size

/-- Read up to `size` octets of the stream under one receive's `ReceiveControls`, or `none` at end
of stream.

`controls` is passed unchanged to `Client.receiveWith?`, so its stop token and relative budget
govern the one receive this read performs exactly as the message API defines them: a stop ends a
parked carrier read as `.cancelled`, and a spent budget is `.deadline`, with the client and
carrier left usable. Retained bytes are still returned before any receive starts.

Otherwise the behavior is `read?`'s: local-close refusal first, a zero `size` asks for at most
65,536 octets, following the `normalizeReadSize` precedent's zero case, while a nonzero `size` is
taken as written — this view deliberately does not adopt `normalizeReadSize`'s above-65,536 cap,
because the view slices messages itself and retains what one read took past its request; a short
read is ordinary, an empty message is skipped by another receive on the same route, a peer close
is `none`, and a carrier end with no peer close frame is the typed `.protocol` failure. Errors map
through `Error.toStreamError`. -/
def readWith? (sock : Socket) (controls : ReceiveControls) (size : UInt64) :
    LeanIn.Task.EAsync StreamError (Option ByteArray) :=
  readImpl sock (some controls) size

/-- Read up to `size` octets of the stream as a borrowed `ByteView`, or `none` at end of stream.

This is `read?` with the same local-close refusal, zero-size 65,536-octet default, empty-message
skip, peer-close `none`, carrier-end `.protocol` failure, and typed refusal mapping, except that
the returned view borrows the immutable backing bytes and an unconsumed suffix is kept in the
retained-offset state without copying it. Dropping the view loses no unread bytes, and a later
read or append never mutates the array the view spans. -/
def readView? (sock : Socket) (size : UInt64) :
    LeanIn.Task.EAsync StreamError (Option Http.WebSocket.ByteView) :=
  readViewImpl sock none size

/-- Read up to `size` octets under one receive's `ReceiveControls` as a borrowed `ByteView`.

The stop and relative-deadline outcomes are `readWith?`'s, and the returned view has `readView?`'s
no-copy retained-offset lifetime. -/
def readWithView? (sock : Socket) (controls : ReceiveControls) (size : UInt64) :
    LeanIn.Task.EAsync StreamError (Option Http.WebSocket.ByteView) :=
  readViewImpl sock (some controls) size

/-- Send `bytes` as one or more complete binary data messages, in order, stopping at the first
failure. The chunk bound is the client's configured `Config.socketWriteChunkBytes`, falling back
to `writeFrameBytes` when configured as zero. -/
private partial def sendChunks (client : Client) (bytes : ByteArray) (offset total : Nat) :
    LeanIn.Task.EAsync StreamError Unit := do
  if offset < total then
    let configured := WebSocketLeanin.socketWriteChunkBytes client
    let bound := if configured == 0 then writeFrameBytes else configured
    let count := min bound (total - offset)
    let chunk :=
      if offset == 0 && count == bytes.size then bytes
      else bytes.extract offset (offset + count)
    mapError (WebSocketLeanin.sendBinary client chunk)
    sendChunks client bytes (offset + count) total
  else
    pure ()

/-- Write `bytes` to the stream.

A stream whose carrier release completed after this side's close handshake or after an observed
peer close refuses with the typed `.closed`; the peer-close cause is named by `peerCloseInfo?`,
because `.closed` carries no payload. A close frame that arrived on the wire but was not yet
observed by a read is not covered until a read observes it; a write in that window reaches the
ended carrier and fails terminally. An empty buffer writes no message and returns `0`. Otherwise
the buffer is split into consecutive chunks of at most `Config.socketWriteChunkBytes` octets
(default 1 MiB, preserving the historical `writeFrameBytes` bound) and each chunk is sent as one
complete binary data message through `Client.sendBinary`, in order; the peer
reassembles the byte stream from message order alone. One view write may therefore fragment across
several complete data messages, because peers and intermediaries enforce message-size limits. Any
send failure maps through `Error.toStreamError` and is terminal. On success the count is the whole
buffer's length: all-or-error, like the ordinary carrier's write. -/
def write (sock : Socket) (bytes : ByteArray) :
    LeanIn.Task.EAsync StreamError Nat := do
  refuseWrittenClose sock
  if bytes.isEmpty then
    return 0
  else
    sendChunks sock.client bytes 0 bytes.size
    pure bytes.size

/-- Complete the stream's write path.

A view write completes when its carrier write completes (send-all semantics below the view), so
`flush` performs no native work on an open stream. Like `write`, a stream whose carrier release
completed after this side's close handshake or after an observed peer close refuses with the typed
`.closed`; the peer-close cause is named by `peerCloseInfo?`. -/
def flush (sock : Socket) : LeanIn.Task.EAsync StreamError Unit := do
  refuseWrittenClose sock
  pure ()

/-- The peer's close classification, read after a `none` read.

The pinned v0.30.0 `ConnectedStream.read` returns only bytes, so a caller that must classify why the
stream ended reads this accessor after a `none` result: the peer close frame's code and reason
when one was observed, or `none` when no close frame was seen (including a carrier that ended with
no close handshake, which the read reports as the typed `.protocol` failure). It delegates to
`Client.peerCloseInfo?`. -/
def peerCloseInfo? (sock : Socket) : BaseIO (Option Http.WebSocket.CloseInfo) :=
  WebSocketLeanin.peerCloseInfo? sock.client

/-- Close the stream: send a close frame with code `1000` and an empty reason, await the peer's
answering close frame, and release the carrier.

This is `Client.close` with its default close frame. It is idempotent once the carrier is
released and a no-op after a peer-initiated close already ended the connection; errors map through
`Error.toStreamError`. -/
def close (sock : Socket) : LeanIn.Task.EAsync StreamError Unit :=
  mapError (WebSocketLeanin.close sock.client)

/-- The cancelable receive the stream record advertises: one read under a caller stop token and
relative deadline, delegated to `readWith?` with the view's zero-size 65,536-octet cap.

The `ConnectedStream` hooks and clock parameters are accepted for interface conformance; the view
uses its carried carrier captures and forwards the caller's stop and deadline in
`ReceiveControls`. Data and view end/peer close become `some (some bytes)` and `some none`; the
caller's stop (`.cancelled`) becomes outer `none` with no bytes consumed; every other error,
including the typed `.deadline`, is rethrown unchanged. -/
private def recvCancelable? (_hooks : LeanIn.Runtime.Hooks) (_clock : LeanIn.Runtime.Clock)
    (sock : Socket) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) :
    LeanIn.Task.EAsync StreamError (Option (Option ByteArray)) := do
  try
    match ← readWith? sock { stop := stop, readDeadline := deadline } 0 with
    | some bytes => return some (some bytes)
    | none => return some none
  catch error =>
    match error with
    | .cancelled => return none
    | other => throw other

/-- The view as a `LeanIn.Net.ConnectedStream`, so LeanIn's `BufReader` and `BufferedWriter` wrap
it directly.

The record literal supplies `read` (`read?`), `write`, `flush`, `close`, and `recv?`, matching the
LeanIn v0.30.0 record shape. `recv?` is supplied over `readWith?`, so `BufReader.read?` and
`BufReader.recvUntil?` observe the caller's stop token and relative deadline through the view.

`recv?` outcomes on the view's `StreamError` channel: outer `none` is the caller's stop — no bytes
were consumed, the receive admission is released, and a later read returns the pending bytes;
`some none` is the view's end of stream (peer close or observed end); `some (some bytes)` is data,
at most 65,536 octets (the zero-size cap), where a short read is ordinary and retained suffix bytes
come first; and a failure is thrown on `StreamError` with its constructor preserved — an expired
relative budget is the typed `.deadline`, never flattened into outer `none`, and every other
`StreamError` except `.cancelled` (`.protocol`, `.transport cause`, `.busy`, `.closed`, and the
rest) is rethrown unchanged.

The `ConnectedStream.recv?` `hooks` and `clock` parameters are accepted for interface conformance;
the view reads through its own `readWith?`, which measures the relative budget on the carrier's
captured clock and uses the carrier's captured controls, while forwarding the caller's `stop`
token and relative `deadline` through `ReceiveControls`. `read?` and `readWith?` keep their
existing behavior. -/
def stream : LeanIn.Net.ConnectedStream StreamError Socket :=
  { read := read?, write := write, flush := flush, close := close,
    recv? := some recvCancelable? }

end Socket

end WebSocketLeanin
