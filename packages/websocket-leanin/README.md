# websocket-leanin

An RFC 6455 client over the `TransportLeanin` HTTP carrier. The package opens no socket and drives
no TLS session of its own: `ws` maps to the carrier's `http` and `wss` to its verified `https`.
`connect` hides the HTTP upgrade — it sends the GET request, validates the `101` response, and
takes over the still-open carrier — so the caller supplies only a URL, a configuration, and the
carrier's `TransportLeanin.Controls`. `sendText` and `sendBinary` each write one masked frame. A
receive reads server frames, answers pings with pongs, reassembles a fragmented message under
`Config.maxMessageBytes` and `Config.maxMessageFragments`, validates UTF-8 over the assembled text,
and performs the close handshake; a close frame is answered and the carrier is released.

## Canonical session core

The client's frame, admission, close, and reassembly decisions live in the pure
`Http.WebSocket.Session` module under the root `http` package, shared with `websocket-std`. That
module has no I/O, carrier, or runtime types, and the `Http` import closure remains free of
`LeanIn`, `TransportLeanin`, and `Std.Async`. It owns the session state and transitions: pending
input, header validation, frame and reassembly steps, ping and deferred-pong ordering, read and
write admission, close admission and commit, peer-close observation and echo-once bookkeeping,
ended and closed flags, the neutral `Failure` mapping, and the socket-view read splitting.

`WebSocketLeanin.Client` holds a `Http.WebSocket.Session.State` plus its own waiter cells and
uses the `Policy.ordered` preset: ordered serialized write admission, a close budget measured
relative to close entry on the carrier's captured clock, the deferred-pong slot, per-call receive
controls, and recorded peer-close info. The adapter retains all carrier I/O, timing, mutex
guarding, join-cell waiter resolution, error construction, and the public API and byte-stream
view; public behavior is unchanged. The session module's `CarrierOp` and outcome types name the
carrier read, write, release, and turn operations as pure data; the adapter calls the session
transitions directly rather than executing an operation interpreter.

## Byte-stream view

`WebSocketLeanin.Socket` presents the same connection as an ordinary connected byte stream. `over`
builds a view over an existing `Client`, and `Socket.connect` opens a connection and returns a
view directly. `read?` and `readWith?` return the stream's octets in order with message boundaries
invisible; `write` splits a buffer into complete binary data messages of at most
`Socket.writeFrameBytes` octets, and `flush` performs no native work on an open stream. A peer
close is the ordinary end of stream (`none`), with `peerCloseInfo?` naming the peer's close frame;
`close` sends the default `1000` close frame and releases the carrier. `stream` supplies the
`LeanIn.Net.ConnectedStream` record that `BufReader` and `BufferedWriter` wrap.

The view and the message-level API drain one cursor on the same `Client`, so a message receive
followed by a view read (or the reverse) delivers consecutive, non-duplicated octets; the view
retains only the suffix one read took past its request.

`Socket.stream` advertises the `ConnectedStream.recv?` field over `readWith?`, forwarding each
receive's stop token and relative deadline through `ReceiveControls`. Outer `none` is the caller's
stop with no bytes consumed, `some none` is the view's end or a peer close, `some (some bytes)` is
data of at most 65,536 octets where a short read is ordinary, and a failure is thrown on
`StreamError` with its constructor preserved: an expired relative budget is the typed `.deadline`,
and every `StreamError` except `.cancelled` is rethrown unchanged. The `ConnectedStream` `hooks`
and `clock` arguments are accepted for interface conformance; the view measures the relative budget
on its captured carrier clock and uses its captured carrier controls while forwarding the caller's
stop and deadline. `BufReader.read?` and `BufReader.recvUntil?` therefore observe stop, deadline,
and typed outcomes through the view, falling back to the plain read or `recvUntil` path only when
the field is absent.

## Read composition

The read path's `{read, timer, stop}` composition is not composed in this package, and neither a
local heterogeneous select nor a first-wins wrapper is written here. `Socket.readWith?` passes its
`ReceiveControls` — the caller's stop token and relative `readDeadline` — unchanged to
`Client.receiveWith?`. The client measures the relative budget once on the carrier's captured
clock (`TransportLeanin.Takeover.readOrigin?`) and enforces it around each carrier read, reaching
the carrier through `TransportLeanin.Takeover.readWith?` with the stop token and the remaining
whole-millisecond bound. The carrier read in turn is the runtime's cancelable receive:
`LeanIn.Net.Tcp.recv?` and `LeanIn.Net.Tcp.PinnedClient.recv?` reach
`LeanIn.Net.ReadSlot.recv?`, which at LeanIn v0.30.0 races its readiness, stop, and optional
deadline watcher handles with `Runtime.Leaf.race` (`LeanIn/Net/Transport.lean`). `docs/interface.md`
describes `Runtime.Leaf.race` as `Task.select` followed by cancellation of every non-winner. A
stop or a spent budget releases the receive admission and leaves the client and carrier usable.

LeanIn v0.30.0 documents the heterogeneous-awaitable select idiom as `LeanIn.Runtime.select` over
`SelectArm.cell` and `SelectArm.timer` arms (`docs/async-guide.md`, section "Spawn, select, and a
timer"; `docs/interface.md` §4; `LeanIn/Runtime/VM.lean` `SelectArm`/`select`), with homogeneous
`select!` as `Task.select` sum sugar and, for arbitrary heterogeneous awaited operations, the
first-wins `RawCell` wrapper idiom (`docs/interface.md` §5). The view relies on the runtime's
cancelable receive rather than composing that idiom itself.

## Write admission

Every carrier write — `sendText`, `sendBinary`, pongs, close frames, and peer-close echoes — passes
through one ordered serialized write admission, so concurrent `sendText`/`sendBinary` callers all
wait their turn and complete without interleaving bytes, failing the client, or closing the peer.
Each send still writes one masked frame. A terminal transport write failure still marks the client
failed and releases its carrier. While this side's close is in flight, a later application send
returns the local `.busy` refusal before encoding, carrier I/O, or any failed state; once the
close has ended, a send reports the existing closed transport error.

## Close admission and closeTimeout

`Client.close` admission is atomic and deterministic. While a receive or an application write is
active, or after this side's close has already committed, `close` returns `.busy` without mutating
state, writing, or releasing the carrier; the caller may retry after the active operation ends,
and a second `close` after the handshake is a no-op once the carrier is released. With a parked
receive, stop-then-close is the documented contract and needs no polling: set
`ReceiveControls.stop` on the `receiveWith?` call, await its typed cancellation
`.transport (.protocolFailed .cancelled)` with no byte consumed, then retry `close`; the pending
bytes remain available to a later receive.

A recorded deferred pong is written once through the serialized write admission before this side's
local close frame, preserving the ping payload. The close handshake writes the close frame once,
awaits the peer's answering close frame, records `peerCloseInfo?`, and releases the carrier once;
a peer-initiated close is echoed exactly once on the receive path, never again by `close`. Close
is idempotent once released; a failed carrier release leaves the release-retry path available to
a later `close`.

`Config.closeTimeout : Option Std.Time.Millisecond.Offset` defaults to `none`, preserving the
unbounded close wait. When set to `some span`, the client measures one total budget at close entry
on the carrier's captured clock (`TransportLeanin.Takeover.readOrigin?`): it covers awaiting the
peer's answering close frame and the pong and read processing done while waiting, and each
peer-close read uses the remaining whole milliseconds. A ping answered during the wait draws on
the same total budget rather than resetting it. A spent or sub-millisecond remainder is the typed
transport deadline `.transport (.protocolFailed .deadlineExpired)`, which ends the client and
releases the carrier once. The close-frame write itself is not cancelable. `closeTimeout` is an
additive defaulted field, so existing `Config` record literals and downstream consumers remain
source-compatible.

## Behavior contracts

Four standalone contracts under `check/` pin this admission and close behavior:
`ConcurrentWritersContract`, `CloseAdmissionContract`, `CloseWhileReadContract`, and
`CloseTimeoutContract`. From the repository root, each runs in the focused form:

```
nix develop "path:$PWD" -c bash -c 'cd packages/websocket-leanin && lake build WebSocketLeanin && timeout --kill-after=1s 10s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/CloseTimeoutContract.lean'
```

`ConcurrentWritersContract` also takes the path of a compiled `check/fixtures/concurrent-peer.c`
as its final argument; the contract file's header carries the compile line.

The pure session core is pinned by two contracts under `packages/websocket-std/check/`:
`SessionCoreContract.lean` exercises the neutral transitions under both policies, and
`SessionPolicyParityContract.lean` compares `Policy.ordered` and `Policy.exclusive` on identical
inputs to pin their shared outcomes and their documented policy differences. From the repository
root they run together with:

```bash
nix develop "path:$PWD" -c bash -c 'lake build Http && lake env lean --run packages/websocket-std/check/SessionCoreContract.lean && lake env lean --run packages/websocket-std/check/SessionPolicyParityContract.lean'
```

## Failures

A failed connect, send, receive, or close reports `WebSocketLeanin.Error`: `.transport` wraps the
`TransportLeanin.Error` cause (deadline, cancellation, receive failure, TLS refusal), `.protocol`
is an RFC 6455 or handshake violation, `.messageLimit` and `.fragmentLimit` are the configured
bounds, `.busy` is the local admission refusal (a second concurrent receive, or a close or send
fenced by close admission), and `.cleanupFailed` keeps the operation's failure and the carrier
release failure. `close` returns `.busy` while a receive or application write is active or after
this side's close has committed, and an application send returns `.busy` while this side's close is
in flight; once the close has ended, a send reports the existing closed transport error. The
byte-stream view reports `WebSocketLeanin.StreamError`,
the ordinary carrier's `LeanIn.Net.Error` constructor set with the WebSocket variants added;
`Error.toStreamError` performs that mapping and `StreamError.toNetError` folds it back onto the
plain channel.

A `receive?`/`receiveWith?` stop, spent budget, protocol refusal, bound refusal, or transport
failure that ends the client releases the carrier once; on `receiveWith?` a stop and a spent
receive budget instead release the receive admission and leave the client and carrier usable for a
later receive. A view write after this side's close handshake or an observed peer close refuses
with `.closed`.
