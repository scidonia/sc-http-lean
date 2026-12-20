# websocket-leanin

An RFC 6455 client over the `TransportLeanin` HTTP carrier. The package opens no socket and drives
no TLS session of its own: `ws` maps to the carrier's `http` and `wss` to its verified `https`.
`connect` hides the HTTP upgrade — it sends the GET request, validates the `101` response, and
takes over the still-open carrier — so the caller supplies only a URL, a configuration, and the
carrier's `TransportLeanin.Controls`. `sendText` and `sendBinary` each write one masked frame. A
receive reads server frames, answers pings with pongs, reassembles a fragmented message under
`Config.maxMessageBytes` and `Config.maxMessageFragments`, validates UTF-8 over the assembled text,
and performs the close handshake; a close frame is answered and the carrier is released.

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
`LeanIn.Net.ReadSlot.recv?`, which at LeanIn v0.28.1 races its readiness, stop, and optional
deadline watcher handles with `Runtime.Leaf.race` (`LeanIn/Net/Transport.lean`). `docs/interface.md`
describes `Runtime.Leaf.race` as `Task.select` followed by cancellation of every non-winner. A
stop or a spent budget releases the receive admission and leaves the client and carrier usable.

LeanIn v0.28.1 documents the heterogeneous-awaitable select idiom as `LeanIn.Runtime.select` over
`SelectArm.cell` and `SelectArm.timer` arms (`docs/async-guide.md`, section "Spawn, select, and a
timer"; `docs/interface.md` §4; `LeanIn/Runtime/VM.lean` `SelectArm`/`select`), with homogeneous
`select!` as `Task.select` sum sugar and, for arbitrary heterogeneous awaited operations, the
first-wins `RawCell` wrapper idiom (`docs/interface.md` §5). The view relies on the runtime's
cancelable receive rather than composing that idiom itself.

## Failures

A failed connect, send, receive, or close reports `WebSocketLeanin.Error`: `.transport` wraps the
`TransportLeanin.Error` cause (deadline, cancellation, receive failure, TLS refusal), `.protocol`
is an RFC 6455 or handshake violation, `.messageLimit` and `.fragmentLimit` are the configured
bounds, `.busy` is the local concurrent-receive refusal, and `.cleanupFailed` keeps the operation's
failure and the carrier release failure. The byte-stream view reports `WebSocketLeanin.StreamError`,
the ordinary carrier's `LeanIn.Net.Error` constructor set with the WebSocket variants added;
`Error.toStreamError` performs that mapping and `StreamError.toNetError` folds it back onto the
plain channel.

A `receive?`/`receiveWith?` stop, spent budget, protocol refusal, bound refusal, or transport
failure that ends the client releases the carrier once; on `receiveWith?` a stop and a spent
receive budget instead release the receive admission and leave the client and carrier usable for a
later receive. A view write after this side's close handshake or an observed peer close refuses
with `.closed`.
