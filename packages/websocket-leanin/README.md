# websocket-leanin

An RFC 6455 client over the `TransportLeanin` HTTP carrier. The package opens no socket and drives
no TLS session of its own: `ws` maps to the carrier's `http` and `wss` to its verified `https`.
`connect` hides the HTTP upgrade — it sends the GET request, validates the `101` response, and
takes over the still-open carrier — so the caller supplies only a URL, a configuration, and the
carrier's `TransportLeanin.Controls`. `sendText` and `sendBinary` each write one masked frame. A
receive reads server frames, answers pings with pongs, reassembles a fragmented message under
`Config.maxMessageBytes` and `Config.maxMessageFragments`, validates UTF-8 over the assembled text,
and performs the close handshake; a close frame is answered and the carrier is released.

## TLS server-name override

`WebSocketLeanin.Config.transport` is a `TransportLeanin.Config`, so its
`tlsServerName : Option String := none` field is the `wss` TLS server-name override with no
separate WebSocket field. With `some name`, the carrier's TLS SNI and peer-certificate
verification use that valid DNS name while the WebSocket request URL and the Upgrade `Host` header
remain the URL authority (`Host: <url-host>:<port>`), and `none` verifies the URL host as before.
The override is never DNS-resolved: `Config.transport.resolver` resolves only the URL authority,
and the resolver/hosts workaround that mapped a certificate DNS name to loopback is superseded.
A valid name is a non-empty ASCII DNS hostname of dot-separated labels of 1 to 63 letters, digits,
or hyphens, starting and ending with a letter or digit, at most 253 bytes total, with no leading or
trailing dot or empty label; IPv4 dotted-decimal matches, while an IPv6 literal, whitespace,
control or NUL characters, non-ASCII text, `_`, `:`, `/`, an edge hyphen, an empty string, and
overlong labels or names are invalid. `connect` validates an invalid `https` (`wss`) override
before any resolver lookup or socket, returning `Error.transport (.tlsFailed .setup)`; a wrong
override, or no override against a certificate that does not name the URL host, fails before the
upgrade with `Error.transport (.tlsFailed .hostnameMismatch)`, an untrusted or unreadable CA
remains `.untrustedCa` or `.caFile`, and mTLS client identity and
server chain verification are unaffected. The shared `sc_tls` pin is unchanged at `v0.9.0`.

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
view; existing public behavior is unchanged. The session module's `CarrierOp` and outcome types
name the carrier read, write, release, and turn operations as pure data; the adapter calls the
session transitions directly rather than executing an operation interpreter.

## Pure modules

The root `http` package carries three additive pure WebSocket modules, with no `IO`, carrier, or
runtime types:

- `Http.WebSocket.SendQueue` owns the bounded application mailbox, control priority, close fencing,
  batch selection, write accounting, and outbound fragmentation: `SendQueueConfig`
  (`maxQueuedMessages := 256`, `maxQueuedBytes := 1048576`, `maxBatchMessages := 32`,
  `maxBatchBytes := 1048576`, `coalesce := true`), `OutboundKind` (`.text` and `.binary` only),
  `QueueKind` (`.text`, `.binary`, `.ping`, `.pong`, `.close`, `.closeEcho`), `OutboundMessage`,
  `QueueEntry`, `QueueState`, `EnqueueOutcome` (`.accepted seq`, `.full`, `.closed`),
  `tryEnqueue`, `enqueueControl`, `commitClose`, `commitCloseAndEnqueue`, `takeBatch`,
  `markWritten`, and `fragmentOutbound`.
- `Http.WebSocket.ByteView` owns the borrowing views: `ByteView` (immutable backing `ByteArray`
  plus offset and length; slicing shares bytes), `RetainedBuffer` (retained offset with `view`,
  `append`, `takeView?`, and `takeByteArray?`), `MessageView` (text, borrowed binary view, or
  close), `ByteView.binaryView?`, and `Message.payloadView?`.
- `Http.WebSocket.Frame.encodeBatch` takes caller-supplied `(maskKey × Frame)` pairs, validates
  and encodes each with the same rules as `encode`, and concatenates the frames into one
  `ByteArray`. It does not generate fresh mask keys itself; existing `encode`, `encodeServer`, and
  `decode` are unchanged.

## Additive configuration

Four defaulted `Config` fields extend the client without changing existing fields or defaults:

- `writeQueue : SendQueueConfig := {}` — the outbound queue policy for mailboxes, `sendBatch`, and
  mailbox flushes; existing `sendText`/`sendBinary` sends are unaffected.
- `outboundFragmentBytes : Nat := 0` — zero keeps one frame per application message; a positive
  bound splits a larger `sendText`/`sendBinary` message into continuation frames of at most that
  payload size.
- `maxOutboundMessageBytes : Option Nat := none` — `none` leaves outbound payloads unbounded;
  `some bound` refuses a larger application message with the nonterminal `.messageLimit` before
  encoding or writing, leaving the client usable.
- `socketWriteChunkBytes : Nat := 1048576` — the carrier write chunk bound `Socket.write` splits
  a buffer into complete binary data messages at; it is not a WebSocket frame maximum, and zero
  falls back to `Socket.writeFrameBytes`.

`WebSocketLeanin` re-exports `SendQueueConfig`, `OutboundKind`, `OutboundMessage`, and
`EnqueueOutcome` from `Http.WebSocket.SendQueue`.

## Outbound mailboxes, batch sends, and pings

`openMailbox` opens a mailbox on a client, using `client.writeQueue` by default; multiple mailboxes
coexist per client with per-mailbox sequence numbers and `writtenSeq` and no cross-mailbox order.
A `SendMailbox` handle is `{client, id}` with `tryEnqueue` (non-blocking and off-lane-safe,
returning `.accepted seq`, `.full`, or `.closed`), a parking `offer` that waits for space or
`.closed`, `pending`, `queuedBytes`, `nextSeq`, and `flush`. `FlushResult` carries
`{framesWritten, bytesWritten, writtenSeq, closed}`.

`flushMailbox : Client → SendMailbox → EA FlushResult` drains one bounded batch on the client's
serialized write path, ahead of any coalesced batch send. An ended or closed flush writes nothing
and returns zero counts with the mailbox's current `writtenSeq` and `closed = true`, leaving
admitted entries untouched; a locally fenced open mailbox still drains its admitted entries. An
oversized application message refused by a public flush is a nonterminal `.messageLimit` that
restores the queue; an oversized queued entry during the close-time mailbox drain is a terminal
`.messageLimit` failure after the carrier release.

`sendBatch` sends an ordered `Array OutboundMessage` as one coalesced carrier write and preserves
call order; a committed close refuses it with the existing closed transport error, and an
oversized message is a nonterminal `.messageLimit` before encoding or writing. `sendPing` writes a
control ping of at most 125 octets; a larger payload is a nonterminal `.protocol` refusal before
writing, and the ping takes priority over unflushed mailbox frames.

## Batch receive and views

`receiveBatch?` and `receiveBatchWith?` drain up to a cap of complete messages under one read
admission: the first receive blocks, buffered complete frames drain without an extra carrier read,
a cap leaves the remaining messages buffered for the next call, and `#[]` is returned only for an
ended or closed client or a zero cap. On a caller-controlled receive (`receiveBatchWith?`), a
first-wake stop or deadline is the same typed outcome consuming no byte, and a stop or deadline
between buffered messages returns the collected prefix and leaves the remainder buffered.

`receiveView?` and `receiveViewWith?` wrap `receive?` and `receiveWith?` through
`MessageView.ofMessage`: a binary payload is a `ByteView` borrowing the message's backing array
without copying, while text and close messages are preserved.

## Byte-stream view

`WebSocketLeanin.Socket` presents the same connection as an ordinary connected byte stream. `over`
builds a view over an existing `Client`, and `Socket.connect` opens a connection and returns a
view directly. `read?` and `readWith?` return the stream's octets in order with message boundaries
invisible; `write` splits a buffer into complete binary data messages of at most
`Config.socketWriteChunkBytes` octets (default `1048576`, zero falling back to
`Socket.writeFrameBytes`; this is a carrier write chunk bound, not a WebSocket frame maximum), and
`flush` performs no native work on an open stream. A peer close is the ordinary end of stream
(`none`), with `peerCloseInfo?` naming the peer's close frame; `close` sends the default `1000`
close frame and releases the carrier. `stream` supplies the `LeanIn.Net.ConnectedStream` record
that `BufReader` and `BufferedWriter` wrap.

The view and the message-level API drain one cursor on the same `Client`, so a message receive
followed by a view read (or the reverse) delivers consecutive, non-duplicated octets; the view
retains only the suffix one read took past its request.

`Socket` has a defaulted public `retained : Option (IO.Ref Http.WebSocket.RetainedBuffer) := none`
field; `Socket.over` initializes it alongside `unread`. `readView?` and `readWithView?` return a
borrowed `ByteView` over the retained-offset state with the same stop, deadline, no-byte, and
no-loss semantics as `read?`/`readWith?`; dropping a view loses no unread bytes. `read?` and
`readWith?` keep their `ByteArray` results and update the `unread` mirror on byte-array reads. After
a view read, the retained ref is authoritative and the public `unread` field may be stale; a socket
literal that omits `retained` falls back to `unread`.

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
`LeanIn.Net.ReadSlot.recv?`, which at the pinned LeanIn v0.34.1 release races its readiness, stop, and optional
deadline watcher handles with `Runtime.Leaf.race` (`LeanIn/Net/Transport.lean`). `docs/interface.md`
describes `Runtime.Leaf.race` as `Task.select` followed by cancellation of every non-winner. A
stop or a spent budget releases the receive admission and leaves the client and carrier usable.

The pinned LeanIn v0.34.1 release documents the heterogeneous-awaitable select idiom as `LeanIn.Runtime.select` over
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

Additive outbound paths share the same serialized write admission: `sendBatch` writes one
coalesced batch, mailbox flushes write bounded batches, and `sendPing` writes through the control
path with priority over unflushed mailbox frames. `Config.writeQueue` configures mailboxes and
batch sends, not existing `sendText`/`sendBinary`; `Config.outboundFragmentBytes` and
`Config.maxOutboundMessageBytes` apply to application sends.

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
source-compatible. A committed close fences every mailbox; an open locally fenced mailbox still
drains its admitted entries on flush.

## Background pump and keepalive

`startPump {cap} (client : Client) (executor : LeanIn.Runtime.Executor cap) (worker : Nat) (config : PumpConfig := {}) : EA Pump` starts one background pump on the client's recorded owner
lane and executor, naming the owner worker. A non-owner lane, a different executor instance, or a
different worker is refused with `.busy` and nothing is spawned, leaving the client unchanged;
zero `capacity` or a `pingPayload` over 125 octets is refused with `.protocol` before spawn.
`PumpConfig` has fields `capacity := 64`, `pingInterval : Option Std.Time.Millisecond.Offset := none`, `pingPayload := "keepalive".toUTF8`, and `maxBatch := 16`; there is no pong-deadline field.
`PumpTerminal` is `.peerClose info`, `.eof`, `.stopped`, or `.failed error`.

`Pump` exposes `maxBatch`, `terminal? : BaseIO (Option PumpTerminal)`, `next?`, `nextBatch?` (an
omitted cap uses `maxBatch`, and an explicit zero returns `#[]`), `stop`, and `close`;
`pumpActive?` reports active ownership. The pump owns read admission while active, so direct
receives, `Socket` reads, and `Client.close` return `.busy`. Its bounded delivery mailbox pauses
reads when full while still answering pings and observing peer close and `Pump.stop`; a receive
deadline sends one keepalive ping with `pingPayload`; `Pump.close` stops the pump before the
ordinary client close, and `Pump.stop` alone writes no close frame and releases nothing.

## Behavior contracts

The W1/W2/W3 WebSocket client surface, its eighteen standalone contracts, and the nats-shape
fixture/bench are recorded in `docs/PERFORMANCE.md` under **Recorded v0.27.0 WebSocket client
surface (LeanIn v0.30.0)**; the fixture is test-only and no NATS protocol policy or server route is
shipped. The final v0.27.0 matched-thread reference instance WebSocket client scenarios and 32-arm
serving rows are recorded in `docs/PERFORMANCE.md` under **Recorded v0.27.0 matched-thread
reference instance (LeanIn v0.34.0)**.

LeanIn `v0.37.0` is the current pin: it carries upstream #337 fail-closed Unix peer credentials
and #338 listener-generic long-lived pinned serve and Unix connection abstraction, with additive
public API and no production Lean source adaptation; this package's read and write behavior is
unchanged, and `sc_tls` stays at `v0.9.0` (`d6496a88f9a08288b9fb418a40144095175deb86`). The
`v0.36.0` release carried upstream #334 `Pinned.local`/`Pinned.withLocal` for
ambient `Task.Local` in Pinned computations (additive; no existing Pinned signatures or public API
change), on top of #327/#328 `Task.Local`/`TraceContext`, #329 metered lifecycle counters, #319
bounded owner-wait Stage 0 and carried #332 (IoSource cross-carrier wake), plus #325, which places
`LeanIn.Runtime.Pinned.spawn`'s child first step on the owner pinned lane, and removes the three
local spawn-start workaround helpers from `packages/http-server-leanin/HttpServerLeanin/WebSocket.lean`,
`Server.lean` and `H2.lean`; its pin, adoption and observed results remain recorded in
`docs/PERFORMANCE.md` under **Recorded LeanIn v0.36.0 pin adoption and runtime verification**.
The v0.37.0 pin, adoption and observed results are recorded in `docs/PERFORMANCE.md` under
**Recorded LeanIn v0.37.0 pin adoption and runtime verification**.

Eighteen standalone contracts under `check/` pin the package's behavior:
`CloseAdmissionContract`, `CloseTimeoutContract`, `CloseWhileReadContract`,
`ConcurrentWritersContract`, `SocketCloseCodeContract`, `SocketConnectContract`,
`SocketDeferredPongContract`, `SocketEmptyMessageContract`, `SocketEofNoCloseContract`,
`SocketMixedUseContract`, `SocketParkedCloseContract`, `SocketStreamRecvContract`,
`SocketWriteAfterPeerCloseContract`, `StreamErrorMappingContract`, `SendQueueViewContract`,
`ClientReceiveConfigContract`, `SendMailboxContract`, and `PumpContract`.

`SendQueueViewContract` is pure and takes no argument; from the repository root it runs after
`lake build Http` with `lake env lean --run packages/websocket-leanin/check/SendQueueViewContract.lean`.
The other seventeen run from the package directory after `lake build WebSocketLeanin` in the
focused form:

```
nix develop "path:$PWD" -c bash -c 'cd packages/websocket-leanin && lake build WebSocketLeanin && timeout --kill-after=1s 10s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/CloseTimeoutContract.lean'
```

`ConcurrentWritersContract` takes the path of a compiled `check/fixtures/concurrent-peer.c` as its
final argument, and `SocketConnectContract` takes the compiled loopback peer path;
`ClientReceiveConfigContract`, `SendMailboxContract`, and `PumpContract` take no argument. The
contract files' headers carry the compile and run details.

The `wss` TLS server-name override contract is `websocket-leanin-tls-server-name-contract`
(`check/TlsServerNameWssContract.lean`, root module `TlsServerNameWssContract`,
`srcDir := "check"`; loopback peer `check/TlsServerNameWssPeer.c`) and runs from the package
directory as its own `lake_exe` linking `-luv -lssl -lcrypto`. It requires
`WEBSOCKET_LEANIN_TLS_SERVER_NAME_PEER` and `WEBSOCKET_LEANIN_TLS_SERVER_NAME_CERTS`; the
certificate material is generated at run time with `openssl` in a temporary directory outside the
repository (a CA and a server leaf with `SAN DNS:service.example.test,DNS:localhost`), and the peer
binds only `127.0.0.1`. Its four rows are `wss-override-upgrade-and-echo`,
`wss-no-override-hostname-mismatch`, `wss-wrong-override-hostname-mismatch` and
`wss-invalid-override-setup`; they assert typed `WebSocketLeanin.Error` success and refusals,
the Upgrade `Host: 127.0.0.1:<port>` header, echo round-trip, resolver lookups only for
`127.0.0.1`, and zero resolver calls and accepted sockets for invalid overrides. Each row prints
`PASS <id>` or `FAIL <id>: detail` and the executable exits nonzero on failure:

```bash
nix develop "path:$PWD" -c timeout --kill-after=1s 180s bash -c '
  set -e
  cd packages/websocket-leanin
  artifacts=$(mktemp -d /tmp/websocket-leanin-tls-server-name.XXXXXX)
  trap "rm -rf \"$artifacts\"" EXIT
  mkdir -p "$artifacts/certificates"; certs="$artifacts/certificates"
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/ca.key" -out "$certs/ca.crt" -days 2 -subj "/CN=websocket-leanin tls server-name CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
  openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/server.key" -out "$certs/server.csr" -subj "/CN=service.example.test"
  printf "subjectAltName=DNS:service.example.test,DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n" > "$certs/server.ext"
  openssl x509 -req -in "$certs/server.csr" -CA "$certs/ca.crt" -CAkey "$certs/ca.key" -CAcreateserial -out "$certs/server.crt" -days 2 -sha256 -extfile "$certs/server.ext"
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/tls-server-name-wss-peer" check/TlsServerNameWssPeer.c -lssl -lcrypto
  lake build websocket-leanin-tls-server-name-contract
  WEBSOCKET_LEANIN_TLS_SERVER_NAME_PEER="$artifacts/tls-server-name-wss-peer" WEBSOCKET_LEANIN_TLS_SERVER_NAME_CERTS="$artifacts/certificates" lake exe websocket-leanin-tls-server-name-contract
'
```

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
`TransportLeanin.Error` cause (deadline, cancellation, receive failure, TLS refusal such as
`.tlsFailed .setup` for an invalid `tlsServerName` before any socket or `.tlsFailed .hostnameMismatch`
for a wrong override, or no override against a certificate that does not name the URL host),
`.protocol`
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

Additive outbound `.messageLimit` refusals before encoding or writing are nonterminal;
`sendPing` payloads over 125 octets and `startPump` invalid capacity/payload are nonterminal
`.protocol` refusals; while a pump is active, direct receives, `Socket` reads, and `Client.close`
return `.busy`.
