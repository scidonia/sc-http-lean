/-
# `WebSocketStd`

An RFC 6455 client over the `TransportStd` HTTP carrier. This client owns the connection the
LeanIn client is handed: it resolves and connects through the transport, establishes a
verified `wss` TLS session when the URL names one, writes the upgrade request, and accepts only a
validated `101` — HTTP/1.1, exactly one `Upgrade: websocket`, exactly one `Connection` field with
the `Upgrade` token, and exactly one `Sec-WebSocket-Accept` equal to the value derived from the
request's key, with any selected subprotocol echoed exactly. `Exchange.takeover?` then transfers
the still-open carrier with the bytes already read after the response head.

`ws` maps to the transport's `http` and `wss` to its verified `https`. Certificate verification is
the transport's and is not configurable here: the platform trust store plus an optional caller CA
file, always with hostname verification. A failed connect reports the phase that failed: `.setup`
covers URL and upgrade-request validation plus the carrier's name resolution and TCP connect,
`.tlsHandshake` covers TLS session creation and handshake failures for `wss`, and `.httpUpgrade`
covers every failure after the transport connection succeeds, including the upgrade request, the
response read and validation, and the takeover. The failure's `cause` keeps the original `Error`
with its own variant and rendering, so the phase prefix is the only new part of the report.

Every frame after the handoff travels through the `Takeover`. A text or binary send is one masked
frame; a receive decodes server frames, answers a ping with a pong, reassembles a fragmented
message under the configured byte and fragment-count bounds — both judged from each frame's header
before its payload is awaited — validates UTF-8 over the joined text, and surfaces the peer's close
as a `.close` message. A clean carrier end before a close is `receive?`'s `.ok none`; an end inside
a frame or message is a typed carrier receive failure. One receive may be in flight at a time; a
second is `.busy` and leaves the carrier to the first.

The connection is this client's and is never pooled. Reads after the takeover are bounded by
`Config.readDeadline` and cancelled by `Config.transport.cancel`. `Std.Async` offers no eager close
for a client socket, so the carrier's close is the TLS `close_notify` and the socket's write-half
shutdown; the handle itself is only eligible for finalization, not reclaimed by a call.
-/
import WebSocketStd.Config
import WebSocketStd.Error
import WebSocketStd.Client
