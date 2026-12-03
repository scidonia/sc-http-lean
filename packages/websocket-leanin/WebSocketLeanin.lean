/-
# `WebSocketLeanin`

An RFC 6455 client over the `TransportLeanin` HTTP carrier. `connect` sends a GET whose request
head the transport renders with the generated `Connection: Upgrade` field and whose `Upgrade:
websocket`, `Sec-WebSocket-Key`, and `Sec-WebSocket-Version` fields name the handshake. Only a
validated `101` is accepted, and its still-open carrier is transferred through
`TransportLeanin.Stream.takeover?`; every frame after that travels through the `Takeover`, with the
bytes the transport had already read after the response head as the first frame input.

`ws` maps to the carrier's `http` and `wss` to its verified `https`: this package opens no socket
and drives no TLS session of its own. A text or binary send is one masked frame. A receive reads
server frames, answers a ping with a pong, and reassembles a fragmented message under the
configured bound, validating UTF-8 over the assembled text. A close frame is answered and the
carrier is released; a protocol, bound, or transport failure is typed and also releases it. A
second concurrent receive is the local, nonterminal `.busy` refusal: the first receive continues
and the carrier stays open.

The runtime seams are the caller's `TransportLeanin.Controls`: every carrier read is attributed to
the caller's hooks and clock, a set stop token stops it as a cancellation, and the relative read
bound is the carrier read's own. The client holds no separate timer or clock.
-/
import WebSocketLeanin.Config
import WebSocketLeanin.Error
import WebSocketLeanin.Client
