/-
  What one WebSocket client is told about its HTTP carrier and its message bounds.

  The HTTP carrier is the `TransportLeanin` configuration: its engine limits, TLS trust anchor,
  ALPN offer, connect timeout, and TLS read geometry. Certificate verification is not
  configurable here either; a `wss` exchange verifies the chain and the peer name through the
  shared session.
-/
import TransportLeanin.Config
import Http.WebSocket.SendQueue

namespace WebSocketLeanin

/-- The outbound queue configuration type, re-exported from the shared pure WebSocket core. -/
abbrev SendQueueConfig := Http.WebSocket.SendQueueConfig

/-- The outbound application message kind, re-exported from the shared pure WebSocket core. -/
abbrev OutboundKind := Http.WebSocket.OutboundKind

/-- One outbound application message: exactly one WebSocket message/frame sequence. -/
abbrev OutboundMessage := Http.WebSocket.OutboundMessage

/-- The outcome of an application enqueue attempt, re-exported from the shared pure core. -/
abbrev EnqueueOutcome := Http.WebSocket.EnqueueOutcome

/-- The carrier configuration and the bound on one message. The embedded `TransportLeanin.Config`
carries a function-valued `resolver` field, so `Config` carries no derived `Repr` or `BEq`
instance. -/
structure Config where
  /-- The HTTP carrier's bounds and TLS inputs. -/
  transport : TransportLeanin.Config := {}
  /-- The largest reassembled data message this client accepts. A frame that announces more than
  this, and a fragmented message whose fragments together exceed it, are refused with
  `Error.messageLimit` before the bytes are retained. -/
  maxMessageBytes : Nat := 1048576
  /-- The most data fragments one fragmented message may carry, counting the initial non-final
  frame and every continuation frame, including an empty one. An empty continuation costs no
  payload octet, so `maxMessageBytes` alone cannot bound the number of frames a peer can make this
  client process; the fragment past this count is refused with `Error.fragmentLimit` before it is
  retained. -/
  maxMessageFragments : Nat := 65536
  /-- The subprotocol to offer, when the caller wants one. The peer must echo it exactly. -/
  subprotocol : Option String := none
  /-- The total close-handshake wait budget, measured once when `Client.close` starts on the
  carrier's captured clock. It covers awaiting the peer's answering close frame and the pong and
  read processing done while waiting: an expired budget is the typed transport deadline and
  releases the carrier. `none` preserves the unbounded wait. The close-frame write itself is not
  cancelable. -/
  closeTimeout : Option Std.Time.Millisecond.Offset := none
  /-- The bounds and coalescing policy for the outbound queue used by the additive batch and
  mailbox send paths. The existing `sendText`/`sendBinary` sends are unaffected by this field. -/
  writeQueue : SendQueueConfig := {}
  /-- The largest payload octets one outbound application fragment carries in `sendText` and
  `sendBinary`. Zero keeps the existing single-frame message; a positive bound splits a larger
  message into RFC 6455 continuation frames of at most this many payload octets. -/
  outboundFragmentBytes : Nat := 0
  /-- The largest application message payload `sendText` and `sendBinary` accept, in payload
  octets (UTF-8 bytes for text, raw bytes for binary). `none` keeps the existing unbounded
  outbound behavior; `some bound` refuses a larger message with the typed `Error.messageLimit
  bound` before encoding or writing, leaving the client usable. -/
  maxOutboundMessageBytes : Option Nat := none
  /-- The largest chunk `Socket.write` sends in one complete binary data message. The default
  preserves the existing 1 MiB split; a non-default value changes the view's carrier write chunk
  bound. Zero falls back to the 1 MiB default. -/
  socketWriteChunkBytes : Nat := 1048576

end WebSocketLeanin
