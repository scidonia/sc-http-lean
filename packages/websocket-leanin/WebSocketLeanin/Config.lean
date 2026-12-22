/-
  What one WebSocket client is told about its HTTP carrier and its message bounds.

  The HTTP carrier is the `TransportLeanin` configuration: its engine limits, TLS trust anchor,
  ALPN offer, connect timeout, and TLS read geometry. Certificate verification is not
  configurable here either; a `wss` exchange verifies the chain and the peer name through the
  shared session.
-/
import TransportLeanin.Config

namespace WebSocketLeanin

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

end WebSocketLeanin
