/-
  What one WebSocket client is told about its HTTP carrier, its message bounds and its reads.

  The HTTP carrier is the `transport-std` configuration: its engine limits, read geometry, setup
  timeout, exchange deadline, cancellation handle, and TLS trust. That configuration's deadline
  bounds the connect and the upgrade exchange, and does not survive the takeover. TLS behavior is
  the carrier's: a `wss` exchange verifies the peer's chain and hostname through the shared
  session, with the platform trust store, an optional caller CA file, and an optional
  `transport.tlsServerName` override for SNI and name verification, and verification cannot be
  turned off here.
-/
import Std.Time
import TransportStd

namespace WebSocketStd

/-- The carrier configuration, the bound on one message, the bound on each post-upgrade read, and
  the total budget for the close handshake.

  No `Repr` or `BEq` instance: `transport.cancel` is a live runtime handle, so a structural
  comparison of two configurations would compare identities rather than parameters. -/
structure Config where
  /-- The HTTP carrier's bounds, setup timeout, exchange deadline, cancellation and TLS trust. -/
  transport : TransportStd.Config := {}
  /-- The largest reassembled data message this client accepts. A frame that announces more than
  this, and a fragmented message whose fragments together exceed it, are refused with
  `Error.messageLimit` from the frame header, before the bytes are retained. -/
  maxMessageBytes : Nat := 1048576
  /-- The most data fragments one fragmented message may carry, counting the initial non-final
  frame and every continuation frame, including an empty one. An empty continuation costs no
  payload octet, so `maxMessageBytes` alone cannot bound the number of frames a peer can make this
  client process; the fragment past this count is refused with `Error.fragmentLimit` before it is
  retained. -/
  maxMessageFragments : Nat := 65536
  /-- The subprotocol to offer, when the caller wants one. The peer must echo it exactly. -/
  subprotocol : Option String := none
  /-- The relative bound on each carrier read after the takeover, measured from the moment that
  read starts. It bounds a receive and the wait for the peer's answering close; an expired bound
  is the carrier's typed `Error.deadlineExpired`. The upgrade exchange itself is bounded by
  `transport.deadline` instead, because this bound starts only once a read is parked. `none`
  waits with no bound, as the LeanIn client's default controls do. -/
  readDeadline : Option Std.Time.Millisecond.Offset := none
  /-- The total budget for the close handshake, measured once when `close` starts the handshake.
  It covers this side's close frame, every pong written while awaiting the peer's answering close,
  and every carrier read during that wait, including a read taken after a ping was answered or a
  pong consumed; none of those restarts it. `readDeadline` still bounds each individual read, and
  the shorter of the two bounds a read; it does not bound a write. An expired budget is the
  carrier's typed `Error.deadlineExpired`. A native write cannot be interrupted: when a close or
  pong write outlasts the budget, the deadline is returned while that write may continue in the
  background, and the carrier's socket and TLS session stay retained until it finishes. The final
  teardown is bounded by the same instant and is treated the same way: a teardown that outlasts
  the budget may continue after the deadline is returned and retains the carrier's socket and TLS
  session until it finishes. The deadline result therefore does not mean the carrier was released
  or the write or teardown was cancelled. `none` waits with no total bound. -/
  closeTimeout : Option Std.Time.Millisecond.Offset := some 5000

end WebSocketStd
