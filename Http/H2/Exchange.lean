/-
  The public values of the one-stream HTTP/2 exchange.

  A caller hands `Carrier` two effects over a connection it already owns and has already
  established: write these octets, and read at most this many octets. Nothing here opens a
  socket, negotiates TLS or ALPN, or owns a runtime, so the same exchange carries an h2c
  connection and an `https` connection whose `h2` protocol the caller negotiated. The request's
  `:scheme` is the request URL's scheme, unchanged; this module never infers a transport choice
  from it.

  `Carrier.read` returns at most the requested count. Returning fewer octets is ordinary, and a
  carrier that has received more from its transport keeps the remainder for the next call. An
  empty array before the exchange has reached its end is a closed connection, which the exchange
  reports as `TransportError.closed`; the carrier owns the connection's lifetime, so a caller
  closes it after `exchange` returns either outcome.

  `Result` keeps the trailing header block as `trailers`, because `Http.Response` has no trailer
  field. The one-shot exchange reads the response to `END_STREAM` on stream 1; it sends no
  `WINDOW_UPDATE` and makes no multiplexing or general flow-control promise. The connection-level
  multiplexer route is `Http.H2.Multiplexer`, which shares these carrier and result values.
-/
import Http.H2.Codec
import Http.Value

namespace Http.H2

/-- Why the caller's carrier could not move the exchange's bytes. A carrier reports its own
failure through this vocabulary, so a transport refusal stays distinguishable from a peer's
protocol or compression refusal all the way to the caller. -/
inductive TransportError where
  /-- The carrier could not write every octet it was given. -/
  | writeFailed (detail : String)
  /-- The carrier could not produce the requested octets. -/
  | readFailed (detail : String)
  /-- The connection ended before the exchange did. -/
  | closed
  deriving Repr, BEq, DecidableEq

/-- The caller's byte carrier: an already-established connection this exchange may use, and
nothing else. `write` must write every octet of its argument or report `writeFailed`. `read n`
returns at most `n` octets; fewer is ordinary, and the next call continues where it stopped. An
empty result means the connection closed. -/
structure Carrier where
  /-- Write every octet of `bytes`, or report why not. -/
  write : ByteArray → IO (Except TransportError Unit)
  /-- Read at most `count` octets, or report why not. -/
  read : Nat → IO (Except TransportError ByteArray)

/-- A peer's HTTP/2 protocol refusal on the one driven stream. Each variant is a distinct
refusal, so a caller can tell a malformed frame from a SETTINGS violation, a reset, a GOAWAY, or
an unexpected frame without inspecting text. -/
inductive ProtocolError where
  /-- The frame codec refused the frame's structure: its length, padding, priority field,
  stream identifier, or SETTINGS payload shape. -/
  | malformedFrame (error : Codec.FrameError)
  /-- A SETTINGS parameter was outside the range RFC 9113 §6.5.2 defines. -/
  | malformedSettings (error : Codec.Settings.SettingsError)
  /-- The server's first frame was a SETTINGS acknowledgement rather than its own SETTINGS. -/
  | unexpectedSettingsAck
  /-- The server sent a SETTINGS parameter a server must not send (RFC 9113 §6.5.2). -/
  | forbiddenSetting (id : Codec.Settings.SettingId) (value : UInt32)
  /-- A frame the one-stream exchange cannot accept, or one for a stream it does not drive. -/
  | unexpectedFrame (frameType : Codec.FrameType) (streamId : UInt32)
  /-- A CONTINUATION arrived while no header block was open. -/
  | unexpectedContinuation (streamId : UInt32)
  /-- The response header block carried no `:status`. -/
  | missingStatus
  /-- The `:status` value was not a three-digit decimal status code. -/
  | invalidStatus (value : String)
  /-- A decoded field name or value could not form an `Http.Header`. -/
  | invalidHeader (error : Http.HeaderError)
  /-- A field block carried a pseudo-header field this response may not carry. -/
  | invalidPseudoField (name : String)
  /-- A fixed-size frame payload had the wrong length. -/
  | invalidFramePayload (frameType : Codec.FrameType) (length : Nat)
  /-- A trailing HEADERS block did not carry `END_STREAM`. -/
  | trailersWithoutEndStream
  /-- The peer's flow-control accounting was invalid: a zero `WINDOW_UPDATE` increment or a
  window that overflowed the protocol's 31-bit limit. -/
  | flowControl (detail : String)
  /-- The exchange read more frames than it is willing to read for one response. -/
  | tooManyFrames (limit : Nat)
  /-- The peer reset stream 1 with this error code (RFC 9113 §7). -/
  | reset (errorCode : UInt32)
  /-- The peer sent GOAWAY with this error code and last-stream identifier. GOAWAY's debug data
  is not retained: `ByteArray` has no `Repr` in this toolchain, so keeping it would make the
  refusal unprintable in a suite diagnostic. -/
  | goAway (errorCode : UInt32) (lastStreamId : UInt32)
  deriving Repr, BEq

/-- Why the one-stream exchange did not return a response. The three peer families stay
distinct: `protocol` is the peer's HTTP/2 behavior, `hpack` is its compressed header block, and
`transport` is the connection the caller supplied. `unsupportedRequest` is the caller's request,
refused before anything is written. -/
inductive ExchangeError where
  /-- The caller's carrier could not carry the exchange. -/
  | transport (error : TransportError)
  /-- The peer's HTTP/2 behavior was unacceptable. -/
  | protocol (error : ProtocolError)
  /-- The peer's header block is not readable HPACK. -/
  | hpack (error : Codec.Hpack.HpackError)
  /-- This one-stream route cannot send the caller's request, for the stated reason. -/
  | unsupportedRequest (detail : String)
  deriving Repr, BEq

/-- A completed one-stream response. `trailers` holds the trailing HEADERS block's regular
fields, in the order the peer sent them; it is empty when the response carried no trailers.
Header names and values are `Http.Header`'s one-character-per-octet carriers, so a raw obs-text
field octet is preserved as that octet rather than decoded as UTF-8. -/
structure Result where
  /-- The response's `:status`. -/
  status : Http.Status
  /-- The response HEADERS block's regular fields, in wire order. -/
  headers : Array Http.Header := #[]
  /-- The concatenated DATA payloads, in frame order. -/
  body : ByteArray := .empty
  /-- The trailing HEADERS block's regular fields, in wire order. -/
  trailers : Array Http.Header := #[]

end Http.H2
