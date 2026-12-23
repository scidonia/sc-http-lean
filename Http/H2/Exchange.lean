/-
  The public values of the HTTP/2 exchange and the protocols it reports.

  `TransportError`, `ProtocolError`, `ExchangeError` and `Result` are pure values shared by the
  one-shot route and the connection-level multiplexer route. The pure one-shot machine lives in
  `Http.H2.Stream` and the pure connection core in `Http.H2.Multiplexer`; the caller's byte-level
  `Carrier`, its IO helpers, and the loops that drive a connection over it live in `Http.H2Driver`.

  `Result` keeps the trailing header block as `trailers`; `Http.Response.trailers` is a
  defaulted field that remains empty on routes which do not assemble it. The one-shot exchange
  reads the response to `END_STREAM` on stream 1; it sends no
  `WINDOW_UPDATE` and makes no multiplexing or general flow-control promise. The connection-level
  multiplexer route is `Http.H2.Multiplexer`, which shares these result values.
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

/-- A peer's HTTP/2 protocol refusal on a driven stream or connection. Each variant is a distinct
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

/-- Why an HTTP/2 exchange did not return a response, or a multiplexed submission was refused.
The three peer families stay distinct: `protocol` is the peer's HTTP/2 behavior, `hpack` is its
compressed header block, and `transport` is the connection the caller supplied.
`unsupportedRequest` is the caller's request, refused before anything is written. -/
inductive ExchangeError where
  /-- The caller's carrier could not carry the exchange. -/
  | transport (error : TransportError)
  /-- The peer's HTTP/2 behavior was unacceptable. -/
  | protocol (error : ProtocolError)
  /-- The peer's header block is not readable HPACK. -/
  | hpack (error : Codec.Hpack.HpackError)
  /-- This route cannot send the caller's request, for the stated reason. -/
  | unsupportedRequest (detail : String)
  deriving Repr, BEq

/-- A completed response. `trailers` holds the trailing HEADERS block's regular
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
