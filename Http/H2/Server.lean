/-
  The pure HTTP/2 server connection core.

  This module owns the server side of one HTTP/2 connection as a pure value and a deterministic
  transition. `State` holds the connection's protocol state, `Event` is one input the driver
  feeds it, `step` applies the event and returns the next state together with the ordered
  `Action`s the driver performs, and `failAll` is the connection-level failure transition. Like
  `Http.H2.Multiplexer`, nothing here performs IO, owns a lock, reads or writes a carrier, or
  spawns a task; the caller's carrier and runtime topology live outside this module.

  The server's handshake is decided separately from the connection state. The client sends the
  24-octet connection preface followed by an initial SETTINGS frame; `validateClientPreface`
  checks the preface octets, `validateInitialSettings` refuses a non-SETTINGS frame and a SETTINGS
  acknowledgement and returns the peer's limits, and `handshakeAnswer` constructs the server's
  answer: its own SETTINGS followed by the acknowledgement of the client's SETTINGS. The server's
  advertised SETTINGS are `MAX_FRAME_SIZE`, `INITIAL_WINDOW_SIZE`, and `MAX_CONCURRENT_STREAMS`
  when configured; `ENABLE_PUSH` is never sent, because RFC 9113 §6.5.2 forbids a server from
  sending it. `acceptClientHandshake` runs the client checks and builds the answer in one step.

  Inbound request streams are framed from HEADERS and CONTINUATION. A fragmented header block is
  assembled under the connection-wide HPACK dynamic table and decoded once when its final
  CONTINUATION arrives; while a block is open, only a CONTINUATION for that stream may arrive
  (RFC 9113 §6.2). The block's accumulated payload octets are bounded by `maxHeaderListSize` at
  assembly: a HEADERS or CONTINUATION fragment that would carry the block past the decoded
  header-list cap is refused as `HpackError.headerListTooLarge` before the block is joined or
  decoded, with `maxHeaderBlockFrames` as the secondary structural bound on the fragment count. A
  request head maps `:method`, `:scheme`, `:authority`, and `:path` to
  `RequestHead` and keeps the regular fields as `Http.Header` in wire order. Pseudo-header fields
  must precede regular fields and may not repeat; a CONNECT request (RFC 9113 §8.5) requires
  `:method` and `:authority` and forbids `:scheme` and `:path`, while every other request requires
  all four. Regular field names must be lowercase tokens, the connection-specific fields RFC 9113
  §8.2.2 forbids are refused, and `te` may carry only `trailers`. A malformed or invalid block is
  a connection-level refusal (RFC 9113 §8.1 and §8.2): HPACK errors keep the `HpackError` type and
  an invalid field keeps `ProtocolError.invalidHeader`; the request-head rules this core states
  return `RequestHeadError`. A second header block on an active stream is the trailers block: it
  must carry `END_STREAM` and contain no pseudo-header field.

  Receive-side flow control charges each DATA frame's full wire payload, including padding, to the
  connection and stream receive windows before the padding is stripped; a frame above either
  window is a connection-level `ProtocolError.flowControl` refusal. A DATA frame's application
  octets are delivered as one body piece carrying the stream's cumulative offset, so a consumer
  can assert contiguity of the body pieces. Credit is withheld until the handler consumes the
  bytes: `step` on a DATA frame records the charged wire credit and the delivered application
  octets in the stream's pending state and returns no `WINDOW_UPDATE` for nonempty body data;
  `Event.bodyConsumed` tells the core how many delivered octets the handler has consumed, and
  only that event releases the stream and connection `WINDOW_UPDATE` credit. A stream's credit is
  returned for consumed application octets plus the frame padding once its pending body is
  consumed, and connection credit for a retired stream's withheld octets is returned when the
  stream is removed so the connection window cannot leak.

  Response sending encodes the response head from `:status` and the regular fields, omits
  connection-specific fields and lowercases names, and splits a header block past the peer's
  `SETTINGS_MAX_FRAME_SIZE` into HEADERS plus CONTINUATION frames. Response DATA is framed under
  the peer's `INITIAL_WINDOW_SIZE`-seeded stream send window and the connection send window, capped
  by the peer's `MAX_FRAME_SIZE`; bytes beyond available credit stay buffered until a later
  `WINDOW_UPDATE` or SETTINGS change grants credit, and `END_STREAM` is placed on the final DATA
  frame (or an empty DATA frame for a body that ends with no further bytes). A response that ends
  with trailing headers instead frames its body DATA without `END_STREAM` and emits a trailing
  HEADERS block carrying `END_STREAM` once every buffered body octet has drained under the stream
  and connection send windows, split into HEADERS plus CONTINUATION frames past the peer's
  `SETTINGS_MAX_FRAME_SIZE`, with the regular trailer fields lowercased and no pseudo-header or
  connection-specific field. Response trailers are accepted only after the response head and
  before local close or a final body chunk; a pseudo-header field, a connection-specific field,
  trailers before the response head, trailers after local close or a final piece, and a duplicate
  trailers block are refused as a local `.invalidEvent`. The buffered unsent
  response body of one stream is bounded by `maxResponsePendingBytes`: a response chunk whose
  addition would leave that stream's pending octets above the bound is refused as a local
  `.invalidEvent`, while a chunk that leaves it at or below the bound is accepted. `State` exposes
  `responsePendingBytes` and `responseCredit` so a driver can grant bounded response credit and
  wait for send-window or buffering drain to release it. A peer `WINDOW_UPDATE`
  credits the connection or one stream, and a SETTINGS `INITIAL_WINDOW_SIZE` change adjusts every
  active stream's send window by the difference; a delta that would take an active stream's send
  window above 2^31 - 1 is the same connection-level `ProtocolError.flowControl` refusal the
  client multiplexer applies, and the changed setting is not committed.

  Control frames follow RFC 9113: a PING without `ACK` returns a PING acknowledgement action; a
  SETTINGS frame without `ACK` is acknowledged and updates the peer's limits; a SETTINGS
  acknowledgement records that the server's SETTINGS was acknowledged; an incoming RST_STREAM
  retires that stream alone and publishes its reset outcome; a stream `WINDOW_UPDATE` with a zero
  increment or an overflow resets that stream; GOAWAY is a connection-level refusal the driver
  turns into `failAll`. `failAll` marks the connection closed, clears the active streams, and
  returns every active stream's terminal outcome exactly once, so a closed carrier or a
  connection-level error publishes one outcome per active stream and no second outcome for a
  stream already retired. A stream's own terminal outcome is `.ok ()` when both sides have closed
  and `.error` with the typed `ServerError` when it was reset or the connection failed.
-/
import Http.H2.Connection
import Http.H2.Exchange
import Http.H2.Stream
import Http.H2.Codec.Bytes.Octets
import Std.Data.TreeMap.Basic
import Std.Data.TreeMap.AdditionalOperations

namespace Http.H2
namespace Server

/-- Why a request header block is not an acceptable HTTP/2 request head. Each variant is a distinct
RFC 9113 §8.3 or §8.2 rule; an unreadable HPACK block stays `HpackError`, and a field whose name or
value cannot form an `Http.Header` stays `ProtocolError.invalidHeader`. -/
inductive RequestHeadError where
  /-- A required pseudo-header field is absent. -/
  | missingPseudo (name : String)
  /-- A pseudo-header field appeared more than once. -/
  | duplicatePseudo (name : String)
  /-- A pseudo-header field followed a regular field. -/
  | pseudoAfterRegular (name : String)
  /-- The request carried a pseudo-header field HTTP/2 does not define for requests. -/
  | unknownPseudo (name : String)
  /-- A CONNECT request carried `:scheme` or `:path`, which RFC 9113 §8.5 requires it to omit. -/
  | forbiddenPseudo (name : String)
  /-- A present pseudo-header field carried an empty value. -/
  | emptyPseudo (name : String)
  /-- The `:method` value is not a token or spells an invalid method. -/
  | invalidMethod (text : String)
  /-- The `:scheme` value is not a nonempty RFC 3986 scheme. -/
  | invalidScheme (text : String)
  /-- The `:authority` value is empty or carries a byte outside visible ASCII. -/
  | invalidAuthority (text : String)
  /-- The `:path` value is empty, is not a slash-led target, or uses `*` for a non-OPTIONS request
  or carries a byte outside visible ASCII. -/
  | invalidPath (text : String)
  /-- A regular field name carried an uppercase letter; RFC 9113 §8.2 requires lowercase. -/
  | uppercaseFieldName (name : String)
  /-- The request carried a connection-specific field RFC 9113 §8.2.2 forbids. -/
  | connectionSpecificHeader (name : String)
  /-- The `te` field carried a value other than `trailers`. -/
  | teNotTrailers (value : String)
  deriving Repr, BEq, DecidableEq

/-- Why a server-side operation was refused. The three peer families keep their identity from the
client core: `protocol` is the peer's HTTP/2 behavior, `hpack` is its compressed header block, and
`transport` is the connection the caller supplied. `requestHead` is an invalid request header
block, `prefaceMismatch` is a wrong client connection preface, and `invalidEvent` is a local
driver event that violates the core's event contract. -/
inductive ServerError where
  /-- The caller's connection could not carry the bytes. -/
  | transport (error : TransportError)
  /-- The peer's HTTP/2 behavior was unacceptable. -/
  | protocol (error : ProtocolError)
  /-- The peer's header block is not readable HPACK. -/
  | hpack (error : Codec.Hpack.HpackError)
  /-- The client connection preface was not the 24-octet RFC 9113 §3.4 preface. -/
  | prefaceMismatch
  /-- The peer's request head violates an RFC 9113 §8.2 or §8.3 rule. -/
  | requestHead (error : RequestHeadError)
  /-- A local driver event was inconsistent with the state the core exposes. -/
  | invalidEvent (detail : String)
  deriving Repr, BEq

/-- A decoded HTTP/2 request head. The four pseudo-header fields are mapped to their RFC 9113 §8.3
values; `headers` holds the regular fields in wire order with their octets preserved as
one-character-per-octet `Http.Header` carriers. A CONNECT request has empty `scheme` and `path`,
as RFC 9113 §8.5 requires those fields to be omitted. -/
structure RequestHead where
  /-- The `:method` field. -/
  method : Http.Method
  /-- The `:scheme` field; empty for CONNECT. -/
  scheme : String
  /-- The `:authority` field. -/
  authority : String
  /-- The `:path` field, path and query; empty for CONNECT. -/
  path : String
  /-- The regular fields, in wire order, excluding connection-specific fields. -/
  headers : Array Http.Header := #[]
  deriving Repr, BEq

/-- The limits the client's initial SETTINGS frame names. `maxFrameSize` bounds the frames the
server sends, `initialWindowSize` seeds every stream's response DATA window, and
`maxConcurrentStreams` is the client's limit on server-initiated streams (this server opens none).
An omitted parameter keeps its protocol default. -/
structure ClientSettings where
  /-- The peer's `SETTINGS_MAX_FRAME_SIZE`. -/
  maxFrameSize : Nat := Codec.defaultMaxFrameSize
  /-- The peer's `SETTINGS_INITIAL_WINDOW_SIZE`. -/
  initialWindowSize : Nat := defaultInitialWindowSize
  /-- The peer's `SETTINGS_MAX_CONCURRENT_STREAMS`, or `none` when it names no limit. -/
  maxConcurrentStreams : Option Nat := none
  deriving Repr, BEq

/-- The SETTINGS parameters the server advertises: `MAX_FRAME_SIZE`, `INITIAL_WINDOW_SIZE`, and
`MAX_CONCURRENT_STREAMS` when the server configures one. `ENABLE_PUSH` is never advertised, because
RFC 9113 §6.5.2 forbids a server from sending it. -/
def advertisedSettings (server : ServerSettings) : Array Codec.Settings.Setting :=
  #[{ id := .maxFrameSize, value := UInt32.ofNat server.maxFrameSize },
    { id := .initialWindowSize, value := UInt32.ofNat server.initialWindowSize }]
    ++ (match server.maxConcurrentStreams with
        | some limit => #[{ id := .maxConcurrentStreams, value := UInt32.ofNat limit }]
        | none => #[])

/-- The server's SETTINGS frame for `server`, refused when one of its advertised values is outside
the range RFC 9113 §6.5.2 admits. -/
def serverSettingsFrame (server : ServerSettings) : Except ServerError Codec.Frame :=
  match Codec.Settings.frame (advertisedSettings server) with
  | .error error => .error (.protocol (.malformedSettings error))
  | .ok frame => .ok frame

/-- The frames the server writes to answer a valid client handshake: its own SETTINGS frame first,
then the acknowledgement of the client's initial SETTINGS (RFC 9113 §3.5). -/
def handshakeAnswer (server : ServerSettings) : Except ServerError (Array Codec.Frame) := do
  let frame ← serverSettingsFrame server
  pure #[frame, Codec.Settings.ackFrame]

/-- Check the client connection preface against the 24 octets RFC 9113 §3.4 specifies. -/
def validateClientPreface (bytes : ByteArray) : Except ServerError Unit :=
  if bytes == connectionPreface then pure () else throw .prefaceMismatch

/-- Validate the client's initial SETTINGS frame and read the peer's limits. A frame that is not a
SETTINGS frame, a SETTINGS acknowledgement, an out-of-range parameter and a malformed payload are
each refused with the matching typed `ProtocolError`. Order and stream identifier are checked from
the frame itself, because RFC 9113 §6.5 puts SETTINGS on stream 0. -/
def validateInitialSettings (frame : Codec.Frame) :
    Except ServerError ClientSettings := do
  if frame.frameType != .settings then
    throw (.protocol (.unexpectedFrame frame.frameType frame.streamId))
  else if frame.streamId != 0 then
    throw (.protocol (.malformedFrame (.invalidStreamId .settings frame.streamId)))
  else if Codec.Flags.has frame.flags Codec.Flags.ack then
    throw (.protocol .unexpectedSettingsAck)
  else
    match Codec.Settings.decode frame with
    | .error error => throw (.protocol (.malformedSettings error))
    | .ok settings =>
      pure
        { maxFrameSize := maxFrameSizeOf settings
          initialWindowSize := initialWindowSizeOf settings
          maxConcurrentStreams := maxConcurrentStreamsOf settings }

/-- Validate the client's preface and initial SETTINGS frame, then build the server's handshake
answer. The returned client settings seed `initialState`. -/
def acceptClientHandshake (server : ServerSettings) (preface : ByteArray)
    (initialSettings : Codec.Frame) :
    Except ServerError (ClientSettings × Array Codec.Frame) := do
  validateClientPreface preface
  let client ← validateInitialSettings initialSettings
  let answer ← handshakeAnswer server
  pure (client, answer)

/-! ## Request head decoding -/

/-- Whether a field name's octets carry an ASCII uppercase letter. -/
private def hasUppercase (name : ByteArray) : Bool :=
  Id.run do
    for i in [:name.size] do
      let n := (name.get! i).toNat
      if 65 ≤ n && n ≤ 90 then
        return true
    return false

/-- The connection-specific fields RFC 9113 §8.2.2 forbids in a request. -/
private def connectionSpecific (name : ByteArray) : Bool :=
  Codec.Bytes.equalsAscii name "connection"
    || Codec.Bytes.equalsAscii name "keep-alive"
    || Codec.Bytes.equalsAscii name "proxy-connection"
    || Codec.Bytes.equalsAscii name "transfer-encoding"
    || Codec.Bytes.equalsAscii name "upgrade"

/-- Whether a byte is ASCII whitespace as `String.trimAscii` defines it. -/
private def isAsciiWhitespaceByte (byte : UInt8) : Bool :=
  let n := byte.toNat
  n == 0x20 || n == 0x09 || n == 0x0D || n == 0x0A

/-- Whether a `te` field value is a comma-separated list whose every member is `trailers`, the only
value RFC 9113 §8.2.2 permits. -/
private def onlyTrailers (value : ByteArray) : Bool :=
  Id.run do
    let n := value.size
    let mut partStart := 0
    let mut ok := true
    for i in [:n + 1] do
      if ok && (i == n || value.get! i == 0x2C) then
        let mut start := partStart
        let mut stop := i
        while start < stop && isAsciiWhitespaceByte (value.get! start) do
          start := start + 1
        while stop > start && isAsciiWhitespaceByte (value.get! (stop - 1)) do
          stop := stop - 1
        if !Codec.Bytes.equalsAsciiIgnoreCaseRange value start stop "trailers" then
          ok := false
        partStart := i + 1
    return ok

/-- Check one regular request field against the HTTP/2 rules and build its `Http.Header`. -/
private def parseRegularField (field : Codec.Hpack.HeaderField) :
    Except ServerError Http.Header := do
  if hasUppercase field.name then
    throw (.requestHead (.uppercaseFieldName (octetCarrier field.name)))
  else if connectionSpecific field.name then
    throw (.requestHead (.connectionSpecificHeader (octetCarrier field.name)))
  else if Codec.Bytes.equalsAscii field.name "te" && !onlyTrailers field.value then
    throw (.requestHead (.teNotTrailers (octetCarrier field.value)))
  else
    match Http.Header.of? (octetCarrier field.name) (octetCarrier field.value) with
    | .error error => throw (.protocol (.invalidHeader error))
    | .ok header => pure header

/-- Fetch one required pseudo-header field's nonempty value. -/
private def requirePseudo (name : String) (value? : Option ByteArray) :
    Except ServerError ByteArray :=
  match value? with
  | none => throw (.requestHead (.missingPseudo name))
  | some value =>
    if value.size == 0 then throw (.requestHead (.emptyPseudo name))
    else pure value

/-- Whether a byte is an ASCII letter. -/
private def isAsciiAlphaByte (byte : UInt8) : Bool :=
  let n := byte.toNat
  (65 ≤ n && n ≤ 90) || (97 ≤ n && n ≤ 122)

/-- Whether a byte is an ASCII decimal digit. -/
private def isDecimalByte (byte : UInt8) : Bool :=
  let n := byte.toNat
  48 ≤ n && n ≤ 57

/-- Whether a `:scheme` value is a nonempty RFC 3986 scheme. -/
private def validScheme (value : ByteArray) : Bool :=
  if value.size == 0 then false
  else if !isAsciiAlphaByte (value.get! 0) then false
  else
    Id.run do
      for i in [:value.size] do
        if i != 0 then
          let b := value.get! i
          let n := b.toNat
          if !(isAsciiAlphaByte b || isDecimalByte b
              || n == 0x2B || n == 0x2D || n == 0x2E) then
            return false
      return true

/-- Whether an `:authority` value is nonempty visible ASCII. -/
private def validAuthority (value : ByteArray) : Bool :=
  if value.size == 0 then false
  else
    Id.run do
      for i in [:value.size] do
        let n := (value.get! i).toNat
        if n < 0x21 || n > 0x7E then return false
      return true

/-- Whether a `:path` value is an origin-form target (or `*` for OPTIONS only). -/
private def validPath (methodText : String) (value : ByteArray) : Bool :=
  if Codec.Bytes.equalsAscii value "*" then
    methodText == "OPTIONS"
  else if !Codec.Bytes.startsWithByte value 0x2F then
    false
  else
    Id.run do
      for i in [:value.size] do
        let n := (value.get! i).toNat
        if n < 0x21 || n > 0x7E || n == 0x23 then return false
      return true

/-- Decode a request head from a decoded HPACK field list. Pseudo-header fields must come first,
each at most once, and only `:method`, `:scheme`, `:authority`, and `:path` are defined for
requests; a CONNECT request requires `:authority` and omits `:scheme` and `:path`, while any other
request requires all four. Regular fields follow the lowercase, connection-specific and `te` rules
of RFC 9113 §8.2 and preserve their wire order and octets. -/
def parseRequestHead (fields : Array Codec.Hpack.HeaderField) :
    Except ServerError RequestHead := do
  let mut method? : Option Http.Method := none
  let mut scheme? : Option ByteArray := none
  let mut authority? : Option ByteArray := none
  let mut path? : Option ByteArray := none
  let mut headers : Array Http.Header := #[]
  let mut regularStarted := false
  for field in fields do
    let name := field.name
    if Codec.Bytes.startsWithByte name 0x3A then
      if regularStarted then
        throw (.requestHead (.pseudoAfterRegular (octetCarrier name)))
      if Codec.Bytes.equalsAscii name ":method" then
        if method?.isSome then throw (.requestHead (.duplicatePseudo ":method"))
        if field.value.size == 0 then throw (.requestHead (.emptyPseudo ":method"))
        let value := octetCarrier field.value
        match Http.Method.ofString? value with
        | some method => method? := some method
        | none => throw (.requestHead (.invalidMethod value))
      else if Codec.Bytes.equalsAscii name ":scheme" then
        if scheme?.isSome then throw (.requestHead (.duplicatePseudo ":scheme"))
        scheme? := some field.value
      else if Codec.Bytes.equalsAscii name ":authority" then
        if authority?.isSome then throw (.requestHead (.duplicatePseudo ":authority"))
        authority? := some field.value
      else if Codec.Bytes.equalsAscii name ":path" then
        if path?.isSome then throw (.requestHead (.duplicatePseudo ":path"))
        path? := some field.value
      else
        throw (.requestHead (.unknownPseudo (octetCarrier name)))
    else
      regularStarted := true
      headers := headers.push (← parseRegularField field)
  let method ←
    match method? with
    | some method => pure method
    | none => throw (.requestHead (.missingPseudo ":method"))
  let methodText := method.toString
  if methodText == "CONNECT" then
    if scheme?.isSome then throw (.requestHead (.forbiddenPseudo ":scheme"))
    if path?.isSome then throw (.requestHead (.forbiddenPseudo ":path"))
    let authorityBytes ← requirePseudo ":authority" authority?
    if !validAuthority authorityBytes then
      throw (.requestHead (.invalidAuthority (octetCarrier authorityBytes)))
    pure { method, scheme := "", authority := octetCarrier authorityBytes, path := "", headers }
  else
    let schemeBytes ← requirePseudo ":scheme" scheme?
    if !validScheme schemeBytes then
      throw (.requestHead (.invalidScheme (octetCarrier schemeBytes)))
    let authorityBytes ← requirePseudo ":authority" authority?
    if !validAuthority authorityBytes then
      throw (.requestHead (.invalidAuthority (octetCarrier authorityBytes)))
    let pathBytes ← requirePseudo ":path" path?
    if !validPath methodText pathBytes then
      throw (.requestHead (.invalidPath (octetCarrier pathBytes)))
    pure { method, scheme := octetCarrier schemeBytes, authority := octetCarrier authorityBytes, path := octetCarrier pathBytes, headers }

/-- Decode a request trailers block: every field is a regular field in the §8.2 rules, and a
pseudo-header field in trailers is refused (RFC 9113 §8.1). -/
def parseRequestTrailers (fields : Array Codec.Hpack.HeaderField) :
    Except ServerError (Array Http.Header) := do
  let mut trailers : Array Http.Header := #[]
  for field in fields do
    if Codec.Bytes.startsWithByte field.name 0x3A then
      throw (.protocol (.invalidPseudoField (octetCarrier field.name)))
    trailers := trailers.push (← parseRegularField field)
  pure trailers

/-- Decode one complete header block with the caller's connection-wide HPACK dynamic table and
return the field list and the table it leaves. The decoded header-list and table-size bounds are
the same ones the client core uses. -/
private def decodeHeaderFields (table : Codec.Hpack.DynamicTable) (block : ByteArray) :
    Except ServerError (Array Codec.Hpack.HeaderField × Codec.Hpack.DynamicTable) := do
  match Codec.Hpack.decodeHeaders (Codec.Bytes.Slice.ofByteArray block)
      maxHeaderListSize table maxHeaderTableSize with
  | .error error => throw (.hpack error)
  | .ok decoded => pure decoded

/-- Decode one complete request header block using `table`, returning the request head and the
dynamic table the block leaves behind. -/
def decodeRequestHead (block : ByteArray) (table : Codec.Hpack.DynamicTable := .empty) :
    Except ServerError (RequestHead × Codec.Hpack.DynamicTable) := do
  let (fields, table) ← decodeHeaderFields table block
  let head ← parseRequestHead fields
  pure (head, table)

/-- Decode one complete trailers block using `table`, returning the trailers and the table the
block leaves behind. -/
private def decodeRequestTrailers (table : Codec.Hpack.DynamicTable) (block : ByteArray) :
    Except ServerError (Array Http.Header × Codec.Hpack.DynamicTable) := do
  let (fields, table) ← decodeHeaderFields table block
  let trailers ← parseRequestTrailers fields
  pure (trailers, table)

/-- Decode a header block that arrives for a retired stream so the connection-wide HPACK table
stays consistent with the peer's encoder, without producing a request head. -/
private def discardHeaderBlock (table : Codec.Hpack.DynamicTable) (block : ByteArray) :
    Except ServerError Codec.Hpack.DynamicTable := do
  let (_, table) ← decodeHeaderFields table block
  pure table

/-! ## Response head encoding -/

/-- The connection-specific response fields HTTP/2 does not carry on the wire. -/
private def responseConnectionSpecific (name : ByteArray) : Bool :=
  Codec.Bytes.equalsAscii name "connection"
    || Codec.Bytes.equalsAscii name "keep-alive"
    || Codec.Bytes.equalsAscii name "proxy-connection"
    || Codec.Bytes.equalsAscii name "transfer-encoding"
    || Codec.Bytes.equalsAscii name "upgrade"
    || Codec.Bytes.equalsAscii name "te"

/-- Encode the response header block: `:status` followed by the regular fields, with field names
lowercased and connection-specific fields omitted. The block uses the HPACK static table through
the without-indexing representation and does not mutate a dynamic table, so response blocks can be
encoded without an encoder-side table. -/
def encodeResponseHead (status : Http.Status) (headers : Array Http.Header) : ByteArray :=
  let pseudo : Array Codec.Hpack.HeaderField :=
    #[⟨":status".toUTF8, status.toString.toUTF8⟩]
  let regular := headers.filterMap fun header =>
    let name := Codec.Bytes.asciiLowerBytes header.name
    if Codec.Bytes.startsWithByte name 0x3A || responseConnectionSpecific name then
      none
    else
      some (⟨name, storedOctets header.value⟩ : Codec.Hpack.HeaderField)
  (Codec.Hpack.encodeHeaderList (pseudo ++ regular)
    Codec.Hpack.DynamicTable.empty .withoutIndexing false).1

/-- Encode a response trailers block: the regular fields with their names lowercased, preserving
field values and order, with no `:status` pseudo-header and no connection-specific field. The
block uses the without-indexing representation against the static table and does not mutate a
dynamic table, matching `encodeResponseHead`. -/
def encodeResponseTrailers (trailers : Array Http.Header) : ByteArray :=
  let regular := trailers.filterMap fun header =>
    let name := Codec.Bytes.asciiLowerBytes header.name
    if Codec.Bytes.startsWithByte name 0x3A || responseConnectionSpecific name then
      none
    else
      some (⟨name, storedOctets header.value⟩ : Codec.Hpack.HeaderField)
  (Codec.Hpack.encodeHeaderList regular
    Codec.Hpack.DynamicTable.empty .withoutIndexing false).1

/-- Split a header block into a HEADERS frame and CONTINUATION frames, each payload at most
`maxFrameSize` octets. `END_STREAM` is set on the HEADERS frame only, and `END_HEADERS` on the
frame that carries the block's last octets. -/
private def responseHeaderFrames (streamId : UInt32) (block : ByteArray) (endStream : Bool)
    (maxFrameSize : Nat) : Array Codec.Frame :=
  Id.run do
    let size := max maxFrameSize 1
    let mut out : Array Codec.Frame := #[]
    let firstStop := min block.size size
    let firstFlags :=
      (if endStream then Codec.Flags.endStream else Codec.Flags.none)
        |> fun flags =>
          if firstStop == block.size then Codec.Flags.union flags Codec.Flags.endHeaders
          else flags
    out := out.push ⟨.headers, firstFlags, streamId, block.extract 0 firstStop⟩
    let mut offset := firstStop
    while offset < block.size do
      let stop := min block.size (offset + size)
      let flags := if stop == block.size then Codec.Flags.endHeaders else Codec.Flags.none
      out := out.push ⟨.continuation, flags, streamId, block.extract offset stop⟩
      offset := stop
    return out

/-! ## Events and actions -/

/-- One input event the driver feeds the pure server core. -/
inductive Event where
  /-- One received frame, in wire order. -/
  | frame (frame : Codec.Frame)
  /-- The handler's response head: the status, the regular headers, and whether the response has
  no body (in which case its HEADERS frame carries `END_STREAM`). -/
  | responseHead (streamId : UInt32) (status : Http.Status) (headers : Array Http.Header)
      (endStream : Bool)
  /-- One response body piece from the handler, with whether it is the final piece. -/
  | responseChunk (streamId : UInt32) (piece : ByteArray) (last : Bool)
  /-- The handler's response trailers: after the response head and before any body-end framing,
  they end the response with a trailing HEADERS block once buffered body DATA has drained. -/
  | responseTrailers (streamId : UInt32) (trailers : Array Http.Header)
  /-- The handler consumed `octets` of the stream's delivered request body; response-flow-control
  and request-stream receive credit may now be returned. -/
  | bodyConsumed (streamId : UInt32) (octets : Nat)

/-- One action the driver performs, in array order. -/
inductive Action where
  /-- Encode at the peer's frame-size limit and write to the carrier. -/
  | writeFrame (frame : Codec.Frame)
  /-- Deliver a decoded request head to the stream's consumer; `endStream` reports that the HEADERS
  frame ended the request. -/
  | deliverHead (streamId : UInt32) (head : RequestHead) (endStream : Bool)
  /-- Deliver one request body piece with its cumulative stream offset, and whether the frame
  ended the request. -/
  | deliverBody (streamId : UInt32) (offset : Nat) (bytes : ByteArray) (endStream : Bool)
  /-- Deliver the request's trailing headers, which end the request side. -/
  | deliverTrailers (streamId : UInt32) (trailers : Array Http.Header)
  /-- Publish a stream's terminal outcome: `.ok ()` when both sides closed normally, or `.error`
  with the reset or connection-level failure. -/
  | publish (streamId : UInt32) (outcome : Except ServerError Unit)

/-! ## Connection state -/

/-- The number of frames one fragmented header block may occupy. The bound keeps a peer that never
ends a header block from retaining fragments without bound; the frame that would exceed it is a
connection-level `ProtocolError.tooManyFrames` refusal. It is the secondary structural bound on
the fragment count; the primary bound on the fragmented block's accumulated payload octets is
`maxHeaderListSize`, refused at assembly as `HpackError.headerListTooLarge`. -/
def maxHeaderBlockFrames : Nat := 1024

/-- The most response body octets one stream may have buffered and unsent at once. A response
body piece whose addition would leave the stream's unsent pending bytes above this bound is
refused as a local `.invalidEvent`; at or below the bound it is accepted and buffered as the
stream's send window allows. -/
def maxResponsePendingBytes : Nat := 65536

/-- The unsent response body bytes, mirroring the client core's upload buffer: `pending` holds
buffered bytes, `offset` skips the already-framed prefix, and `complete` is set once the final
piece has arrived. -/
private structure ResponseBody where
  pending : ByteArray := ByteArray.empty
  offset : Nat := 0
  complete : Bool := false
  /-- The response's trailing headers, once a trailers event arrived. Their presence makes the
  stream's post-body framing a trailing HEADERS block instead of an empty final DATA frame. -/
  trailers : Option (Array Http.Header) := none

/-- One active request stream's server-side protocol state. -/
private structure StreamState where
  /-- Whether the peer has ended its request side. -/
  remoteClosed : Bool := false
  /-- Whether the server has sent its response `END_STREAM`. -/
  localClosed : Bool := false
  /-- Remaining receive credit for this stream's request DATA. -/
  receiveWindow : Nat := 0
  /-- Remaining send credit for response DATA; can be negative after a SETTINGS decrease. -/
  sendWindow : Int := 0
  /-- Cumulative application payload octets delivered as this stream's body pieces. -/
  bodyOffset : Nat := 0
  /-- Application octets delivered to the handler but not yet reported consumed. -/
  unconsumed : Nat := 0
  /-- Wire octets charged to this stream's receive window and not yet returned by a WINDOW_UPDATE. -/
  withheldCredit : Nat := 0
  /-- Whether the response HEADERS block has been emitted. -/
  responseStarted : Bool := false
  /-- Buffered response body bytes, when the response has a body. -/
  responseBody : Option ResponseBody := none

/-- What the final CONTINUATION of an open header block does with the assembled block. -/
private inductive HeaderTarget where
  /-- A new client-initiated request stream. -/
  | newStream
  /-- A trailers block on an active stream. -/
  | trailers
  /-- A block on a retired stream, decoded only for the connection-wide HPACK table. -/
  | discard

/-- One fragmented header block the core is assembling, with its fragments kept in wire order and
joined once when the block ends. -/
private structure PendingHeaderBlock where
  streamId : UInt32
  endStream : Bool
  frames : Nat := 1
  /-- The cumulative payload octets of this block's fragments so far. -/
  octets : Nat := 0
  fragments : Array ByteArray := #[]
  target : HeaderTarget := .newStream

/-- The server connection's shared protocol state: the server's inbound frame limit and initial
stream receive window, the peer's outbound frame limit and initial stream send window, both
connection windows, the connection-wide HPACK dynamic table, an open inbound header block, the
active streams, the highest client stream identifier seen, whether the peer has acknowledged the
server's SETTINGS, and whether the connection is closed. -/
structure State where
  private mk ::
  /-- The largest inbound frame payload the server accepts. -/
  private serverMaxFrameSize : Nat := Codec.defaultMaxFrameSize
  /-- The stream receive window every new server stream starts with. -/
  private serverInitialWindowSize : Nat := defaultInitialWindowSize
  /-- The peer's `SETTINGS_MAX_FRAME_SIZE`, bounding response frames. -/
  private clientMaxFrameSize : Nat := Codec.defaultMaxFrameSize
  /-- The peer's `SETTINGS_INITIAL_WINDOW_SIZE` at the time a stream opens. -/
  private clientInitialWindowSize : Nat := defaultInitialWindowSize
  /-- The connection-wide remaining send credit for response DATA. -/
  private connectionSendWindow : Int := Int.ofNat defaultInitialWindowSize
  /-- The connection-wide remaining receive credit for request DATA. -/
  private connectionReceiveWindow : Nat := defaultInitialWindowSize
  /-- The connection-wide HPACK dynamic table for inbound header blocks. -/
  private table : Codec.Hpack.DynamicTable := .empty
  /-- An open fragmented inbound header block. -/
  private pending : Option PendingHeaderBlock := none
  /-- The active streams, indexed by stream identifier. -/
  private streams : Std.TreeMap UInt32 StreamState := Std.TreeMap.empty
  /-- The highest client stream identifier this connection has opened. -/
  private lastClientStreamId : Nat := 0
  /-- Whether the peer has acknowledged the server's initial SETTINGS. -/
  private settingsAcknowledged : Bool := false
  /-- Whether the connection has ended. -/
  private closed : Bool := false

/-- The server's initial pure state after the handshake: the server's limits from `server` and the
peer's limits from `client`, with every count at its protocol default. -/
def initialState (server : ServerSettings) (client : ClientSettings) : State :=
  { serverMaxFrameSize := server.maxFrameSize
    serverInitialWindowSize := server.initialWindowSize
    clientMaxFrameSize := client.maxFrameSize
    clientInitialWindowSize := client.initialWindowSize }

/-- Whether the connection has ended. -/
def State.isClosed (state : State) : Bool :=
  state.closed

/-- The largest inbound frame payload the server accepts. -/
def State.maxReceiveFrameSize (state : State) : Nat :=
  state.serverMaxFrameSize

/-- The largest outbound frame payload the peer accepts. -/
def State.maxSendFrameSize (state : State) : Nat :=
  state.clientMaxFrameSize

/-- Whether the peer has acknowledged the server's initial SETTINGS. -/
def State.serverSettingsAcknowledged (state : State) : Bool :=
  state.settingsAcknowledged

/-- The highest client stream identifier the connection has opened, as a natural number. -/
def State.highestClientStreamId (state : State) : Nat :=
  state.lastClientStreamId

/-- The active stream state for `id`, if that stream has not yet reached a terminal outcome. -/
private def findStream? (streams : Std.TreeMap UInt32 StreamState) (id : UInt32) :
    Option StreamState :=
  streams.get? id

/-- Replace the active stream state for `id`, leaving every other entry untouched. An absent
stream is left absent. -/
private def updateStream (streams : Std.TreeMap UInt32 StreamState) (id : UInt32)
    (f : StreamState → StreamState) : Std.TreeMap UInt32 StreamState :=
  match streams.get? id with
  | some stream => streams.insert id (f stream)
  | none => streams

/-- Remove the active stream state for `id`, leaving every other entry untouched. -/
private def removeStream (streams : Std.TreeMap UInt32 StreamState) (id : UInt32) :
    Std.TreeMap UInt32 StreamState :=
  streams.erase id

/-- Whether `id` names a currently active stream. -/
def State.streamActive (state : State) (id : UInt32) : Bool :=
  (findStream? state.streams id).isSome

/-- The wire octets charged to a stream's receive window whose credit is still withheld from the
peer because the handler has not consumed the corresponding body bytes. -/
def State.withheldReceiveCredit (state : State) (id : UInt32) : Nat :=
  match findStream? state.streams id with
  | some stream => stream.withheldCredit
  | none => 0

/-- The application octets delivered to a stream's consumer and not yet reported consumed. -/
def State.unconsumedBodyOctets (state : State) (id : UInt32) : Nat :=
  match findStream? state.streams id with
  | some stream => stream.unconsumed
  | none => 0

/-- The response body octets buffered for stream `id` and not yet framed into DATA: the unsent
remainder of its pending response body, `0` when the stream has no buffered body or has retired.
A stream with some pending octets is bounded by `maxResponsePendingBytes`. -/
def State.responsePendingBytes (state : State) (id : UInt32) : Nat :=
  match findStream? state.streams id with
  | some stream =>
    match stream.responseBody with
    | some body => body.pending.size - body.offset
    | none => 0
  | none => 0

/-- The remaining response pending budget for stream `id`: `maxResponsePendingBytes` minus its
current `responsePendingBytes`, saturating at `0` when the stream already holds the bound. A
retired or otherwise inactive stream reports `0`, so a driver that computes a grant only for an
active stream sees no credit for one that has ended. -/
def State.responseCredit (state : State) (id : UInt32) : Nat :=
  match findStream? state.streams id with
  | some _ => maxResponsePendingBytes - state.responsePendingBytes id
  | none => 0

/-- Whether `id` names a client stream this connection opened and has since retired: a nonzero odd
identifier at most the highest identifier it has opened. The first use of a higher stream
identifier implicitly closes every lower idle client stream (RFC 9113 §5.1.1), so this recognizes
a retired stream without a set of historical identifiers. -/
private def retiredStream (state : State) (id : UInt32) : Bool :=
  id != 0 && id % 2 == 1 && id.toNat <= state.lastClientStreamId

/-- The largest value a flow-control window may hold: 2^31 - 1 (RFC 9113 §6.9.1). -/
private def maxFlowWindow : Int := Int.ofNat Codec.maxStreamId.toNat

/-- A WINDOW_UPDATE frame carrying `increment` octets of credit for `streamId`. -/
private def windowUpdateFrame (streamId : UInt32) (increment : Nat) : Codec.Frame :=
  { frameType := .windowUpdate
    flags := Codec.Flags.none
    streamId
    payload := ByteArray.mk
      #[(increment >>> 24).toUInt8, (increment >>> 16).toUInt8,
        (increment >>> 8).toUInt8, increment.toUInt8] }

/-- The stream and connection WINDOW_UPDATE frames that return the credit one active stream's
consumed octets call for. A zero increment is a protocol error, so no frame is emitted for zero. -/
private def creditFrames (streamId : UInt32) (increment : Nat) : Array Codec.Frame :=
  if increment == 0 then #[]
  else #[windowUpdateFrame streamId increment, windowUpdateFrame 0 increment]

/-- The connection WINDOW_UPDATE that returns credit no active stream holds. -/
private def connectionCreditFrames (increment : Nat) : Array Codec.Frame :=
  if increment == 0 then #[] else #[windowUpdateFrame 0 increment]

/-- The four-octet RST_STREAM payload carrying a big-endian error code (RFC 9113 §6.8). -/
private def resetPayload (code : UInt32) : ByteArray :=
  ByteArray.mk #[(code >>> 24).toUInt8, (code >>> 16).toUInt8, (code >>> 8).toUInt8,
    code.toUInt8]

/-- The send credit a stream may spend on its next response DATA frame: the smaller of the
connection window, that stream's window, and the peer's frame-size limit. -/
private def sendCredit (state : State) (stream : StreamState) : Int :=
  min (min state.connectionSendWindow stream.sendWindow)
    (Int.ofNat state.clientMaxFrameSize)

/-- Return the connection receive credit a retired stream was withholding. The stream is already
mentioned by the caller; this only updates the connection window and returns the frame carrying
the credit. -/
private def releaseConnectionCredit (state : State) (stream : StreamState) :
    State × Array Codec.Frame :=
  if stream.withheldCredit == 0 then (state, #[])
  else
    ({ state with
        connectionReceiveWindow := state.connectionReceiveWindow + stream.withheldCredit },
     connectionCreditFrames stream.withheldCredit)

/-- Retire one active stream: remove its state, return the connection credit it was withholding,
and record its terminal outcome. -/
private def retireState (state : State) (id : UInt32) (stream : StreamState)
    (outcome : Except ServerError Unit) :
    State × Array Codec.Frame × Array (UInt32 × Except ServerError Unit) :=
  let state := { state with streams := removeStream state.streams id }
  let (state, frames) := releaseConnectionCredit state stream
  (state, frames, #[(id, outcome)])

/-- Retire one active stream as ordered actions: the connection credit frames followed by the
stream's terminal outcome. -/
private def retireActions (state : State) (id : UInt32) (stream : StreamState)
    (outcome : Except ServerError Unit) : State × Array Action :=
  let (state, frames, tokens) := retireState state id stream outcome
  (state,
   frames.map Action.writeFrame
     ++ tokens.map fun entry => Action.publish entry.1 entry.2)

/-- Finish a local close: retire the stream with `.ok ()` when the peer had already ended its
side, otherwise keep the half-closed stream active until the peer ends. -/
private def finishLocalClose (state : State) (id : UInt32) (stream : StreamState) :
    State × Array Action :=
  if stream.remoteClosed then
    retireActions state id stream (.ok ())
  else
    ({ state with streams := updateStream state.streams id (fun _ => stream) }, #[])

/-- Append one response body piece to the buffered response body, compacting the already-framed
prefix when needed. -/
private def appendResponseBody (body : ResponseBody) (piece : ByteArray) (last : Bool) :
    ResponseBody :=
  let pending :=
    if body.offset == 0 then body.pending
    else body.pending.extract body.offset body.pending.size
  { body with
      pending := pending ++ piece
      offset := 0
      complete := body.complete || last }

/-- Frame as much of one stream's buffered response body as the current send credit allows, and
retire the stream when its local end and remote end have both closed. `fuel` is one more than the
unsent byte count, so each iteration consumes at least one byte and terminates; a completed empty
body emits one empty DATA frame carrying `END_STREAM`. -/
private def drainResponseStep (state : State) (id : UInt32) (fuel : Nat) :
    State × Array Action :=
  match fuel with
  | 0 => (state, #[])
  | fuel + 1 =>
    match findStream? state.streams id with
    | none => (state, #[])
    | some stream =>
      if !stream.responseStarted || stream.localClosed then
        (state, #[])
      else
        match stream.responseBody with
        | none => (state, #[])
        | some body =>
          let remaining := body.pending.size - body.offset
          if remaining == 0 then
            if body.complete then
              match body.trailers with
              | some trailers =>
                let block := encodeResponseTrailers trailers
                let frames := responseHeaderFrames id block true state.clientMaxFrameSize
                let stream := { stream with responseBody := none, localClosed := true }
                let (final, retire) := finishLocalClose state id stream
                (final, frames.map Action.writeFrame ++ retire)
              | none =>
                let frame : Codec.Frame :=
                  { frameType := .data
                    flags := Codec.Flags.endStream
                    streamId := id
                    payload := ByteArray.empty }
                let stream := { stream with responseBody := none, localClosed := true }
                let (final, retire) := finishLocalClose state id stream
                (final, #[Action.writeFrame frame] ++ retire)
            else
              (state, #[])
          else
            let available := sendCredit state stream
            if available <= 0 then
              (state, #[])
            else
              let chunk := min remaining (Int.toNat available)
              let last := body.complete && body.trailers.isNone && chunk == remaining
              let payload := body.pending.extract body.offset (body.offset + chunk)
              let frame : Codec.Frame :=
                { frameType := .data
                  flags := if last then Codec.Flags.endStream else Codec.Flags.none
                  streamId := id
                  payload }
              let body' := { body with offset := body.offset + chunk }
              let stream' :=
                { stream with
                    sendWindow := stream.sendWindow - Int.ofNat chunk
                    responseBody := if last then none else some body'
                    localClosed := stream.localClosed || last }
              let state' :=
                { state with
                    connectionSendWindow := state.connectionSendWindow - Int.ofNat chunk
                    streams := updateStream state.streams id (fun _ => stream') }
              if last then
                let (final, retire) := finishLocalClose state' id stream'
                (final, #[Action.writeFrame frame] ++ retire)
              else
                let (final, more) := drainResponseStep state' id fuel
                (final, #[Action.writeFrame frame] ++ more)

/-- Drain the buffered response bodies of the named streams in identifier order, accumulating the
actions in one reversal. -/
private def drainResponsesList (state : State) (ids : List UInt32)
    (reversed : List Action) : State × List Action :=
  match ids with
  | [] => (state, reversed)
  | id :: rest =>
    let fuel :=
      match findStream? state.streams id with
      | some stream =>
        match stream.responseBody with
        | some body => (body.pending.size - body.offset) + 1
        | none => 0
      | none => 0
    let (state', more) := drainResponseStep state id fuel
    drainResponsesList state' rest (more.foldl (fun acc action => action :: acc) reversed)

/-- Drain the buffered response bodies of the named streams, which must be in ascending identifier
order. -/
private def drainResponses (state : State) (ids : List UInt32) : State × Array Action :=
  let (final, reversed) := drainResponsesList state ids []
  (final, reversed.reverse.toArray)

/-- The identifiers of every active stream, in ascending order. -/
private def activeStreamIds (state : State) : List UInt32 :=
  state.streams.keys

/-- The transition one received frame calls for before response bodies drain: the next state, the
request deliveries it makes, the control frames it emits, and the terminal outcomes to publish. -/
private structure FrameResult where
  state : State
  deliveries : Array Action := #[]
  outbound : Array Codec.Frame := #[]
  retired : Array (UInt32 × Except ServerError Unit) := #[]

/-- Handle one received frame when no fragmented header block is pending. -/
private def stepFrame (state : State) (frame : Codec.Frame) :
    Except ServerError FrameResult := do
  match frame.frameType with
  | .settings =>
    if Codec.Flags.has frame.flags Codec.Flags.ack then
      pure { state := { state with settingsAcknowledged := true } }
    else
      match Codec.Settings.decode frame with
      | .error error => throw (.protocol (.malformedSettings error))
      | .ok settings =>
        let frameSize := settings.foldl (fun size setting =>
          match setting.id with
          | .maxFrameSize => setting.value.toNat
          | _ => size) state.clientMaxFrameSize
        let initialWindow := settings.foldl (fun size setting =>
          match setting.id with
          | .initialWindowSize => setting.value.toNat
          | _ => size) state.clientInitialWindowSize
        let delta := Int.ofNat initialWindow - Int.ofNat state.clientInitialWindowSize
        let streams :=
          if delta == 0 then state.streams
          else state.streams.map fun _ stream =>
            { stream with sendWindow := stream.sendWindow + delta }
        if delta != 0 && streams.any fun _ stream => stream.sendWindow > maxFlowWindow then
          throw (.protocol (.flowControl
            "a SETTINGS INITIAL_WINDOW_SIZE change overflowed an active stream's send window"))
        else
          pure
            { state :=
                { state with
                    clientMaxFrameSize := frameSize
                    clientInitialWindowSize := initialWindow
                    streams }
              outbound := #[Codec.Settings.ackFrame] }
  | .ping =>
    if Codec.Flags.has frame.flags Codec.Flags.ack then
      pure { state }
    else if frame.payload.size != 8 then
      throw (.protocol (.invalidFramePayload .ping frame.payload.size))
    else
      let ack : Codec.Frame := ⟨.ping, Codec.Flags.ack, 0, frame.payload⟩
      pure { state, outbound := #[ack] }
  | .goAway =>
    throw (.protocol (goAwayRefusal frame))
  | .rstStream =>
    if frame.payload.size != 4 then
      throw (.protocol (.invalidFramePayload .rstStream frame.payload.size))
    else
      match findStream? state.streams frame.streamId with
      | some stream =>
        let error : ServerError := .protocol (.reset (readUInt32 frame.payload 0))
        let (next, frames, tokens) :=
          retireState state frame.streamId stream (.error error)
        pure { state := next, outbound := frames, retired := tokens }
      | none =>
        if retiredStream state frame.streamId then
          pure { state }
        else
          throw (.protocol (.unexpectedFrame .rstStream frame.streamId))
  | .headers =>
    match Codec.applicationPayload? frame with
    | .error error => throw (.protocol (.malformedFrame error))
    | .ok block =>
      if block.size > maxHeaderListSize then
        throw (.hpack .headerListTooLarge)
      let endStream := Codec.Flags.has frame.flags Codec.Flags.endStream
      let endHeaders := Codec.Flags.has frame.flags Codec.Flags.endHeaders
      match findStream? state.streams frame.streamId with
      | some current =>
        if current.remoteClosed then
          throw (.protocol (.unexpectedFrame .headers frame.streamId))
        else if !endStream then
          throw (.protocol .trailersWithoutEndStream)
        else if endHeaders then
          let (trailers, table) ← decodeRequestTrailers state.table block
          let state := { state with table }
          let stream := { current with remoteClosed := true }
          if stream.localClosed then
            let (next, frames, tokens) := retireState state frame.streamId stream (.ok ())
            pure
              { state := next
                deliveries := #[Action.deliverTrailers frame.streamId trailers]
                outbound := frames
                retired := tokens }
          else
            pure
              { state :=
                  { state with
                      streams := updateStream state.streams frame.streamId
                        (fun _ => stream) }
                deliveries := #[Action.deliverTrailers frame.streamId trailers] }
        else
          pure
            { state :=
                { state with
                    pending := some
                      { streamId := frame.streamId
                        endStream := true
                        frames := 1
                        octets := block.size
                        fragments := #[block]
                        target := .trailers } } }
      | none =>
        if retiredStream state frame.streamId then
          if endHeaders then
            let table ← discardHeaderBlock state.table block
            pure { state := { state with table } }
          else
            pure
              { state :=
                  { state with
                      pending := some
                        { streamId := frame.streamId
                          endStream := endStream
                          frames := 1
                          octets := block.size
                          fragments := #[block]
                          target := .discard } } }
        else if frame.streamId == 0 || frame.streamId % 2 == 0
            || frame.streamId.toNat <= state.lastClientStreamId then
          throw (.protocol (.unexpectedFrame .headers frame.streamId))
        else if endHeaders then
          let (head, table) ← decodeRequestHead block state.table
          let state :=
            { state with
                table
                lastClientStreamId := frame.streamId.toNat }
          let stream : StreamState :=
            { remoteClosed := endStream
              receiveWindow := state.serverInitialWindowSize
              sendWindow := Int.ofNat state.clientInitialWindowSize }
          let state :=
            { state with streams := state.streams.insert frame.streamId stream }
          pure
            { state
              deliveries := #[Action.deliverHead frame.streamId head endStream] }
        else
          pure
            { state :=
                { state with
                    pending := some
                      { streamId := frame.streamId
                        endStream := endStream
                        frames := 1
                        octets := block.size
                        fragments := #[block]
                        target := .newStream } } }
  | .continuation =>
    match state.pending with
    | none => throw (.protocol (.unexpectedContinuation frame.streamId))
    | some pending =>
      if pending.streamId != frame.streamId then
        throw (.protocol (.unexpectedContinuation frame.streamId))
      else if pending.octets + frame.payload.size > maxHeaderListSize then
        throw (.hpack .headerListTooLarge)
      else if pending.frames >= maxHeaderBlockFrames then
        throw (.protocol (.tooManyFrames maxHeaderBlockFrames))
      else
        let pending :=
          { pending with
              frames := pending.frames + 1
              octets := pending.octets + frame.payload.size
              fragments := pending.fragments.push frame.payload }
        if !Codec.Flags.has frame.flags Codec.Flags.endHeaders then
          pure { state := { state with pending := some pending } }
        else
          let block := concatByteArrays pending.fragments
          let state := { state with pending := none }
          match pending.target with
          | .discard =>
            let table ← discardHeaderBlock state.table block
            pure { state := { state with table } }
          | .trailers =>
            match findStream? state.streams frame.streamId with
            | some current =>
              let (trailers, table) ← decodeRequestTrailers state.table block
              let state := { state with table }
              let stream := { current with remoteClosed := true }
              if stream.localClosed then
                let (next, frames, tokens) := retireState state frame.streamId stream (.ok ())
                pure
                  { state := next
                    deliveries := #[Action.deliverTrailers frame.streamId trailers]
                    outbound := frames
                    retired := tokens }
              else
                pure
                  { state :=
                      { state with
                          streams := updateStream state.streams frame.streamId
                            (fun _ => stream) }
                    deliveries := #[Action.deliverTrailers frame.streamId trailers] }
            | none =>
              throw (.protocol (.unexpectedContinuation frame.streamId))
          | .newStream =>
            let (head, table) ← decodeRequestHead block state.table
            let state :=
              { state with
                  table
                  lastClientStreamId := frame.streamId.toNat }
            let stream : StreamState :=
              { remoteClosed := pending.endStream
                receiveWindow := state.serverInitialWindowSize
                sendWindow := Int.ofNat state.clientInitialWindowSize }
            let state :=
              { state with streams := state.streams.insert frame.streamId stream }
            pure
              { state
                deliveries := #[Action.deliverHead frame.streamId head pending.endStream] }
  | .data =>
    let wire := frame.payload.size
    let endStream := Codec.Flags.has frame.flags Codec.Flags.endStream
    match findStream? state.streams frame.streamId with
    | some stream =>
      if stream.remoteClosed then
        if wire > state.connectionReceiveWindow then
          throw (.protocol (.flowControl
            "a DATA frame exceeded the connection receive window"))
        else
          let state :=
            { state with
                connectionReceiveWindow :=
                  (state.connectionReceiveWindow - wire) + wire }
          let streamError : ServerError :=
            .protocol (.unexpectedFrame .data frame.streamId)
          let (next, creditOut, tokens) :=
            retireState state frame.streamId stream (.error streamError)
          let resetFrame : Codec.Frame :=
            ⟨.rstStream, Codec.Flags.none, frame.streamId, resetPayload 5⟩
          pure
            { state := next
              outbound := #[resetFrame] ++ connectionCreditFrames wire ++ creditOut
              retired := tokens }
      else if wire > state.connectionReceiveWindow then
        throw (.protocol (.flowControl
          "a DATA frame exceeded the connection receive window"))
      else if wire > stream.receiveWindow then
        throw (.protocol (.flowControl
          "a DATA frame exceeded the stream receive window"))
      else
        match Codec.applicationPayload? frame with
        | .error error => throw (.protocol (.malformedFrame error))
        | .ok bytes =>
          let offset := stream.bodyOffset
          let stream :=
            { stream with
                receiveWindow := stream.receiveWindow - wire
                bodyOffset := stream.bodyOffset + bytes.size
                unconsumed := stream.unconsumed + bytes.size
                withheldCredit := stream.withheldCredit + wire
                remoteClosed := stream.remoteClosed || endStream }
          let state :=
            { state with connectionReceiveWindow := state.connectionReceiveWindow - wire }
          let deliveries :=
            if bytes.size == 0 && !endStream then #[]
            else #[Action.deliverBody frame.streamId offset bytes endStream]
          -- A frame with no application octets has no handler bytes to wait for, so its wire
          -- credit is returned in this transition; a nonempty frame stays withheld until
          -- `bodyConsumed` reports that the handler consumed it.
          let (stream, outbound, state) :=
            if stream.unconsumed == 0 then
              let grant := stream.withheldCredit
              let stream :=
                { stream with
                    receiveWindow := stream.receiveWindow + grant
                    withheldCredit := 0 }
              let state :=
                { state with
                    connectionReceiveWindow := state.connectionReceiveWindow + grant }
              (stream, creditFrames frame.streamId grant, state)
            else
              (stream, #[], state)
          if stream.remoteClosed && stream.localClosed then
            let (next, creditOut, tokens) :=
              retireState state frame.streamId stream (.ok ())
            pure
              { state := next
                deliveries
                outbound := outbound ++ creditOut
                retired := tokens }
          else
            pure
              { state :=
                  { state with
                      streams := updateStream state.streams frame.streamId
                        (fun _ => stream) }
                deliveries
                outbound }
    | none =>
      if retiredStream state frame.streamId then
        if wire > state.connectionReceiveWindow then
          throw (.protocol (.flowControl
            "a DATA frame exceeded the connection receive window"))
        else
          let state :=
            { state with
                connectionReceiveWindow :=
                  (state.connectionReceiveWindow - wire) + wire }
          pure { state, outbound := connectionCreditFrames wire }
      else
        throw (.protocol (.unexpectedFrame .data frame.streamId))
  | .windowUpdate =>
    if frame.payload.size != 4 then
      throw (.protocol (.invalidFramePayload .windowUpdate frame.payload.size))
    else
      let increment := readUInt32 frame.payload 0 &&& Codec.maxStreamId
      if frame.streamId == 0 then
        if increment == 0 then
          throw (.protocol (.flowControl
            "a connection WINDOW_UPDATE carried a zero increment"))
        else
          let window := state.connectionSendWindow + Int.ofNat increment.toNat
          if window > maxFlowWindow then
            throw (.protocol (.flowControl
              "a connection WINDOW_UPDATE overflowed the connection send window"))
          else
            pure { state := { state with connectionSendWindow := window } }
      else
        match findStream? state.streams frame.streamId with
        | none =>
          if retiredStream state frame.streamId then pure { state }
          else throw (.protocol (.unexpectedFrame .windowUpdate frame.streamId))
        | some stream =>
          if increment == 0 then
            let error : ServerError :=
              .protocol (.flowControl "a stream WINDOW_UPDATE carried a zero increment")
            let (next, creditOut, tokens) :=
              retireState state frame.streamId stream (.error error)
            let resetFrame : Codec.Frame :=
              ⟨.rstStream, Codec.Flags.none, frame.streamId, resetPayload 1⟩
            pure { state := next, outbound := #[resetFrame] ++ creditOut, retired := tokens }
          else
            let window := stream.sendWindow + Int.ofNat increment.toNat
            if window > maxFlowWindow then
              let error : ServerError :=
                .protocol (.flowControl
                  "a stream WINDOW_UPDATE overflowed the stream send window")
              let (next, creditOut, tokens) :=
                retireState state frame.streamId stream (.error error)
              let resetFrame : Codec.Frame :=
                ⟨.rstStream, Codec.Flags.none, frame.streamId, resetPayload 3⟩
              pure
                { state := next, outbound := #[resetFrame] ++ creditOut, retired := tokens }
            else
              pure
                { state :=
                    { state with
                        streams := updateStream state.streams frame.streamId
                          fun current => { current with sendWindow := window } } }
  | .priority =>
    if frame.payload.size != 5 then
      throw (.protocol (.invalidFramePayload .priority frame.payload.size))
    else
      pure { state }
  | .pushPromise =>
    throw (.protocol (.unexpectedFrame .pushPromise frame.streamId))
  | .unknown _ =>
    pure { state }

/-- Handle one received frame: enforce the CONTINUATION-only rule while a header block is open,
validate the frame and its payload against the connection's limits, apply the frame transition,
and drain buffered response bodies the transition granted credit for. -/
private def handleFrame (state : State) (frame : Codec.Frame) :
    Except ServerError (State × Array Action) := do
  match state.pending with
  | some pending =>
    if frame.frameType != .continuation || frame.streamId != pending.streamId then
      throw (.protocol (.unexpectedFrame frame.frameType frame.streamId))
  | none => pure ()
  match validateFrame frame with
  | .error error => throw (.protocol error)
  | .ok () => pure ()
  if frame.payload.size > state.serverMaxFrameSize then
    throw (.protocol (.malformedFrame
      (.frameTooLarge frame.payload.size state.serverMaxFrameSize)))
  let result ← stepFrame state frame
  let outboundActions := result.outbound.map Action.writeFrame
  let publishActions :=
    result.retired.map fun entry => Action.publish entry.1 entry.2
  let affected : List UInt32 :=
    match frame.frameType with
    | .settings =>
      if result.state.clientMaxFrameSize != state.clientMaxFrameSize
          || result.state.clientInitialWindowSize != state.clientInitialWindowSize then
        activeStreamIds result.state
      else []
    | .windowUpdate =>
      if frame.streamId == 0 then activeStreamIds result.state
      else [frame.streamId]
    | _ => []
  let (final, drainActions) := drainResponses result.state affected
  pure (final,
    result.deliveries ++ outboundActions ++ publishActions ++ drainActions)

/-- Handle the handler's response head: encode `:status` and the regular headers, emit HEADERS and
CONTINUATION frames under the peer's frame-size limit, mark the response started and locally closed
when `endStream` is set, then send any buffered response body the send windows allow. A response for
a retired stream is ignored, because the stream may have been reset before its handler returned. -/
private def handleResponseHead (state : State) (id : UInt32) (status : Http.Status)
    (headers : Array Http.Header) (endStream : Bool) :
    Except ServerError (State × Array Action) := do
  if status.code < 100 || status.code > 999 then
    throw (.invalidEvent
      s!"response status {status.code} is outside 100 through 999")
  else if status.code == 101 then
    throw (.invalidEvent "HTTP/2 has no 101 response")
  else
    match findStream? state.streams id with
    | none => pure (state, #[])
    | some stream =>
      if stream.responseStarted then
        throw (.invalidEvent s!"stream {id} received a second response head")
      else if endStream && stream.responseBody.isSome then
        throw (.invalidEvent
          s!"stream {id} declared a bodyless response after buffering response body octets")
      else
        let block := encodeResponseHead status headers
        let frames := responseHeaderFrames id block endStream state.clientMaxFrameSize
        let stream := { stream with responseStarted := true, localClosed := endStream }
        let (state, retire) :=
          if endStream then
            finishLocalClose state id stream
          else
            ({ state with streams := updateStream state.streams id (fun _ => stream) }, #[])
        let (final, drain) := drainResponses state [id]
        pure (final, frames.map Action.writeFrame ++ retire ++ drain)

/-- Handle one response body piece: buffer it, and frame as much as the stream and connection send
windows allow. A piece before the response head is retained until the head is sent. -/
private def handleResponseChunk (state : State) (id : UInt32) (piece : ByteArray)
    (last : Bool) : Except ServerError (State × Array Action) := do
  match findStream? state.streams id with
  | none => pure (state, #[])
  | some stream =>
    if stream.localClosed then
      throw (.invalidEvent
        s!"stream {id} received a response body piece after its response ended")
    else
      let pending := state.responsePendingBytes id
      match stream.responseBody with
      | some body =>
        if body.complete then
          throw (.invalidEvent
            s!"stream {id} received a response body piece after the final piece")
        else if pending + piece.size > maxResponsePendingBytes then
          throw (.invalidEvent
            s!"stream {id} response body piece of {piece.size} octets would leave {pending + piece.size} octets pending, above the {maxResponsePendingBytes}-octet bound")
        else
          let body := appendResponseBody body piece last
          let stream := { stream with responseBody := some body }
          let state :=
            { state with streams := updateStream state.streams id (fun _ => stream) }
          let (final, actions) := drainResponses state [id]
          pure (final, actions)
      | none =>
        if pending + piece.size > maxResponsePendingBytes then
          throw (.invalidEvent
            s!"stream {id} response body piece of {piece.size} octets would leave {pending + piece.size} octets pending, above the {maxResponsePendingBytes}-octet bound")
        else
          let body := appendResponseBody {} piece last
          let stream := { stream with responseBody := some body }
          let state :=
            { state with streams := updateStream state.streams id (fun _ => stream) }
          let (final, actions) := drainResponses state [id]
          pure (final, actions)

/-- Check one response trailers block against HTTP/2's trailer field rules: a pseudo-header field
(any name starting `:`) and a connection-specific field (`connection`, `keep-alive`,
`proxy-connection`, `transfer-encoding`, `upgrade`, `te`) are refused as a local `.invalidEvent`.
Names are compared after ASCII lowercasing so an uppercase spelling cannot slip past. -/
private def validateResponseTrailers (id : UInt32) (trailers : Array Http.Header) :
    Except ServerError Unit := do
  for header in trailers do
    let name := Codec.Bytes.storedOctets header.name
    let lowered := Codec.Bytes.asciiLowerBytes header.name
    if Codec.Bytes.startsWithByte name 0x3A then
      throw (.invalidEvent
        s!"stream {id} response trailers carried pseudo-header field {header.name}")
    else if responseConnectionSpecific lowered then
      throw (.invalidEvent
        s!"stream {id} response trailers carried connection-specific field {header.name}")

/-- Handle a handler's response trailers: validate that the response head has been sent, the
stream is not locally closed, no final body piece has already completed the body, and no trailers
block arrived before; check every field; then mark the body complete with the trailers and emit
the trailing HEADERS block (with `END_HEADERS` and `END_STREAM`, split into CONTINUATION frames by
the peer's maximum frame size) once any buffered body DATA has drained under flow control. An
empty body whose head was sent without `END_STREAM` is accepted, and under a zero send window the
trailing HEADERS block stays pending until a later window credit drains the body DATA. -/
private def handleResponseTrailers (state : State) (id : UInt32)
    (trailers : Array Http.Header) : Except ServerError (State × Array Action) := do
  match findStream? state.streams id with
  | none => pure (state, #[])
  | some stream =>
    if !stream.responseStarted then
      throw (.invalidEvent
        s!"stream {id} received response trailers before its response head")
    else if stream.localClosed then
      throw (.invalidEvent
        s!"stream {id} received response trailers after its response ended")
    else
      match stream.responseBody with
      | some body =>
        if body.trailers.isSome then
          throw (.invalidEvent
            s!"stream {id} received response trailers more than once")
        else if body.complete then
          throw (.invalidEvent
            s!"stream {id} received response trailers after the final response body piece")
        else do
          validateResponseTrailers id trailers
          let body := { body with complete := true, trailers := some trailers }
          let stream := { stream with responseBody := some body }
          let state :=
            { state with streams := updateStream state.streams id (fun _ => stream) }
          let (final, actions) := drainResponses state [id]
          pure (final, actions)
      | none => do
        validateResponseTrailers id trailers
        let body : ResponseBody :=
          { pending := ByteArray.empty, offset := 0, complete := true,
            trailers := some trailers }
        let stream := { stream with responseBody := some body }
        let state :=
          { state with streams := updateStream state.streams id (fun _ => stream) }
        let (final, actions) := drainResponses state [id]
        pure (final, actions)

/-- Handle a handler's consumption report: reduce the stream's unconsumed body octets and return
the stream and connection receive credit the consumed octets release. The padding and framing
overhead charged with a stream's received frames is returned when the stream's pending body has
been fully consumed. A retired stream is unchanged because its withheld connection credit was
already returned when it retired. -/
private def handleBodyConsumed (state : State) (id : UInt32) (octets : Nat) :
    Except ServerError (State × Array Action) := do
  match findStream? state.streams id with
  | none => pure (state, #[])
  | some stream =>
    if octets > stream.unconsumed then
      throw (.invalidEvent
        s!"stream {id} consumed {octets} octets with only {stream.unconsumed} unconsumed")
    else if octets == 0 then
      pure (state, #[])
    else
      let remaining := stream.unconsumed - octets
      let (grant, withheld) :=
        if remaining == 0 then (stream.withheldCredit, 0)
        else (octets, stream.withheldCredit - octets)
      let stream :=
        { stream with
            unconsumed := remaining
            withheldCredit := withheld
            receiveWindow := stream.receiveWindow + grant }
      let state :=
        { state with
            connectionReceiveWindow := state.connectionReceiveWindow + grant
            streams := updateStream state.streams id (fun _ => stream) }
      pure (state, (creditFrames id grant).map Action.writeFrame)

/-- One deterministic step: the same state and event give the same next state and ordered actions.
A step that refuses at the connection level returns the typed error; the driver then applies
`failAll`. -/
def step (state : State) (event : Event) :
    Except ServerError (State × Array Action) :=
  match event with
  | .frame frame => handleFrame state frame
  | .responseHead id status headers endStream =>
    handleResponseHead state id status headers endStream
  | .responseChunk id piece last =>
    handleResponseChunk state id piece last
  | .responseTrailers id trailers =>
    handleResponseTrailers state id trailers
  | .bodyConsumed id octets =>
    handleBodyConsumed state id octets

/-- End every active stream with the same connection-level failure and mark the connection closed.
Every active stream receives its terminal outcome exactly once; a connection already closed has no
active stream, so a second `failAll` returns no outcome. The open header block and active stream
routings are cleared in the same transition. -/
def failAll (state : State) (error : ServerError) :
    State × Array (UInt32 × Except ServerError Unit) :=
  let active : Array (UInt32 × Except ServerError Unit) :=
    state.streams.keys.toArray.map fun id => (id, .error error)
  let failed : State :=
    { state with
        closed := true
        streams := Std.TreeMap.empty
        pending := none }
  (failed, active)

end Server

end Http.H2
