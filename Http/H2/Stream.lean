/-
  The one-shot HTTP/2 exchange.

  `exchange` drives stream 1 of one connection: the client preface and SETTINGS, the server's
  SETTINGS and its acknowledgement, one GET request as a HEADERS frame with `END_STREAM`, and the
  response HEADERS, DATA, and trailing HEADERS in wire order. It is the retained one-shot entry
  point; the connection-owned `Http.H2.Multiplexer` adds multiple concurrent streams over one
  carrier, while this file keeps the single-stream route and its byte-for-byte behavior. `Http.H2`
  documents both routes and the limits this file implements.

  The request's four pseudo-header fields are `:method` from `Request.method`, `:scheme` from
  `Request.url.scheme` verbatim, `:authority` from `Http.Wire.requestAuthority`, and `:path` from
  `Http.Wire.requestTarget`. A regular field whose name is one of the connection-specific fields
  RFC 9113 §8.2.2 forbids, or the `Host` field that `:authority` replaces, is not sent; every
  other regular field is sent with a lowercased name and its value's octets exactly as stored.
  The request is a single header block and ends the stream, so a request carrying a body or a
  body source is refused, as is a URL without a scheme or authority.

  The response is decoded strictly in frame order with one `Hpack.DynamicTable` threaded from
  block to block, so a later block's dynamic-table reference reads the earlier blocks' state.
  Each HPACK field octet becomes one `Http.Header` carrier character, never a UTF-8 decode, so
  obs-text survives. A block that arrives in HEADERS plus CONTINUATION is assembled before it is
  decoded. A 1xx block before the response head is decoded and skipped, because RFC 9113 has no
  final informational response and no 101 at all; the first non-informational block is the head
  (`:status` and regular fields). A block after the head is the trailers, must carry
  `END_STREAM`, and may not carry a pseudo-header field.

  Flow control is limited to what this fixed exchange needs: the response is read until
  `END_STREAM` on stream 1, no `WINDOW_UPDATE` is sent, and no second stream is opened. A
  connection-level frame that can be ignored is ignored (`WINDOW_UPDATE`, an acknowledged PING,
  an unknown frame type); a PING without `ACK` is answered with a PING acknowledgement. While a
  fragmented header block is pending, only CONTINUATION may arrive: every other frame type,
  including one this exchange would otherwise ignore, is refused as an unexpected frame.
-/
import Http.H2.Connection
import Http.Wire.Head

namespace Http.H2

/-- The only stream this exchange drives (RFC 9113: client-initiated streams are odd). -/
def streamId : UInt32 := 1

/-- The effective header-list limit this exchange gives `Hpack.decodeHeaders`: RFC 9113's decoded
name and value octets plus 32 octets per field. The client's SETTINGS advertises no
`MAX_HEADER_LIST_SIZE`, so this is a local bound rather than a negotiated one; a response above
it is refused as an HPACK header-list failure. -/
def maxHeaderListSize : Nat := 65536

/-- The largest dynamic table size this exchange accepts in a peer's dynamic table size update:
the protocol default the client's SETTINGS leaves in force. -/
def maxHeaderTableSize : Nat := 4096

/-- The number of frames one response may occupy. The healthy exchange uses a handful; the bound
exists so a peer that only sends ignorable frames cannot keep `exchange` reading forever. Each of
those frames is read with `Codec.defaultMaxFrameSize`, so a single inbound frame payload is at
most 16,384 octets. The frame count and that per-frame limit together imply an aggregate
frame-payload bound of 16,777,216 octets (16 MiB) per response, and therefore a finite
response-body cap; no separate body-size parameter is configured. -/
def maxFramesPerExchange : Nat := 1024

/-- A `String`'s characters as octets. `Http.Header` stores one character per octet, so this is
the inverse of `octetCarrier` rather than a UTF-8 encoding. -/
def storedOctets (text : String) : ByteArray :=
  ByteArray.mk (text.toList.map fun c => c.toNat.toUInt8).toArray

/-- Raw octets as `Http.Header`'s one-character-per-octet carrier. A byte above 0x7F becomes the
character of the same code point, so it is not decoded as UTF-8. -/
def octetCarrier (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.map fun byte => Char.ofNat byte.toNat)

/-- The connection-specific request fields RFC 9113 §8.2.2 forbids, plus `Host`, which
`:authority` replaces. A name is matched case-insensitively. -/
private def connectionSpecific (name : String) : Bool :=
  match name with
  | "connection" | "keep-alive" | "proxy-connection" | "transfer-encoding"
  | "upgrade" | "te" | "host" => true
  | _ => false

/-- The request's HPACK field list: the four pseudo-header fields followed by every regular field
that HTTP/2 permits a bodyless route to send. -/
def requestFields (request : Http.Request) : Array Codec.Hpack.HeaderField :=
  let authority := Http.Wire.requestAuthority request.url
  let target := Http.Wire.requestTarget request.url
  let pseudo : Array Codec.Hpack.HeaderField := #[
    ⟨":method".toUTF8, request.method.toString.toUTF8⟩,
    ⟨":scheme".toUTF8, request.url.scheme.toUTF8⟩,
    ⟨":authority".toUTF8, authority.toUTF8⟩,
    ⟨":path".toUTF8, target.toUTF8⟩]
  let regular := request.headers.filterMap fun header =>
    let name := header.name.toLower
    if name.startsWith ":" || connectionSpecific name then
      none
    else
      some (⟨name.toUTF8, storedOctets header.value⟩ : Codec.Hpack.HeaderField)
  pseudo ++ regular

/-- Refuse a request body, which a bodyless route cannot send. The detail names the route, so a
caller sees which route refused the request; the refusal is `ExchangeError.unsupportedRequest`
whatever the route. -/
def refuseBody (request : Http.Request) (detail : String) : Except ExchangeError Unit := do
  match request.bodySource with
  | some _ => throw (.unsupportedRequest detail)
  | none =>
    if !request.body.isEmpty then
      throw (.unsupportedRequest detail)

/-- Refuse a request whose URL cannot be written as an HTTP/2 origin-form request: no scheme, no
authority, a target that is not an origin-form path, an unwritable target, or an authority that
cannot form the `Host` field. -/
def validateRequestTarget (request : Http.Request) : Except ExchangeError Unit := do
  if request.url.scheme.isEmpty then
    throw (.unsupportedRequest "the request URL has no scheme")
  if request.url.host.isEmpty then
    throw (.unsupportedRequest "the request URL has no authority")
  let target := Http.Wire.requestTarget request.url
  if !target.startsWith "/" then
    throw (.unsupportedRequest s!"the request target {reprStr target} is not an origin-form path")
  if target.toList.any (fun c => c == '#' || c.toNat < 0x21 || c.toNat > 0x7E) then
    throw (.unsupportedRequest s!"the request target {reprStr target} is not writable")
  match Http.Header.of? "Host" (Http.Wire.requestAuthority request.url) with
  | .error error =>
    throw (.unsupportedRequest s!"the request authority is not writable: {reprStr error}")
  | .ok _ => pure ()

/-- Refuse a request this single-stream, no-body exchange cannot send, before writing anything. -/
private def validateRequest (request : Http.Request) : Except ExchangeError Unit := do
  refuseBody request "the one-stream exchange sends no request body"
  validateRequestTarget request

/-- A decoded three-digit status value. -/
private def decodeStatus (value : ByteArray) : Except ProtocolError Http.Status := do
  let text := octetCarrier value
  if value.size != 3 || !text.toList.all Http.isDecimalDigit then
    throw (.invalidStatus text)
  match text.toNat? with
  | some code =>
    match Http.Status.ofNat? code with
    | some status => pure status
    | none => throw (.invalidStatus text)
  | none => throw (.invalidStatus text)

/-- One HPACK field as an `Http.Header`, with its octets preserved. -/
private def headerOfField (field : Codec.Hpack.HeaderField) :
    Except ProtocolError Http.Header := do
  match Http.Header.of? (octetCarrier field.name) (octetCarrier field.value) with
  | .ok header => pure header
  | .error error => throw (.invalidHeader error)

/-- The response head: `:status` first, then regular fields. A pseudo-header field other than
`:status`, or one after a regular field, is refused. -/
def parseHead (fields : Array Codec.Hpack.HeaderField) :
    Except ProtocolError (Http.Status × Array Http.Header) := do
  let mut status? : Option Http.Status := none
  let mut headers : Array Http.Header := #[]
  let mut regular := false
  for field in fields do
    let name := octetCarrier field.name
    if name.startsWith ":" then
      if regular then throw (.invalidPseudoField name)
      if name != ":status" then throw (.invalidPseudoField name)
      if status?.isSome then throw (.invalidStatus (octetCarrier field.value))
      status? := some (← decodeStatus field.value)
    else
      regular := true
      headers := headers.push (← headerOfField field)
  match status? with
  | some status => pure (status, headers)
  | none => throw .missingStatus

/-- The trailing block's regular fields. A pseudo-header field may not appear in trailers. -/
def parseTrailers (fields : Array Codec.Hpack.HeaderField) :
    Except ProtocolError (Array Http.Header) := do
  let mut trailers : Array Http.Header := #[]
  for field in fields do
    let name := octetCarrier field.name
    if name.startsWith ":" then throw (.invalidPseudoField name)
    trailers := trailers.push (← headerOfField field)
  pure trailers

/-- The state one response accumulates, in frame order. `table` is the serialized HPACK state
that makes a later block's dynamic-table reference read an earlier block's insertion. -/
private structure Reading where
  table : Codec.Hpack.DynamicTable := .empty
  head : Option (Http.Status × Array Http.Header) := none
  body : Array ByteArray := #[]
  trailers : Array Http.Header := #[]
  complete : Bool := false
  /-- An open header block awaiting CONTINUATION frames. -/
  pending : Option (UInt32 × Bool × ByteArray) := none

/-- Decode one complete header block and apply it as the response head or the trailers. -/
private def applyHeaderBlock (state : Reading) (block : ByteArray) (endStream : Bool) :
    Except ExchangeError Reading := do
  let decoded ←
    match Codec.Hpack.decodeHeaders (Codec.Bytes.Slice.ofByteArray block)
        maxHeaderListSize state.table maxHeaderTableSize with
    | .error error => throw (.hpack error)
    | .ok decoded => pure decoded
  let (fields, table) := decoded
  let state := { state with table }
  match state.head with
  | none =>
    match parseHead fields with
    | .error error => throw (.protocol error)
    | .ok (status, headers) =>
      if status.code == 101 then
        -- RFC 9113 §8.1: HTTP/2 has no 101 response.
        throw (.protocol (.invalidStatus "101"))
      else if status.isInformational then
        -- A 1xx block describes the response but is not it; the final head follows.
        if endStream then
          throw (.protocol (.unexpectedFrame .headers streamId))
        else
          pure state
      else
        pure { state with head := some (status, headers), complete := endStream }
  | some _ =>
    if !endStream then throw (.protocol .trailersWithoutEndStream)
    match parseTrailers fields with
    | .error error => throw (.protocol error)
    | .ok trailers => pure { state with trailers, complete := true }

/-- Handle one received frame when no fragmented header block is pending. A frame this exchange
can ignore leaves the state unchanged; a refusal returns before anything else is read. -/
private def stepFrame (carrier : Carrier) (state : Reading) (frame : Codec.Frame) :
    IO (Except ExchangeError Reading) := do
  match frame.frameType with
  | .settings =>
    if Codec.Flags.has frame.flags Codec.Flags.ack then
      pure (.ok state)
    else
      match Codec.Settings.decode frame with
      | .error error => pure (.error (.protocol (.malformedSettings error)))
      | .ok settings =>
        match forbiddenSetting? settings with
        | some error => pure (.error (.protocol error))
        | none =>
          match ← sendFrame carrier Codec.Settings.ackFrame Codec.defaultMaxFrameSize with
          | .error error => pure (.error error)
          | .ok () => pure (.ok state)
  | .ping =>
    if Codec.Flags.has frame.flags Codec.Flags.ack then
      pure (.ok state)
    else if frame.payload.size != 8 then
      pure (.error (.protocol (.invalidFramePayload .ping frame.payload.size)))
    else
      let ack : Codec.Frame := ⟨.ping, Codec.Flags.ack, 0, frame.payload⟩
      match ← sendFrame carrier ack Codec.defaultMaxFrameSize with
      | .error error => pure (.error error)
      | .ok () => pure (.ok state)
  | .goAway =>
    pure (.error (.protocol (goAwayRefusal frame)))
  | .rstStream =>
    if frame.streamId != streamId then
      pure (.error (.protocol (.unexpectedFrame .rstStream frame.streamId)))
    else if frame.payload.size != 4 then
      pure (.error (.protocol (.invalidFramePayload .rstStream frame.payload.size)))
    else
      pure (.error (.protocol (.reset (readUInt32 frame.payload 0))))
  | .headers =>
    if frame.streamId != streamId || state.pending.isSome || state.complete then
      pure (.error (.protocol (.unexpectedFrame .headers frame.streamId)))
    else
      match Codec.applicationPayload? frame with
      | .error error => pure (.error (.protocol (.malformedFrame error)))
      | .ok block =>
        let endStream := Codec.Flags.has frame.flags Codec.Flags.endStream
        if Codec.Flags.has frame.flags Codec.Flags.endHeaders then
          match applyHeaderBlock state block endStream with
          | .error error => pure (.error error)
          | .ok next => pure (.ok next)
        else
          pure (.ok { state with pending := some (streamId, endStream, block) })
  | .continuation =>
    if frame.streamId != streamId then
      pure (.error (.protocol (.unexpectedFrame .continuation frame.streamId)))
    else
      match state.pending with
      | none => pure (.error (.protocol (.unexpectedContinuation frame.streamId)))
      | some (pendingStream, endStream, block) =>
        if pendingStream != frame.streamId then
          pure (.error (.protocol (.unexpectedContinuation frame.streamId)))
        else
          let block := block ++ frame.payload
          if Codec.Flags.has frame.flags Codec.Flags.endHeaders then
            let state := { state with pending := none }
            match applyHeaderBlock state block endStream with
            | .error error => pure (.error error)
            | .ok next => pure (.ok next)
          else
            pure (.ok { state with pending := some (pendingStream, endStream, block) })
  | .data =>
    if frame.streamId != streamId || state.pending.isSome
        || state.head.isNone || state.complete then
      pure (.error (.protocol (.unexpectedFrame .data frame.streamId)))
    else
      match Codec.applicationPayload? frame with
      | .error error => pure (.error (.protocol (.malformedFrame error)))
      | .ok bytes =>
        let complete := Codec.Flags.has frame.flags Codec.Flags.endStream
        pure (.ok { state with body := state.body.push bytes, complete })
  | .windowUpdate =>
    if frame.payload.size != 4 then
      pure (.error (.protocol (.invalidFramePayload .windowUpdate frame.payload.size)))
    else if frame.streamId == 0 || frame.streamId == streamId then
      pure (.ok state)
    else
      pure (.error (.protocol (.unexpectedFrame .windowUpdate frame.streamId)))
  | .priority =>
    if frame.payload.size != 5 then
      pure (.error (.protocol (.invalidFramePayload .priority frame.payload.size)))
    else if frame.streamId == streamId then
      pure (.ok state)
    else
      pure (.error (.protocol (.unexpectedFrame .priority frame.streamId)))
  | .pushPromise =>
    pure (.error (.protocol (.unexpectedFrame .pushPromise frame.streamId)))
  | .unknown _ =>
    pure (.ok state)

/-- Handle one received frame and return the next state. While a fragmented header block is
pending, only CONTINUATION may arrive (RFC 9113 §6.2): every other frame type, including one
this exchange would otherwise ignore, is refused before it is processed. -/
private def step (carrier : Carrier) (state : Reading) (frame : Codec.Frame) :
    IO (Except ExchangeError Reading) := do
  if state.pending.isSome && frame.frameType != .continuation then
    pure (.error (.protocol (.unexpectedFrame frame.frameType frame.streamId)))
  else
    stepFrame carrier state frame

/-- Read frames until stream 1 ends, then assemble the result. The bound is structural: every
ignorable frame spends one unit, so a peer that sends only ignorable frames is refused instead
of being read forever. -/
private def readResponse (carrier : Carrier) :
    IO (Except ExchangeError Result) := do
  let rec go (state : Reading) (fuel : Nat) : IO (Except ExchangeError Result) := do
    if state.complete then
      match state.head with
      | some (status, headers) =>
        pure (.ok {
          status
          headers
          body := concatByteArrays state.body
          trailers := state.trailers })
      | none => pure (.error (.protocol .missingStatus))
    else if _hfuel : fuel = 0 then
      pure (.error (.protocol (.tooManyFrames maxFramesPerExchange)))
    else
      match ← readFrame carrier Codec.defaultMaxFrameSize with
      | .error error => pure (.error error)
      | .ok frame =>
        match ← step carrier state frame with
        | .error error => pure (.error error)
        | .ok next => go next (fuel - 1)
  termination_by fuel
  decreasing_by omega
  go {} maxFramesPerExchange

/-- Send one request over stream 1 of the caller's connection and read its response.

The wire sequence is: the client preface and client SETTINGS; the server's SETTINGS, which is
acknowledged; the request HEADERS with `END_HEADERS` and `END_STREAM`; then the response frames.
A local preflight validation refusal happens before any setup write. A request header block
larger than the server's advertised frame limit is refused after the preface and client SETTINGS
have been sent and the server's initial SETTINGS has been acknowledged; no further bytes are
written after that refusal. The carrier stays the caller's: this function neither closes it nor
sends a GOAWAY or RST_STREAM; a peer's GOAWAY or RST_STREAM is reported as a typed error. -/
def exchange (carrier : Carrier) (request : Http.Request) :
    IO (Except ExchangeError Result) := do
  match validateRequest request with
  | .error error => pure (.error error)
  | .ok () =>
    let block :=
      (Codec.Hpack.encodeHeaderList (requestFields request)
        Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
    match ← sendPreface carrier with
    | .error error => pure (.error error)
    | .ok () =>
      match ← readInitialSettings carrier with
      | .error error => pure (.error error)
      | .ok server =>
        if block.size > server.maxFrameSize then
          let detail :=
            s!"the request header block is {block.size} octets, above the server's "
              ++ s!"{server.maxFrameSize}-octet frame limit"
          pure (.error (.unsupportedRequest detail))
        else
          let headers : Codec.Frame :=
            ⟨.headers,
              Codec.Flags.union Codec.Flags.endStream Codec.Flags.endHeaders,
              streamId, block⟩
          match ← sendFrame carrier headers server.maxFrameSize with
          | .error error => pure (.error error)
          | .ok () => readResponse carrier

end Http.H2
