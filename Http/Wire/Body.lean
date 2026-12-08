/-
  Response-head parsing, body framing, and the incremental decoder.

  The decoder is one pure, total transition: bytes in, exactly one of "need more", "here are body
  bytes", "the body ended", or a typed error out. It retains only the unfinished line it is
  reading — the head prefix, a chunk-size line, a chunk-data terminator, or a trailer field —
  and never more than the caller's `Limits.maxHeadBytes`. Body bytes leave as data outcomes and
  are not retained.

  A request body is framed from its head's `Content-Length` or `Transfer-Encoding` fields and
  consumed by the same chunk scanner. Its decoder has no head to read and no close to wait for, so
  bytes after the body are returned as the next request's rather than refused as trailing.

  The head and the decoder share this module because the decoder must recognize the head it
  parses. `Http.Wire.Head` exposes the complete-head and request-head entry points on top of it.
-/
import Http.Value
import Http.Wire.Types

namespace Http.Wire

open Http

/-! ## Byte helpers -/

/-- Whether two bytes at `i` are CRLF. -/
def isCrlfAt (b : ByteArray) (i : Nat) : Bool :=
  i + 1 < b.size && b.get! i == 13 && b.get! (i + 1) == 10

/-- The index of the first CRLFCRLF at or after `start`, which is where a head ends. -/
def findHeadEnd (b : ByteArray) (start : Nat := 0) : Option Nat := Id.run do
  let mut i := start
  while i + 3 < b.size do
    if isCrlfAt b i && isCrlfAt b (i + 2) then
      return some i
    i := i + 1
  return none

/-- The index of the first CRLF at or after `start`, which is where one line ends. -/
def findCrlf (b : ByteArray) (start : Nat := 0) : Option Nat := Id.run do
  let mut i := start
  while i + 1 < b.size do
    if isCrlfAt b i then
      return some i
    i := i + 1
  return none

/-- Split on CRLF. A trailing CRLF yields a final empty piece. -/
def splitCrlf (b : ByteArray) : Array ByteArray := Id.run do
  let mut acc : Array ByteArray := #[]
  let mut start := 0
  let mut i := 0
  while i + 1 < b.size do
    if isCrlfAt b i then
      acc := acc.push (b.extract start i)
      start := i + 2
      i := i + 2
    else
      i := i + 1
  acc := acc.push (b.extract start b.size)
  return acc

/-- Whether a line feed appears without a preceding carriage return. -/
def hasBareLf (b : ByteArray) : Bool := Id.run do
  let mut i := 0
  while i < b.size do
    if b.get! i == 10 && (i == 0 || b.get! (i - 1) != 13) then
      return true
    i := i + 1
  return false

/-- Concatenate body pieces in one pass, so a chunked body is not copied once per chunk. -/
def concatBytes (pieces : Array ByteArray) : ByteArray :=
  ByteArray.mk ((pieces.toList.map (fun piece => piece.toList)).flatten.toArray)

/-- Parse a hexadecimal chunk size, ignoring a chunk extension. -/
def toHexNat? (s : String) : Option Nat :=
  let digit (c : Char) : Option Nat :=
    let n := c.toNat
    if 48 ≤ n && n ≤ 57 then some (n - 48)
    else if 97 ≤ n && n ≤ 102 then some (n - 87)
    else if 65 ≤ n && n ≤ 70 then some (n - 55)
    else none
  let rec go (cs : List Char) (acc : Nat) : Option Nat :=
    match cs with
    | [] => some acc
    | c :: rest =>
      match digit c with
      | some d => go rest (acc * 16 + d)
      | none => none
  if s.isEmpty then none else go s.toList 0

/-! ## Field lines and status lines -/

/-- The index of the first `target` byte at or after `start`. -/
private def findByte (b : ByteArray) (target : UInt8) (start : Nat := 0) : Option Nat := Id.run do
  let mut i := start
  while i < b.size do
    if b.get! i == target then
      return some i
    i := i + 1
  return none

/-- An ASCII decimal digit byte. -/
private def isDecimalByte (b : UInt8) : Bool :=
  let n := b.toNat
  48 ≤ n && n ≤ 57

/-- A token byte (RFC 9110 §5.6.2), tested on the byte's code point. -/
private def isTokenByte (b : UInt8) : Bool :=
  isTokenChar (Char.ofNat b.toNat)

/-- A field-value octet (RFC 9110 §5.5): HTAB, SP, VCHAR, or obs-text. -/
private def isFieldValueByte (b : UInt8) : Bool :=
  isFieldValueChar (Char.ofNat b.toNat)

/-- Optional whitespace at a field value's edge: SP or HTAB only. -/
private def isOptionalWhitespaceByte (b : UInt8) : Bool :=
  b == 32 || b == 9

/-- Trim only SP and HTAB from both ends of a field value. Bytes other than those two are
content, so a control octet at an edge is still malformed rather than trimmed away. -/
private def trimFieldWhitespace (bytes : ByteArray) : ByteArray := Id.run do
  let mut start := 0
  let mut stop := bytes.size
  while start < stop && isOptionalWhitespaceByte (bytes.get! start) do
    start := start + 1
  while start < stop && isOptionalWhitespaceByte (bytes.get! (stop - 1)) do
    stop := stop - 1
  return bytes.extract start stop

/-- Field octets as the one-character-per-octet carrier `Header.value` stores: each octet
becomes the character of the same code point. No UTF-8 decoding happens, so a raw obs-text octet
such as `0x80` stays `0x80` rather than becoming its two-octet UTF-8 spelling. -/
private def octetsToFieldText (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.map fun b => Char.ofNat b.toNat)

/-- Decode bytes for an error diagnostic: valid UTF-8 text is preserved, and other bytes render
as their decimal values so the diagnostic still names what arrived. -/
private def bytesText (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some s => s
  | none => String.intercalate " " (bytes.toList.map fun b => toString b.toNat)

/-- Parse one field line from its raw octets. A line starting with SP or HTAB is obsolete line
folding (RFC 9112 §5.2), which is refused rather than joined. The name must be a token; the raw
value is validated before its surrounding whitespace is trimmed, so a control octet at the edge
of a value is malformed rather than optional whitespace. The remaining value octets map
one-to-one to `Header.value` characters. -/
private def parseHeaderLineBytes (line : ByteArray) : Except WireError Header := do
  if line.size == 0 then
    throw (.malformedFieldLine "an empty line inside the response head")
  if isOptionalWhitespaceByte (line.get! 0) then
    throw .obsFold
  let (nameBytes, valueBytes) ←
    match findByte line 58 with
    | some colon => pure (line.extract 0 colon, line.extract (colon + 1) line.size)
    | none =>
      throw (.malformedFieldLine s!"a field line has no colon: {reprStr (bytesText line)}")
  if nameBytes.size == 0 then
    throw (.malformedFieldLine s!"a field line has an empty name: {reprStr (bytesText line)}")
  if !nameBytes.toList.all isTokenByte then
    throw (.malformedFieldLine s!"a field name is not a token: {reprStr (bytesText nameBytes)}")
  if !valueBytes.toList.all isFieldValueByte then
    throw (.malformedFieldLine
      s!"a field value carries a control character: {reprStr (bytesText line)}")
  let value := octetsToFieldText (trimFieldWhitespace valueBytes)
  match Header.of? (octetsToFieldText nameBytes) value with
  | .error .emptyName =>
    throw (.malformedFieldLine s!"a field line has an empty name: {reprStr (bytesText line)}")
  | .error (.nonTokenName n) =>
    throw (.malformedFieldLine s!"a field name is not a token: {reprStr n}")
  | .error (.controlInValue n) =>
    throw (.malformedFieldLine s!"a field value carries a control character: {reprStr n}")
  | .ok header => pure header

/-- Parse one field line whose text is its octets' UTF-8 encoding. -/
def parseHeaderLine (line : String) : Except WireError Header :=
  parseHeaderLineBytes line.toUTF8

/-- A reason-phrase byte (RFC 9112 §4): HTAB, SP, VCHAR, or obs-text. Every other control
character, including NUL and DEL, is outside the grammar. -/
private def isReasonPhraseByte (b : UInt8) : Bool :=
  let n := b.toNat
  n == 9 || n == 32 || (33 ≤ n && n ≤ 126) || (128 ≤ n && n ≤ 255)

/-- Parse a status line from its bytes. RFC 9112 §4 defines
`status-line = HTTP-version SP status-code SP [ reason-phrase ] CRLF`, where the separator after
the status code is present even when the reason phrase is empty and
`reason-phrase = *( HTAB / SP / VCHAR / obs-text )`. The reason phrase is validated as bytes, so
a raw obs-text octet that is not UTF-8 is content rather than a decoding failure. The status code
is exactly three ASCII digits; a run of digits of any other length, and a non-digit, are malformed
spelling rather than a value to normalize. The version grammar admits the textual `HTTP/2` and
`HTTP/3` status lines because a curl dump can carry them; that is version spelling only and does
not claim HTTP/2 or HTTP/3 framing. -/
private def parseStatusLineBytes (line : ByteArray) : Except WireError (Version × Status) := do
  let versionEnd ←
    match findByte line 32 with
    | some i => pure i
    | none =>
      throw (.malformedStatusLine s!"the status line has no version separator: {reprStr (bytesText line)}")
  let version ←
    match String.fromUTF8? (line.extract 0 versionEnd) with
    | none => throw (.malformedStatusLine "the status-line version token is not UTF-8")
    | some token =>
      match Version.ofString? token with
      | some v => pure v
      | none => throw (.invalidVersion token)
  let codeStart := versionEnd + 1
  let separator? := findByte line 32 codeStart
  let codeBytes := line.extract codeStart (Option.getD separator? line.size)
  if codeBytes.size != 3 || !codeBytes.toList.all isDecimalByte then
    throw (.invalidStatusCode (bytesText codeBytes))
  let code ←
    match String.fromUTF8? codeBytes with
    | some s => pure s
    | none => throw (.invalidStatusCode (bytesText codeBytes))
  let status ←
    match code.toNat? with
    | none => throw (.invalidStatusCode code)
    | some n =>
      match Status.ofNat? n with
      | some status => pure status
      | none => throw (.statusOutOfRange n)
  let reasonStart ←
    match separator? with
    | some i => pure (i + 1)
    | none => throw (.malformedStatusLine "the status line has no separator after the status code")
  if !(line.extract reasonStart line.size).toList.all isReasonPhraseByte then
    throw (.malformedStatusLine
      s!"the reason phrase carries a control character: {reprStr (bytesText line)}")
  pure (version, status)

/-- Parse a status line from text through the byte parser. -/
def parseStatusLine (line : String) : Except WireError (Version × Status) :=
  parseStatusLineBytes line.toUTF8

/-- Parse one complete head block: the status line, the field lines, and the terminating empty
line. The block must end with CRLFCRLF. -/
def parseHeadBlock (limits : Limits) (block : ByteArray) : Except WireError ResponseHead := do
  if block.size < 4 then
    throw (.malformedHead "a response head is shorter than its terminating CRLFCRLF")
  if !(isCrlfAt block (block.size - 4) && isCrlfAt block (block.size - 2)) then
    throw (.malformedHead "a response head does not end with CRLFCRLF")
  let lines := splitCrlf (block.extract 0 (block.size - 4))
  if lines.isEmpty then
    throw (.malformedStatusLine "a response head has no status line")
  let fieldCount := lines.size - 1
  if fieldCount > limits.maxHeaderFields then
    throw (.tooManyHeaderFields limits.maxHeaderFields)
  let (version, status) ← parseStatusLineBytes (lines.getD 0 .empty)
  let headers ← (lines.extract 1 lines.size).mapM fun line => parseHeaderLineBytes line
  pure { version, status, headers }

/-! ## Body framing -/

/-- Every value a header carries for `name`, compared case-insensitively. -/
def headerValues (headers : Array Header) (name : String) : Array String :=
  headers.filterMap fun h => if h.nameEq name then some h.value else none

/-- The first value a header carries for `name`, compared case-insensitively. -/
def headerValue? (headers : Array Header) (name : String) : Option String :=
  (headerValues headers name)[0]?

/-- The transfer codings a `Transfer-Encoding` field section declares: each field value split on
commas, each coding trimmed and lowercased, in received order. -/
private def parseTransferCodings (values : Array String) : List String :=
  values.toList.flatMap fun value =>
    (value.splitOn ",").map fun coding => coding.trimAscii.toString.toLower

/-- Whether a declared coding list is one this library decodes in a response: exactly `chunked`,
or the obsolete `identity, chunked` some peers still emit. Any other list — another coding, a
repeated `chunked`, or `chunked` that is not the final coding — is refused, because the body's
length cannot be decided from it. -/
private def responseChunkedTransferCoding? (codings : List String) : Bool :=
  match codings with
  | ["chunked"] => true
  | ["identity", "chunked"] => true
  | _ => false

/-- Whether a declared coding list is one this library decodes in a request: exactly `chunked`.
The obsolete `identity` prefix is accepted for a response only, so a request that carries it is
refused along with every other list that is not the single coding. -/
private def requestChunkedTransferCoding? (codings : List String) : Bool :=
  match codings with
  | ["chunked"] => true
  | _ => false

/-- The body framing the message announces, or why it is ambiguous: at most one `Content-Length`,
a decimal value, no `Content-Length` together with `Transfer-Encoding`, and transfer codings that
are exactly one `chunked` (an obsolete `identity` may precede it). Any other coding is refused
because this library does not decode it, and a repeated `chunked` is refused because the framing
would be ambiguous (RFC 9112 §6.3, §7).

The framing is validated before the no-body cases are considered. A response that announces
contradictory framing is refused even where no body will be read.

An interim response never carries a final body: statuses 100 through 199 select `.noBody`, and
`.untilClose` is never selected for one. `101 Switching Protocols` is refused outright with
`.unsupportedProtocolSwitch` rather than framed, because this package does not implement a
protocol upgrade. -/
def framingFor (method : Method) (status : Status) (headers : Array Header) :
    Except WireError BodyFraming := do
  let contentLengths := headerValues headers "content-length"
  let transferCodings := headerValues headers "transfer-encoding"
  if contentLengths.size > 1 then
    throw .duplicateContentLength
  let length? ←
    match contentLengths[0]? with
    | none => pure none
    | some text =>
      let trimmed := text.trimAscii.toString
      if !isDecimal trimmed then
        throw (.invalidContentLength text)
      else
        match trimmed.toNat? with
        | some n => pure (some n)
        | none => throw (.invalidContentLength text)
  let chunked ←
    if transferCodings.isEmpty then
      pure false
    else
      match length? with
      | some _ => throw .conflictingFraming
      | none =>
        let codings := parseTransferCodings transferCodings
        if responseChunkedTransferCoding? codings then pure true
        else throw (.unsupportedTransferCoding codings.toArray)
  if status.code == 101 then
    throw .unsupportedProtocolSwitch
  else if method == .head || status.isNoBody || status.isInformational then
    pure .noBody
  else if chunked then
    pure .chunked
  else
    match length? with
    | some n => pure (.fixed n)
    | none => pure .untilClose

/-! ## Recognizing one head -/

/-- What a scan for one head found. -/
inductive HeadProgress where
  /-- The head is complete; `rest` is the input after its terminating CRLFCRLF. -/
  | complete (head : ResponseHead) (rest : ByteArray)
  /-- The input ended inside the head; `retained` is what has arrived. -/
  | incomplete (retained : ByteArray)

/-- Recognize one head in `bytes`, enforcing the head-byte bound and the CRLF line grammar. -/
def scanHead (limits : Limits) (bytes : ByteArray) : Except WireError HeadProgress :=
  match findHeadEnd bytes with
  | some idx =>
    let size := idx + 4
    if size > limits.maxHeadBytes then
      .error (.headTooLarge limits.maxHeadBytes)
    else if hasBareLf (bytes.extract 0 size) then
      .error .bareLf
    else
      match parseHeadBlock limits (bytes.extract 0 size) with
      | .error e => .error e
      | .ok head => .ok (.complete head (bytes.extract size bytes.size))
  | none =>
    if bytes.size > limits.maxHeadBytes then
      .error (.headTooLarge limits.maxHeadBytes)
    else if hasBareLf bytes then
      .error .bareLf
    else
      .ok (.incomplete bytes)

/-- The offset in `bytes` where the final response head starts. Every complete informational
head before it is validated and skipped: its framing is checked, and `101 Switching Protocols` is
refused through `framingFor`, so an interim head is never scanned as the response. The offset
returned for an unfinished tail is the start of the final head's incomplete prefix, which is the
only bytes a continuation may retain. -/
private def finalHeadStart (limits : Limits) (method : Method) (bytes : ByteArray) :
    Except WireError Nat := Id.run do
  let mut start := 0
  while true do
    match findHeadEnd bytes start with
    | none => return .ok start
    | some idx =>
      match scanHead limits (bytes.extract start (idx + 4)) with
      | .error e => return .error e
      | .ok (.incomplete _) => return .ok start
      | .ok (.complete head _) =>
        match framingFor method head.status head.headers with
        | .error e => return .error e
        | .ok _ =>
          if head.status.isInformational then
            start := idx + 4
          else
            return .ok start
  return .error (.malformedFraming "the head scan stopped without a result")

/-! ## Decoder state and outcomes -/

/-- Where the incremental decoder is. -/
inductive DecoderPhase where
  /-- Reading the response head. -/
  | head
  /-- Reading a Content-Length body; `remaining` bytes are still owed. -/
  | fixed (remaining : Nat)
  /-- Reading a chunk-size line. -/
  | chunkSize
  /-- Reading chunk data; `remaining` bytes are still owed in this chunk. -/
  | chunkData (remaining : Nat)
  /-- Reading the CRLF that ends chunk data. -/
  | chunkDataEnd
  /-- Reading trailer fields until an empty line. -/
  | trailers
  /-- Reading a body that runs to the end of the connection. -/
  | untilClose
  /-- The body ended; the next transition reports the trailer section. -/
  | complete
  /-- The decoder is done and absorbing. -/
  | terminal
deriving Repr, BEq, DecidableEq

/-- The decoder's continuation state. `retainedHead` holds the bytes of an unfinished line — the
head prefix, a chunk-size line, a chunk-data terminator, or a trailer field — and is never larger
than `Limits.maxHeadBytes`. The parsed head is delivered to the caller through `head?` on the
state carried by an outcome. -/
structure DecoderState where
  /-- The request method, which decides a HEAD response's no-body framing. -/
  method : Method := .get
  /-- Where the decoder is. -/
  phase : DecoderPhase := .head
  /-- The unfinished line's bytes, and nothing else. -/
  retainedHead : ByteArray := .empty
  /-- The parsed response head, once one has completed. -/
  head? : Option ResponseHead := none
  /-- Trailer fields accumulated so far. -/
  trailers : Array Header := #[]

namespace DecoderState

/-- A decoder at the start of a response to a `GET` request. Use `initialFor` for another
method. -/
def initial : DecoderState := {}

/-- A decoder at the start of a response to `method`. -/
def initialFor (method : Method) : DecoderState := { method }

/-- A terminal state with no retained head. An empty later input repeats the terminal
observation; any later byte is refused as trailing. -/
def terminal : DecoderState := { phase := .terminal }

end DecoderState

/-- One transition's result. The head, when it has just completed, is on the successor state of
`.needMore` or `.data`; `.terminal` and `.error` carry no successor. -/
inductive DecodeOutcome where
  /-- The input ended before the current line or framing unit completed. -/
  | needMore (next : DecoderState)
  /-- Body bytes, and the state to continue from. The bytes are empty only when a head has just
  become available and the message has nothing to emit before completing. -/
  | data (bytes : ByteArray) (next : DecoderState)
  /-- The body ended; the trailer fields, empty when there were none. -/
  | terminal (trailers : Array Header)
  /-- The input is not a message this framing accepts. -/
  | error (error : WireError)

namespace DecodeOutcome

/-- The successor state of `.needMore` and `.data`; none for `.terminal` and `.error`. -/
def nextState? : DecodeOutcome → Option DecoderState
  | .needMore next => some next
  | .data _ next => some next
  | .terminal _ => none
  | .error _ => none

/-- The body bytes of a `.data` outcome; empty for every other outcome. -/
def emittedBody : DecodeOutcome → ByteArray
  | .data bytes _ => bytes
  | _ => .empty

end DecodeOutcome

namespace Decoder

/-- Read a Content-Length body. Every byte in `input` is body, and bytes beyond the declared
length in the same input are refused rather than silently discarded. -/
def stepFixed (state : DecoderState) (remaining : Nat) (input : ByteArray) : DecodeOutcome :=
  if remaining == 0 then
    if input.size == 0 then
      .data .empty { state with phase := .complete }
    else
      .error (.trailingBytes input.size)
  else if input.size == 0 then
    .needMore { state with phase := .fixed remaining, retainedHead := .empty }
  else if input.size > remaining then
    .error (.trailingBytes (input.size - remaining))
  else
    let next := { state with
      phase := if input.size == remaining then .complete else .fixed (remaining - input.size)
      retainedHead := .empty }
    .data input next

/-- Read a body that runs to the end of the connection. Completion is reported by
`Decoder.endOfInput`. -/
def stepUntilClose (state : DecoderState) (input : ByteArray) : DecodeOutcome :=
  if input.size == 0 then
    .needMore { state with phase := .untilClose, retainedHead := .empty }
  else
    .data input { state with phase := .untilClose, retainedHead := .empty }

/-- What one pass over the chunked body found. -/
inductive ChunkScan where
  /-- The input ended inside a chunk-size line, a chunk-data terminator, or a trailer field. -/
  | needMore (phase : DecoderPhase) (retained : ByteArray) (pieces : Array ByteArray)
      (trailers : Array Header)
  /-- The terminal chunk and its trailer section completed; `stop` is the index after it. -/
  | finished (stop : Nat) (pieces : Array ByteArray) (trailers : Array Header)
  /-- The chunked grammar was violated. -/
  | failed (error : WireError)

/-- Consume the chunked body in `bytes` from `start`. It stops at the terminal chunk, at an
incomplete line, or at an error, and returns the body pieces decoded so far. -/
def chunkScan (limits : Limits) (bytes : ByteArray) (start : Nat)
    (phase : DecoderPhase) (trailers : Array Header) (pieces : Array ByteArray) : ChunkScan :=
  Id.run do
    let mut start := start
    let mut phase := phase
    let mut trailers := trailers
    let mut pieces := pieces
    while true do
      match phase with
      | .chunkSize =>
        match findCrlf bytes start with
        | none =>
          let retained := bytes.extract start bytes.size
          if retained.size > limits.maxHeadBytes then
            return .failed (.lineTooLarge limits.maxHeadBytes)
          return .needMore .chunkSize retained pieces trailers
        | some idx =>
          let lineBytes := bytes.extract start idx
          match String.fromUTF8? lineBytes with
          | none => return .failed (.invalidChunkSize "<non-UTF-8 chunk size>")
          | some line =>
            let sizeText := (line.splitOn ";").headD "" |>.trimAscii.toString
            match toHexNat? sizeText with
            | none => return .failed (.invalidChunkSize line)
            | some 0 =>
              start := idx + 2
              phase := .trailers
            | some n =>
              start := idx + 2
              phase := .chunkData n
      | .chunkData remaining =>
        if remaining == 0 then
          return .failed (.invalidChunkSize "0")
        else if start >= bytes.size then
          return .needMore (.chunkData remaining) .empty pieces trailers
        else
          let take := min remaining (bytes.size - start)
          pieces := pieces.push (bytes.extract start (start + take))
          start := start + take
          if take == remaining then
            phase := .chunkDataEnd
          else
            phase := .chunkData (remaining - take)
      | .chunkDataEnd =>
        if start >= bytes.size then
          return .needMore .chunkDataEnd .empty pieces trailers
        else if bytes.get! start != 13 then
          return .failed .chunkDataNotCrlf
        else if start + 1 >= bytes.size then
          let retained := bytes.extract start bytes.size
          if retained.size > limits.maxHeadBytes then
            return .failed (.lineTooLarge limits.maxHeadBytes)
          return .needMore .chunkDataEnd retained pieces trailers
        else if bytes.get! (start + 1) != 10 then
          return .failed .chunkDataNotCrlf
        else
          start := start + 2
          phase := .chunkSize
      | .trailers =>
        match findCrlf bytes start with
        | none =>
          let retained := bytes.extract start bytes.size
          if retained.size > limits.maxHeadBytes then
            return .failed (.lineTooLarge limits.maxHeadBytes)
          return .needMore .trailers retained pieces trailers
        | some idx =>
          if idx == start then
            return .finished (idx + 2) pieces trailers
          else
            let lineBytes := bytes.extract start idx
            match parseHeaderLineBytes lineBytes with
            | .error e => return .failed e
            | .ok header =>
              if trailers.size >= limits.maxHeaderFields then
                return .failed (.tooManyHeaderFields limits.maxHeaderFields)
              trailers := trailers.push header
              start := idx + 2
      | _ =>
        return .failed (.malformedFraming
          "the chunked decoder is in a phase outside the chunk grammar")
    return .failed (.malformedFraming "the chunked decoder stopped without a result")

/-- Read a chunked body from `state`. The head has already completed, so the first outcome for a
body with no data is a `.data` with empty bytes, which carries the head on its successor. -/
def stepChunked (limits : Limits) (state : DecoderState) (input : ByteArray) : DecodeOutcome :=
  let bytes := state.retainedHead ++ input
  let base := { state with retainedHead := .empty }
  match chunkScan limits bytes 0 state.phase state.trailers #[] with
  | .failed e => .error e
  | .finished stop pieces trailers =>
    if stop < bytes.size then
      .error (.trailingBytes (bytes.size - stop))
    else
      let data := concatBytes pieces
      let next := { base with phase := .complete, trailers := trailers }
      if data.size == 0 then .data .empty next else .data data next
  | .needMore phase retained pieces trailers =>
    if retained.size > limits.maxHeadBytes then
      .error (.lineTooLarge limits.maxHeadBytes)
    else
      let data := concatBytes pieces
      let next := { base with phase := phase, retainedHead := retained, trailers := trailers }
      if data.size == 0 then .needMore next else .data data next

/-- Read the final response head, then choose the body framing and read whatever body bytes the
same input carries. Complete informational heads before the final one — 100 through 199, except
`101 Switching Protocols`, which is refused — are validated and discarded: they are not exposed
through `head?`, their bytes are not retained, and they are never emitted as body. The final head
that completes in this transition is delivered on the successor state of the returned
`.needMore` or `.data`, never on `.terminal`, so the caller always sees it. -/
def stepHead (limits : Limits) (state : DecoderState) (input : ByteArray) : DecodeOutcome :=
  let bytes := state.retainedHead ++ input
  match finalHeadStart limits state.method bytes with
  | .error e => .error e
  | .ok start =>
    match scanHead limits (bytes.extract start bytes.size) with
    | .error e => .error e
    | .ok (.incomplete retained) =>
      .needMore { state with retainedHead := retained }
    | .ok (.complete head rest) =>
      let next := { state with retainedHead := .empty, head? := some head }
      match framingFor state.method head.status head.headers with
      | .error e => .error e
      | .ok framing =>
        match framing with
        | .noBody =>
          if rest.size == 0 then
            .data .empty { next with phase := .complete }
          else
            .error (.trailingBytes rest.size)
        | .fixed 0 =>
          if rest.size == 0 then
            .data .empty { next with phase := .complete }
          else
            .error (.trailingBytes rest.size)
        | .fixed n => stepFixed { next with phase := .fixed n } n rest
        | .chunked => stepChunked limits { next with phase := .chunkSize, trailers := #[] } rest
        | .untilClose => stepUntilClose next rest

/-- The decoder's one transition. A terminal state returns `.terminal #[]` for empty input and
refuses any later byte as trailing. A `.complete` state reports its trailer section once; bytes
arriving after the message ended are refused rather than discarded. -/
def step (limits : Limits) (state : DecoderState) (input : ByteArray) : DecodeOutcome :=
  match state.phase with
  | .terminal =>
    if input.size == 0 then .terminal #[]
    else .error (.trailingBytes input.size)
  | .complete =>
    if input.size == 0 then .terminal state.trailers
    else .error (.trailingBytes input.size)
  | .head => stepHead limits state input
  | .fixed remaining => stepFixed state remaining input
  | .untilClose => stepUntilClose state input
  | .chunkSize => stepChunked limits state input
  | .chunkData _ => stepChunked limits state input
  | .chunkDataEnd => stepChunked limits state input
  | .trailers => stepChunked limits state input

/-- The transition the peer's end of input causes. A close-delimited body completes here; every
other incomplete framing is a typed error. -/
def endOfInput (state : DecoderState) : DecodeOutcome :=
  match state.phase with
  | .terminal => .terminal #[]
  | .complete => .terminal state.trailers
  | .head => .error .headIncomplete
  | .fixed 0 => .terminal #[]
  | .fixed remaining => .error (.bodyTooShort remaining)
  | .untilClose => .terminal #[]
  | .chunkSize => .error .chunkIncomplete
  | .chunkData _ => .error .chunkIncomplete
  | .chunkDataEnd => .error .chunkIncomplete
  | .trailers => .error .chunkIncomplete

end Decoder

/-! ## Request body framing and decoding -/

/-- How a request announces its body. Absent framing fields mean the request carries no body
bytes, a `Content-Length` fixes the count, and a transfer coding selects chunked framing. This
differs from a response, where absent framing means the body runs to the end of the connection: a
request body on a connection the server keeps cannot be delimited by a close it does not own, so
RFC 9112 §6.3 gives it length zero instead. -/
inductive RequestFraming where
  /-- No body bytes: neither `Content-Length` nor `Transfer-Encoding` is present. -/
  | none
  /-- Exactly `length` body bytes follow the head. -/
  | fixed (length : Nat)
  /-- Chunked transfer coding. -/
  | chunked
deriving Repr, BEq, DecidableEq

/-- The body framing a request's field lines select, or why it is ambiguous or unsupported. The
rules are the request half of RFC 9112 §6.3: at most one `Content-Length`, a decimal count, and
never a `Content-Length` together with a `Transfer-Encoding`. A request's transfer coding must be
exactly one `chunked`; any other list — another coding, a repeated `chunked`, an obsolete
`identity` prefix, or `chunked` that is not the final coding — is refused as unsupported, because
this library decodes nothing else and the framing would otherwise be ambiguous. This verdict is
stricter than the response verdict, which tolerates the obsolete `identity, chunked` some peers
emit. The framing is validated before an absent field can select a body, so a message that
announces contradictory framing is refused rather than read as bodyless.

This verdict reads the framing fields alone, not the request line's version. `Transfer-Encoding`
is defined only for HTTP/1.1 (RFC 9112 §6.1), so a serving adapter that accepts an older request
version must refuse that field itself rather than selecting chunked framing from it. -/
def requestFramingFor (headers : Array Header) : Except WireError RequestFraming := do
  let contentLengths := headerValues headers "content-length"
  let transferCodings := headerValues headers "transfer-encoding"
  if contentLengths.size > 1 then
    throw .duplicateContentLength
  let length? ←
    match contentLengths[0]? with
    | none => pure none
    | some text =>
      let trimmed := text.trimAscii.toString
      if !isDecimal trimmed then
        throw (.invalidContentLength text)
      else
        match trimmed.toNat? with
        | some n => pure (some n)
        | none => throw (.invalidContentLength text)
  if transferCodings.isEmpty then
    match length? with
    | some n => pure (.fixed n)
    | none => pure .none
  else
    match length? with
    | some _ => throw .conflictingFraming
    | none =>
      let codings := parseTransferCodings transferCodings
      if requestChunkedTransferCoding? codings then pure .chunked
      else throw (.unsupportedTransferCoding codings.toArray)

/- An incremental decoder for one request body, framed by `requestFramingFor`. Unlike the response
decoder, its body is bounded by the head's own framing, so no head is read here and no close
delimits a body: bytes after the body belong to the next request on the connection and leave as
`Outcome.completed`'s `rest` rather than as a refusal. -/
namespace RequestBody

/-- The decoder's continuation state. `phase` is one of the framing phases a request body can
reach: `.fixed`, `.chunkSize`, `.chunkData`, `.chunkDataEnd`, `.trailers`, or `.complete`. A
request body has no head to read and no close to wait for, so the response-only phases are never
selected by `initial`; a transition that finds one refuses it with a typed error instead of
guessing a framing. `retained` holds the unfinished line it is reading — a chunk-size line, a
chunk-data terminator, or a trailer field — and never more than `Limits.maxHeadBytes`. Body bytes
leave as `Outcome.data` and are not retained. -/
structure State where
  /-- Where the decoder is. -/
  phase : DecoderPhase := .complete
  /-- The unfinished line's bytes, and nothing else. -/
  retained : ByteArray := .empty
  /-- Trailer fields accumulated so far. -/
  trailers : Array Header := #[]

/-- A decoder at the start of a request body framed by `framing`. A body with no bytes starts at
`.complete`, whose first transition reports its (empty) end. -/
def initial : RequestFraming → State
  | .none => { phase := .complete }
  | .fixed 0 => { phase := .complete }
  | .fixed n => { phase := .fixed n }
  | .chunked => { phase := .chunkSize }

/-- One transition's result. `needMore` and `data` consume all of the input they are given;
`data` is never empty because nothing is written when a framing unit completes without bytes.
`completed` carries the body's final bytes, the trailer fields, and the input beyond the body, which
belongs to the next request on the connection and is not a refusal. -/
inductive Outcome where
  /-- The input ended before the body's framing unit completed. -/
  | needMore (next : State)
  /-- Body bytes, and the state to continue from. -/
  | data (bytes : ByteArray) (next : State)
  /-- The body ended: its final bytes, its trailer fields, and the input beyond it. -/
  | completed (bytes : ByteArray) (trailers : Array Header) (rest : ByteArray)
  /-- The input is not a request body this framing accepts. -/
  | error (error : WireError)

/-- Read a `Content-Length` body. Every input byte up to the declared count is body; bytes beyond
the count are the next request's, so they leave as `end`'s `rest` instead of being discarded or
refused. -/
def stepFixed (state : State) (remaining : Nat) (input : ByteArray) : Outcome :=
  if remaining == 0 then
    .completed .empty #[] input
  else if input.size == 0 then
    .needMore { state with phase := .fixed remaining }
  else if input.size >= remaining then
    .completed (input.extract 0 remaining) #[] (input.extract remaining input.size)
  else
    .data input { state with phase := .fixed (remaining - input.size) }

/-- Read a chunked body from `state` through the shared chunk scanner, which already enforces the
chunk grammar, the trailer field cap, and the retained-line bound. The scan stops at the terminal
chunk, at an incomplete line, or at an error; whatever follows the terminal chunk is the next
request's bytes. -/
def stepChunked (limits : Limits) (state : State) (input : ByteArray) : Outcome :=
  let bytes := state.retained ++ input
  match Decoder.chunkScan limits bytes 0 state.phase state.trailers #[] with
  | .failed e => .error e
  | .finished stop pieces trailers =>
    .completed (concatBytes pieces) trailers (bytes.extract stop bytes.size)
  | .needMore phase retained pieces trailers =>
    let next := { state with phase := phase, retained := retained, trailers := trailers }
    let data := concatBytes pieces
    if data.size == 0 then .needMore next else .data data next

/-- The decoder's one transition. A `.complete` state reports the body's end, with all of the
input as the next request's bytes. The response-only phases are refused: a request body is never
close-delimited, and a request body decoder never reads a head. -/
def step (limits : Limits) (state : State) (input : ByteArray) : Outcome :=
  match state.phase with
  | .complete => .completed .empty state.trailers input
  | .fixed remaining => stepFixed state remaining input
  | .chunkSize => stepChunked limits state input
  | .chunkData _ => stepChunked limits state input
  | .chunkDataEnd => stepChunked limits state input
  | .trailers => stepChunked limits state input
  | .terminal =>
    if input.size == 0 then .completed .empty #[] .empty
    else .error (.trailingBytes input.size)
  | .head =>
    .error (.malformedFraming "the request body decoder cannot be reading a response head")
  | .untilClose =>
    .error (.malformedFraming "a request body is never delimited by the connection's close")

/-- The transition the peer's end of input causes. A body whose framing unit is complete ends
here; a fixed body that still owes bytes and a chunked body inside its grammar are typed errors,
so a truncated body is never passed off as a short one. -/
def endOfInput (state : State) : Outcome :=
  match state.phase with
  | .complete => .completed .empty state.trailers .empty
  | .fixed 0 => .completed .empty #[] .empty
  | .fixed remaining => .error (.bodyTooShort remaining)
  | .chunkSize => .error .chunkIncomplete
  | .chunkData _ => .error .chunkIncomplete
  | .chunkDataEnd => .error .chunkIncomplete
  | .trailers => .error .chunkIncomplete
  | .terminal => .completed .empty #[] .empty
  | .head =>
    .error (.malformedFraming "the request body decoder cannot be reading a response head")
  | .untilClose =>
    .error (.malformedFraming "a request body is never delimited by the connection's close")

end RequestBody

/-! ## Bounds and absorption -/

/-- The head scan keeps an unfinished head within the configured cap, or reports a typed error. -/
private theorem scanHead_incomplete_bound (limits : Limits) (bytes retained : ByteArray)
    (hr : scanHead limits bytes = .ok (.incomplete retained)) :
    retained.size ≤ limits.maxHeadBytes := by
  unfold scanHead at hr
  cases hf : findHeadEnd bytes with
  | some idx =>
      rw [hf] at hr
      dsimp only at hr
      by_cases h1 : limits.maxHeadBytes < idx + 4
      · rw [ite_eq_left h1] at hr
        simp at hr
      · rw [ite_eq_right h1] at hr
        by_cases h2 : hasBareLf (bytes.extract 0 (idx + 4)) = true
        · rw [ite_eq_left h2] at hr
          simp at hr
        · rw [ite_eq_right h2] at hr
          cases hp : parseHeadBlock limits (bytes.extract 0 (idx + 4)) with
          | error e =>
              rw [hp] at hr
              simp at hr
          | ok head =>
              rw [hp] at hr
              simp at hr
  | none =>
      rw [hf] at hr
      dsimp only at hr
      by_cases h1 : bytes.size > limits.maxHeadBytes
      · rw [ite_eq_left h1] at hr
        simp at hr
      · rw [ite_eq_right h1] at hr
        by_cases h2 : hasBareLf bytes = true
        · rw [ite_eq_left h2] at hr
          simp at hr
        · rw [ite_eq_right h2] at hr
          simp only [Except.ok.injEq, HeadProgress.incomplete.injEq] at hr
          subst hr
          omega

/-- A Content-Length step never retains more head octets than its incoming state did. -/
private theorem stepFixed_preserves_bound (limits : Limits) (state : DecoderState)
    (remaining : Nat) (input : ByteArray)
    (h : state.retainedHead.size ≤ limits.maxHeadBytes) :
    (match (Decoder.stepFixed state remaining input).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  unfold Decoder.stepFixed
  by_cases h0 : (remaining == 0) = true
  · rw [ite_eq_left h0]
    by_cases hi : (input.size == 0) = true
    · rw [ite_eq_left hi]
      simp only [DecodeOutcome.nextState?]
      simpa using h
    · rw [ite_eq_right hi]
      simp only [DecodeOutcome.nextState?]
  · rw [ite_eq_right h0]
    by_cases hi : (input.size == 0) = true
    · rw [ite_eq_left hi]
      simp only [DecodeOutcome.nextState?]
      simp
    · rw [ite_eq_right hi]
      by_cases hgt : input.size > remaining
      · rw [ite_eq_left hgt]
        simp only [DecodeOutcome.nextState?]
      · rw [ite_eq_right hgt]
        simp only [DecodeOutcome.nextState?]
        simp

/-- A close-delimited step retains no head bytes at all. -/
private theorem stepUntilClose_preserves_bound (limits : Limits) (state : DecoderState)
    (input : ByteArray) :
    (match (Decoder.stepUntilClose state input).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  unfold Decoder.stepUntilClose
  by_cases hi : (input.size == 0) = true
  · rw [ite_eq_left hi]
    simp only [DecodeOutcome.nextState?]
    simp
  · rw [ite_eq_right hi]
    simp only [DecodeOutcome.nextState?]
    simp

/-- A chunked step either finishes with no retained head or keeps an unfinished line only after
checking it against the cap. -/
private theorem stepChunked_preserves_bound (limits : Limits) (state : DecoderState)
    (input : ByteArray) :
    (match (Decoder.stepChunked limits state input).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  unfold Decoder.stepChunked
  dsimp only
  cases hs : Decoder.chunkScan limits (state.retainedHead ++ input) 0 state.phase
      state.trailers #[] with
  | failed e =>
      dsimp only
      simp only [DecodeOutcome.nextState?]
  | finished stop pieces trailers =>
      dsimp only
      by_cases ht : stop < (state.retainedHead ++ input).size
      · rw [ite_eq_left ht]
        simp only [DecodeOutcome.nextState?]
      · rw [ite_eq_right ht]
        by_cases hd : ((concatBytes pieces).size == 0) = true
        · rw [ite_eq_left hd]
          simp only [DecodeOutcome.nextState?]
          simp
        · rw [ite_eq_right hd]
          simp only [DecodeOutcome.nextState?]
          simp
  | needMore phase retained pieces trailers =>
      dsimp only
      by_cases hb : retained.size > limits.maxHeadBytes
      · rw [ite_eq_left hb]
        simp only [DecodeOutcome.nextState?]
      · rw [ite_eq_right hb]
        by_cases hd : ((concatBytes pieces).size == 0) = true
        · rw [ite_eq_left hd]
          simp only [DecodeOutcome.nextState?]
          omega
        · rw [ite_eq_right hd]
          simp only [DecodeOutcome.nextState?]
          omega

/-- A head step either keeps the incomplete head within the cap or hands the body to framing
whose successors retain no head bytes. -/
private theorem stepHead_preserves_bound (limits : Limits) (state : DecoderState)
    (input : ByteArray) :
    (match (Decoder.stepHead limits state input).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  unfold Decoder.stepHead
  dsimp only
  cases hstart : finalHeadStart limits state.method (state.retainedHead ++ input) with
  | error e =>
      dsimp only
      simp only [DecodeOutcome.nextState?]
  | ok start =>
      dsimp only
      cases hs : scanHead limits ((state.retainedHead ++ input).extract start
          (state.retainedHead ++ input).size) with
      | error e =>
          dsimp only
          simp only [DecodeOutcome.nextState?]
      | ok prog =>
          cases prog with
          | incomplete retained =>
              dsimp only
              have hb := scanHead_incomplete_bound limits
                ((state.retainedHead ++ input).extract start
                  (state.retainedHead ++ input).size) retained hs
              simp only [DecodeOutcome.nextState?]
              simpa using hb
          | complete head rest =>
              dsimp only
              cases hf : framingFor state.method head.status head.headers with
              | error e =>
                  dsimp only
                  simp only [DecodeOutcome.nextState?]
              | ok framing =>
                  cases framing with
                  | noBody =>
                      dsimp only
                      by_cases hr : (rest.size == 0) = true
                      · rw [ite_eq_left hr]
                        simp only [DecodeOutcome.nextState?]
                        simp
                      · rw [ite_eq_right hr]
                        simp only [DecodeOutcome.nextState?]
                  | fixed n =>
                      cases n with
                      | zero =>
                          dsimp only
                          by_cases hr : (rest.size == 0) = true
                          · rw [ite_eq_left hr]
                            simp only [DecodeOutcome.nextState?]
                            simp
                          · rw [ite_eq_right hr]
                            simp only [DecodeOutcome.nextState?]
                      | succ k =>
                          dsimp only
                          exact stepFixed_preserves_bound limits
                            { method := state.method, phase := DecoderPhase.fixed (Nat.succ k),
                              retainedHead := ByteArray.empty, head? := some head,
                              trailers := state.trailers } (Nat.succ k) rest (by simp)
                  | chunked =>
                      dsimp only
                      exact stepChunked_preserves_bound limits
                        { method := state.method, phase := DecoderPhase.chunkSize,
                          retainedHead := ByteArray.empty, head? := some head,
                          trailers := #[] } rest
                  | untilClose =>
                      dsimp only
                      exact stepUntilClose_preserves_bound limits
                        { method := state.method, phase := state.phase,
                          retainedHead := ByteArray.empty, head? := some head,
                          trailers := state.trailers } rest

/-- An incremental transition never retains more head octets than the caller-configured cap;
excess input becomes a typed size-limit error rather than retained memory.

This bounds the successor state's retained head only. Transient slices the scan takes from the
current input — a chunk-size line or a field line it inspects before deciding — are bounded by
the input chunk the caller supplies, the adapter's configured read size, and are not kept on any
continuation. -/
theorem step_preserves_head_bound
    (limits : Limits) (state : DecoderState) (input : ByteArray)
    (h : state.retainedHead.size ≤ limits.maxHeadBytes) :
    (match (Decoder.step limits state input).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  obtain ⟨method, phase, retainedHead, head?, trailers⟩ := state
  have h' : retainedHead.size ≤ limits.maxHeadBytes := h
  cases phase
  · exact stepHead_preserves_bound limits
      { method := method, phase := DecoderPhase.head, retainedHead := retainedHead,
        head? := head?, trailers := trailers } input
  · exact stepFixed_preserves_bound limits
      { method := method, phase := DecoderPhase.fixed _, retainedHead := retainedHead,
        head? := head?, trailers := trailers } _ input h'
  · exact stepChunked_preserves_bound limits
      { method := method, phase := DecoderPhase.chunkSize, retainedHead := retainedHead,
        head? := head?, trailers := trailers } input
  · exact stepChunked_preserves_bound limits
      { method := method, phase := DecoderPhase.chunkData _, retainedHead := retainedHead,
        head? := head?, trailers := trailers } input
  · exact stepChunked_preserves_bound limits
      { method := method, phase := DecoderPhase.chunkDataEnd, retainedHead := retainedHead,
        head? := head?, trailers := trailers } input
  · exact stepChunked_preserves_bound limits
      { method := method, phase := DecoderPhase.trailers, retainedHead := retainedHead,
        head? := head?, trailers := trailers } input
  · exact stepUntilClose_preserves_bound limits
      { method := method, phase := DecoderPhase.untilClose, retainedHead := retainedHead,
        head? := head?, trailers := trailers } input
  · dsimp only [Decoder.step]
    by_cases hi : (input.size == 0) = true
    · rw [ite_eq_left hi]
      simp only [DecodeOutcome.nextState?]
    · rw [ite_eq_right hi]
      simp only [DecodeOutcome.nextState?]
  · dsimp only [Decoder.step]
    by_cases hi : (input.size == 0) = true
    · rw [ite_eq_left hi]
      simp only [DecodeOutcome.nextState?]
    · rw [ite_eq_right hi]
      simp only [DecodeOutcome.nextState?]

/-- A terminal decoder has no message remainder to consume: empty input repeats the terminal
observation, while every non-empty later input is refused as bytes beyond this one exchange.
It never emits another body event. -/
theorem step_from_terminal_rejects_later_bytes
    (limits : Limits) (state : DecoderState) (input : ByteArray)
    (h : state.phase = DecoderPhase.terminal) :
    Decoder.step limits state input =
      if input.size == 0 then .terminal #[]
      else .error (.trailingBytes input.size) := by
  unfold Decoder.step
  rw [h]

end Http.Wire
