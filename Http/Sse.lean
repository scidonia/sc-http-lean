/-
  `text/event-stream` parsing, serialization, and reconnection state, after the WHATWG
  Server-Sent Events grammar.

  A stream arrives as bytes. `Parser.feed` takes one piece at a time and returns the events that
  piece completed, so a consumer pulls pieces from a carrier and never holds the whole body. Line
  termination is recognized on the raw octets: a CRLF pair, a lone LF, and a lone CR all end a
  line, including when the CRLF pair is split between two pieces. A line is decoded as UTF-8 only
  once its terminator has arrived, so a multi-byte code point or a CRLF split across pieces
  yields the same result as the unsplit stream. One leading UTF-8 BOM is stripped, even when its
  three octets are split; a BOM anywhere later is ordinary data.

  A line whose octets are wholly valid UTF-8 takes the standard `String.fromUTF8?` decode, the
  fast path. `String.fromUTF8?` is all-or-nothing and `String.fromUTF8!` panics on malformed
  input, so a line that the fast path refuses is decoded by a local step that replaces each
  invalid maximal subpart with U+FFFD, as the Encoding Standard's decoder does. The maximal
  subpart is what makes the replacement count correct: an invalid lead such as `0xC0` or `0xF5`
  consumes one octet, while a valid lead followed by an accepted continuation and then a bad
  octet consumes only the bytes that passed. Decoding per line is equivalent to decoding the
  whole stream, because a line terminator is never a UTF-8 continuation octet.

  The parser carries the WHATWG data and event type buffers and the stream's reconnection state.
  Field names are compared literally. `event` replaces the event type buffer; `data` appends one
  entry to the data buffer; `id` replaces the reconnection state's last event ID unless its value
  contains NUL; `retry` sets the reconnection time when the value is nonempty and all ASCII
  digits; every other field is ignored. Only a CR- or LF-terminated line is field-processed, so
  a terminated `id` or `retry` line changes the reconnection state as soon as it is read, while
  a final unterminated line never does. A blank line dispatches an event only when the block
  carried a data line; the event type defaults to `message`, the data joins the block's data
  lines with LF without a trailing LF, and the event's last event ID is the state's current
  value. `finish` is the end-of-stream step: like the WHATWG parser it drops the raw unterminated
  line before decoding or field processing, discards an event that lacks its blank line, and
  leaves the reconnection state that the terminated lines set alone.

  `serialize` writes one event back as an `event:`, an `id:`, and one `data:` line per line of
  the payload, followed by the blank line. Its precondition is a valid event: a type that is
  empty or `message` is the default and is not written, an id must be free of NUL, and neither a
  type nor an id may contain CR or LF. Data may contain LF, which becomes another `data:` line.
  A valid event serializes to bytes that parse back to the same event.

  Nothing here reads a clock, sleeps, reconnects, or retains the whole body: `retry` is state,
  and acting on it is the caller's decision.
-/

namespace Http.Sse

/-- One dispatched event. `eventType` is the WHATWG event type; a block without an `event` field
dispatches as `message`. `data` joins the block's data lines with LF and carries no trailing LF.
`lastEventId` is the reconnection state's last event ID at dispatch: the value a terminated `id`
field last set, which a block without an `id` field leaves unchanged. -/
structure Event where
  /-- The event type, `message` when the block named none. -/
  eventType : String := "message"
  /-- The block's data lines joined with LF. -/
  data : String := ""
  /-- The reconnection state's last event ID at dispatch. -/
  lastEventId : String := ""
deriving Repr, BEq, DecidableEq

/-- The reconnection state a stream commits. `lastEventId` is the last event ID the stream named
with a terminated `id` field (a NUL-bearing value is ignored); a blank line does not change it.
`retry` is the reconnection time in milliseconds that a terminated numeric `retry` field named,
or `none` until the stream names one; this module never selects a default and never acts on the
value. -/
structure State where
  /-- The last event ID the stream named with a terminated `id` field. -/
  lastEventId : String := ""
  /-- The reconnection time the stream named, in milliseconds. -/
  retry : Option Nat := none
deriving Repr, BEq, DecidableEq

/-- The incremental parser. Start at `Parser.initial`, pass each piece of the response body to
`Parser.feed`, and close the stream with `Parser.finish`. The reconnection `state` is readable and
is updated by terminated `id` and `retry` lines; the block buffers stay private because only the
line and field rules in this module move them. -/
structure Parser where
  private mk ::
  /-- Raw octets of the current line while its terminator is still missing. Also holds a leading
  BOM whose three octets a piece boundary left undecided. -/
  private pending : ByteArray := .empty
  /-- Whether the stream may still begin with the leading UTF-8 BOM. -/
  private bomPending : Bool := true
  /-- Whether the last consumed octet was a CR that already ended a line, so a following LF is
  the second half of that CRLF rather than a blank line. -/
  private afterCR : Bool := false
  /-- The WHATWG data buffer, one entry per `data` field in the block. -/
  private dataLines : Array String := #[]
  /-- The WHATWG event type buffer. -/
  private eventTypeBuffer : String := ""
  /-- The reconnection state. -/
  state : State := {}

/-! ## UTF-8 decoding -/

/-- U+FFFD REPLACEMENT CHARACTER, emitted for each invalid maximal subpart. -/
private def replacementChar : Char := '\uFFFD'

/-- A continuation octet, `0x80` through `0xBF`. -/
private def isContinuationByte (b : UInt8) : Bool :=
  0x80 ≤ b && b ≤ 0xBF

/-- Decode a slice that `String.fromUTF8?` refused, replacing each invalid maximal subpart with
U+FFFD. A sequence that the line ends in the middle of is an invalid maximal subpart and yields
one replacement, not a partial character. -/
private def decodeInvalidUTF8 (bytes : ByteArray) (start stop : Nat) : String :=
  go bytes stop start ""
where
  /-- Walk the bytes from `i`, appending each decoded character or replacement to `acc`. -/
  go (bytes : ByteArray) (stop : Nat) (i : Nat) (acc : String) : String :=
    if h : i < stop then
      let b := bytes.get! i
      if b < 0x80 then
        go bytes stop (i + 1) (acc.push (Char.ofNat b.toNat))
      else if b < 0xC2 then
        -- A stray continuation octet, or a `0xC0`/`0xC1` lead that only spells an overlong form.
        go bytes stop (i + 1) (acc.push replacementChar)
      else if b ≤ 0xDF then
        if h1 : i + 1 < stop then
          let b1 := bytes.get! (i + 1)
          if isContinuationByte b1 then
            let code := (b.toNat - 0xC0) * 0x40 + (b1.toNat - 0x80)
            go bytes stop (i + 2) (acc.push (Char.ofNat code))
          else
            -- The lead is its own maximal subpart; reprocess the refused octet.
            go bytes stop (i + 1) (acc.push replacementChar)
        else
          acc.push replacementChar
      else if b ≤ 0xEF then
        if h1 : i + 1 < stop then
          let b1 := bytes.get! (i + 1)
          if isContinuationByte b1 && !(b == 0xE0 && b1 < 0xA0) && !(b == 0xED && b1 > 0x9F) then
            if h2 : i + 2 < stop then
              let b2 := bytes.get! (i + 2)
              if isContinuationByte b2 then
                let code :=
                  (b.toNat - 0xE0) * 0x1000 + (b1.toNat - 0x80) * 0x40 + (b2.toNat - 0x80)
                go bytes stop (i + 3) (acc.push (Char.ofNat code))
              else
                -- The lead and the accepted first continuation form the maximal subpart.
                go bytes stop (i + 2) (acc.push replacementChar)
            else
              acc.push replacementChar
          else
            go bytes stop (i + 1) (acc.push replacementChar)
        else
          acc.push replacementChar
      else if b ≤ 0xF4 then
        if h1 : i + 1 < stop then
          let b1 := bytes.get! (i + 1)
          if isContinuationByte b1 && !(b == 0xF0 && b1 < 0x90) && !(b == 0xF4 && b1 > 0x8F) then
            if h2 : i + 2 < stop then
              let b2 := bytes.get! (i + 2)
              if isContinuationByte b2 then
                if h3 : i + 3 < stop then
                  let b3 := bytes.get! (i + 3)
                  if isContinuationByte b3 then
                    let code :=
                      (b.toNat - 0xF0) * 0x40000 + (b1.toNat - 0x80) * 0x1000
                        + (b2.toNat - 0x80) * 0x40 + (b3.toNat - 0x80)
                    go bytes stop (i + 4) (acc.push (Char.ofNat code))
                  else
                    go bytes stop (i + 3) (acc.push replacementChar)
                else
                  acc.push replacementChar
              else
                go bytes stop (i + 2) (acc.push replacementChar)
            else
              acc.push replacementChar
          else
            go bytes stop (i + 1) (acc.push replacementChar)
        else
          acc.push replacementChar
      else
        -- `0xF5` and above are not UTF-8 lead octets; each is its own maximal subpart.
        go bytes stop (i + 1) (acc.push replacementChar)
    else acc
  termination_by stop - i
  decreasing_by all_goals exact Nat.sub_lt_sub_left h (by omega)

/-- Decode `bytes[start..stop]` as UTF-8. A wholly valid slice takes the standard
`String.fromUTF8?` decode; a slice it refuses is decoded by `decodeInvalidUTF8`, which replaces
each invalid maximal subpart with U+FFFD. -/
private def decodeLine (bytes : ByteArray) (start stop : Nat) : String :=
  match String.fromUTF8? (bytes.extract start stop) with
  | some text => text
  | none => decodeInvalidUTF8 bytes start stop

/-! ## Line and field processing -/

/-- An ASCII digit, the only characters a numeric `retry` value may contain. -/
private def isASCIIDigit (c : Char) : Bool :=
  '0'.toNat ≤ c.toNat && c.toNat ≤ '9'.toNat

/-- Interpret a `retry` field value as the integer the WHATWG rules name, or `none` when the
value is empty or carries a character outside the ASCII digits. -/
private def parseRetry (value : String) : Option Nat :=
  let digits := value.toList
  if digits.isEmpty then
    none
  else if digits.all isASCIIDigit then
    some (digits.foldl (fun total c => total * 10 + (c.toNat - '0'.toNat)) 0)
  else
    none

/-- Whether a decoded field value carries U+0000 NUL, which makes an `id` field be ignored. -/
private def containsNUL (value : String) : Bool :=
  value.toList.contains '\u0000'

/-- Apply one field name and value to the parser's block buffers and reconnection state. A field
name this module does not know, and an `id` carrying NUL, leave the parser unchanged. -/
private def processField (parser : Parser) (field value : String) : Parser × Array Event :=
  match field with
  | "data" => ({ parser with dataLines := parser.dataLines.push value }, #[])
  | "event" => ({ parser with eventTypeBuffer := value }, #[])
  | "id" =>
      if containsNUL value then
        (parser, #[])
      else
        ({ parser with state := { parser.state with lastEventId := value } }, #[])
  | "retry" =>
      match parseRetry value with
      | some time => ({ parser with state := { parser.state with retry := some time } }, #[])
      | none => (parser, #[])
  | _ => (parser, #[])

/-- Dispatch the block's buffers, as the WHATWG blank line does. A block with a data line yields
one event carrying the state's current last event ID and clears both the data buffer and the
event type buffer; a block without one dispatches no event. The last event ID is not reset. -/
private def dispatch (parser : Parser) : Parser × Array Event :=
  if parser.dataLines.isEmpty then
    ({ parser with dataLines := #[], eventTypeBuffer := "" }, #[])
  else
    let event : Event :=
      { eventType := if parser.eventTypeBuffer.isEmpty then "message" else parser.eventTypeBuffer
        data := String.intercalate "\n" parser.dataLines.toList
        lastEventId := parser.state.lastEventId }
    ({ parser with dataLines := #[], eventTypeBuffer := "" }, #[event])

/-- Process one decoded line. A blank line dispatches; a line starting with a colon is a comment;
a line with a colon is a field name and a value whose single leading space is removed; any other
line is a field name with an empty value. -/
private def processLine (parser : Parser) (line : String) : Parser × Array Event :=
  if line.isEmpty then
    dispatch parser
  else if line.startsWith ":" then
    (parser, #[])
  else
    let chars := line.toList
    match chars.findIdx? (fun c => c == ':') with
    | some index =>
        let field := String.ofList (chars.take index)
        let rawValue := String.ofList (chars.drop (index + 1))
        let value := if rawValue.startsWith " " then (rawValue.drop 1).toString else rawValue
        processField parser field value
    | none => processField parser line ""

/-- Decode one line and process it, appending its event to the events already collected. -/
private def handleLine (parser : Parser) (bytes : ByteArray) (start stop : Nat)
    (events : Array Event) : Parser × Array Event :=
  let (parser, emitted) := processLine parser (decodeLine bytes start stop)
  (parser, events ++ emitted)

/-- Resolve the leading BOM at `bytes[offset..]` once enough octets are available. It returns the
position where line scanning starts, or `none` when the available octets are a proper prefix of
the BOM and more of it could arrive. -/
private def resolveBom (parser : Parser) (bytes : ByteArray) (offset : Nat) :
    Parser × Option Nat :=
  let available := bytes.size - offset
  if available == 0 then
    (parser, some offset)
  else if bytes.get! offset != 0xEF then
    ({ parser with bomPending := false }, some offset)
  else if available == 1 then
    (parser, none)
  else if bytes.get! (offset + 1) != 0xBB then
    ({ parser with bomPending := false }, some offset)
  else if available == 2 then
    (parser, none)
  else if bytes.get! (offset + 2) != 0xBF then
    ({ parser with bomPending := false }, some offset)
  else
    ({ parser with bomPending := false }, some (offset + 3))

/-- Scan `bytes` from `start`, processing each line as its terminator appears and keeping the
unterminated tail in `pending`. A CR that ends the buffer marks `afterCR`, so a following LF in
the next piece is swallowed as the second half of the same CRLF. -/
private def scanLines (parser : Parser) (bytes : ByteArray) (start : Nat) :
    Parser × Array Event :=
  go parser start start #[]
where
  /-- Walk from `i`, with `lineStart` the first octet of the line being read. -/
  go (parser : Parser) (lineStart : Nat) (i : Nat) (events : Array Event) :
      Parser × Array Event :=
    if h : i < bytes.size then
      let b := bytes.get! i
      if b == 0x0D then
        let (parser, events) := handleLine parser bytes lineStart i events
        if i + 1 < bytes.size then
          if bytes.get! (i + 1) == 0x0A then
            go parser (i + 2) (i + 2) events
          else
            go parser (i + 1) (i + 1) events
        else
          ({ parser with pending := .empty, afterCR := true }, events)
      else if b == 0x0A then
        let (parser, events) := handleLine parser bytes lineStart i events
        go parser (i + 1) (i + 1) events
      else
        go parser lineStart (i + 1) events
    else
      ({ parser with pending := bytes.extract lineStart bytes.size }, events)
  termination_by bytes.size - i
  decreasing_by all_goals exact Nat.sub_lt_sub_left h (by omega)

namespace Parser

/-- The parser at the start of a stream: no bytes, empty block buffers, an empty reconnection
state, and the leading BOM still possible. -/
def initial : Parser := {}

/-- Feed one piece of the response body and return the parser with the events the piece
completed, in order. A piece that completes several events returns them in stream order. Octets
that end in the middle of a line or a BOM stay pending until the octets that complete them
arrive, and a trailing CR records that a LF at the start of the next piece belongs to the same
CRLF. An empty piece changes nothing. -/
def feed (parser : Parser) (bytes : ByteArray) : Parser × Array Event :=
  if bytes.isEmpty then
    (parser, #[])
  else
    -- A LF after a line-ending CR in the previous piece belongs to that CRLF.
    let (parser, skip) :=
      if parser.afterCR then
        if bytes.get! 0 == 0x0A then
          ({ parser with afterCR := false }, 1)
        else
          ({ parser with afterCR := false }, 0)
      else
        (parser, 0)
    -- A line split across pieces is joined from the pending octets and this piece.
    let combined := if parser.pending.isEmpty then bytes else parser.pending ++ bytes
    let offset := if parser.pending.isEmpty then skip else 0
    if parser.bomPending then
      match resolveBom parser combined offset with
      | (parser, none) =>
          ({ parser with pending := combined.extract offset combined.size }, #[])
      | (parser, some scanStart) =>
          scanLines { parser with pending := .empty } combined scanStart
    else
      scanLines parser combined offset

/-- End the stream. WHATWG discards an unterminated line and an event that lacks its blank line,
so no event is dispatched here and the reconnection state that the terminated lines set is
returned unchanged. The raw unterminated line is dropped before any decode or field processing. -/
def finish (parser : Parser) : Parser :=
  { parser with
      pending := .empty
      bomPending := false
      afterCR := false
      dataLines := #[]
      eventTypeBuffer := "" }

end Parser

/-! ## Serialization -/

/-- Serialize one valid event as a text/event-stream block: an `event:` line when the type is
neither empty nor the `message` default, an `id:` line when the last event ID is nonempty, one
`data:` line per LF-separated line of the payload, and the blank line that dispatches it. The
precondition is a valid event: no CR or LF in the type or id, no NUL in the id, and LF only as
the payload's line separator. Such a block parses back to the same event. -/
def serialize (event : Event) : ByteArray :=
  let typeLine :=
    if event.eventType.isEmpty || event.eventType == "message" then
      ""
    else
      "event: " ++ event.eventType ++ "\n"
  let idLine :=
    if event.lastEventId.isEmpty then
      ""
    else
      "id: " ++ event.lastEventId ++ "\n"
  let dataLines := (event.data.splitOn "\n").map fun line => "data: " ++ line ++ "\n"
  String.toUTF8 (typeLine ++ idLine ++ String.join dataLines ++ "\n")

end Http.Sse
