/-
  WHATWG `text/event-stream` codec behavior checks, through the public `Http.Sse` entry points
  only.

  Actor: a consumer of an event-stream response that feeds the parser the body pieces a carrier
  delivers and reads the dispatched events together with the parser's reconnection state.
  Boundary: `Http.Sse.Parser.initial`, `Http.Sse.Parser.feed`, `Http.Sse.Parser.finish`,
  `Http.Sse.Parser.state`, `Http.Sse.Event`, `Http.Sse.State`, and `Http.Sse.serialize`, over
  in-memory bytes. Every case is in-memory: no socket, native peer executable, clock, sleep,
  timer, or reconnect loop is involved, and no assertion watches elapsed time. This codec check
  therefore needs no loopback executable; a client check records its own package command when
  that surface lands.

  The parsing cases bind complete `Event` values — event type, joined data, and the last event ID
  at dispatch — so a passing case establishes the parsed fields rather than the presence of a
  token in some rendered text. One event, several data lines, comments, every line-ending form, a
  CRLF split between pieces, a leading BOM split between pieces, an event split at representative
  positions and one byte per piece, multi-byte code points split between pieces, and invalid
  UTF-8 are all covered. The invalid-UTF-8 cases pin the maximal-subpart replacement counts on
  terminated lines: `E2 28 A1` replaces the lead alone, an overlong lead and a stray
  continuation are two replacements, a sequence the line ends inside is one, and an invalid `F5`
  lead followed by three stray continuations is four. A control parses the next event after the
  replacement.

  The state cases bind `State`. An id containing NUL is ignored; an empty id resets; a
  non-numeric, empty, or signed retry is ignored; numeric retry accepts leading zeros. A
  terminated id or retry line updates state without a blank dispatch line and dispatches no
  event, a blank line after such a block leaves the state alone, and an event in a block with an
  id line carries the state's value at dispatch.

  The end-of-input cases run their positive controls first: a terminated retry line, a terminated
  id line, a complete blank-terminated event, and replacement on a terminated invalid line all
  act. Then the negatives are asserted: a terminated data line without its blank line emits
  nothing; a block whose blank line never arrives emits nothing while its terminated id line has
  already set the state; and a final unterminated retry line, id line, or invalid sequence
  changes no state and emits nothing, before and after `finish`, because the raw unterminated
  line is dropped before decoding or field processing.

  The serialization cases assert the exact wire block for a representative message and for an
  event with a type and an id, including the always-written `id:` line that carries an empty
  reset, then round-trip events whose payloads carry internal, trailing, and only-newline content,
  an empty payload, and a custom type with a colon-bearing payload. A composed stream binds both
  dispatched events' last event IDs and the parser state after an id-bearing event is followed by
  an empty-id reset.

  Run from the repository root (the first part builds the library module this check imports):
    nix develop "path:$PWD" -c bash -c 'lake build Http && lake env lean --run tests/sse/Check.lean'
-/
import Http.Sse

open Http.Sse

namespace SseCheck

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion in this invocation
reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

/-! ## Feeding helpers -/

/-- The UTF-8 octets of a stream fragment written as text in the check. -/
def utf8 (text : String) : ByteArray := text.toUTF8

/-- Raw octets for a fragment that is not valid text, such as an invalid UTF-8 sequence. -/
def rawBytes (octets : List UInt8) : ByteArray := ByteArray.mk octets.toArray

/-- A default-type event with the given payload and no last event ID. -/
def message (data : String) : Event := { eventType := "message", data := data }

/-- An event with every field named. -/
def eventWith (eventType data lastEventId : String) : Event :=
  { eventType := eventType, data := data, lastEventId := lastEventId }

/-- Feed one whole fragment and report the events it completed. -/
def feedAll (bytes : ByteArray) : Array Event :=
  (Parser.feed Parser.initial bytes).2

/-- Feed one whole fragment and report its events and state. -/
def feedAllState (bytes : ByteArray) : Array Event × State :=
  let (parser, events) := Parser.feed Parser.initial bytes
  (events, parser.state)

/-- Feed pieces in order and join the events the pieces completed, with the final state. -/
def feedChunks (chunks : List ByteArray) : Array Event × State :=
  let (events, parser) :=
    chunks.foldl
      (fun (acc : Array Event × Parser) (piece : ByteArray) =>
        let (parser, emitted) := Parser.feed acc.2 piece
        (acc.1 ++ emitted, parser))
      (#[], Parser.initial)
  (events, parser.state)

/-! ## Parsing -/

/-- One data line and its blank line dispatch one default-type event, and the event field names
the type when it has a value. -/
def checkOneEvent : IO Bool := do
  let a ← checkEq "C1: one data line and a blank line dispatch exactly one message event"
    (#[message "hello"] : Array Event) (feedAll (utf8 "data: hello\n\n"))
  let b ← checkEq "C1: an empty event field keeps the message default"
    (#[message "x"] : Array Event) (feedAll (utf8 "event:\ndata: x\n\n"))
  let c ← checkEq "C1: a named event field sets the event type"
    (#[eventWith "update" "x" ""] : Array Event) (feedAll (utf8 "event: update\ndata: x\n\n"))
  let d ← checkEq "C1: a named event type with no data line dispatches nothing"
    (#[] : Array Event) (feedAll (utf8 "event: update\n\n"))
  pure (a && b && c && d)

/-- Several data lines join with LF in the order they were read, and an empty data value is still
a data line. -/
def checkMultipleDataLines : IO Bool := do
  let a ← checkEq "C1: two data lines join with a line feed"
    (#[message "first\nsecond"] : Array Event) (feedAll (utf8 "data: first\ndata: second\n\n"))
  let b ← checkEq "C1: three data lines keep their order and values"
    (#[message "YHOO\n+2\n10"] : Array Event) (feedAll (utf8 "data: YHOO\ndata: +2\ndata: 10\n\n"))
  -- The WHATWG example: an empty data line dispatches an empty payload, two data lines where one
  -- is empty dispatch a single newline, and the block without its blank line is not dispatched.
  let specExample := feedAll (utf8 "data\n\ndata\ndata\n\ndata: ")
  let c ← checkEq "C1: empty data lines dispatch empty and newline payloads while the unterminated block stays silent"
    (#[message "", message "\n"] : Array Event) specExample
  let d ← checkEq "C1: the default event type is message"
    "message" ((specExample.getD 0 (message "")).eventType)
  let e ← checkEq "C1: one space after the colon is stripped"
    (#[message "test"] : Array Event) (feedAll (utf8 "data: test\n\n"))
  let f ← checkEq "C1: a value with no space after the colon keeps its text"
    (#[message "test"] : Array Event) (feedAll (utf8 "data:test\n\n"))
  let g ← checkEq "C1: only one space after the colon is stripped"
    (#[message " test"] : Array Event) (feedAll (utf8 "data:  test\n\n"))
  pure (a && b && c && d && e && f && g)

/-- A comment line, including one that spells a field name after its colon, is ignored. -/
def checkComments : IO Bool := do
  let a ← checkEq "C1: a comment-only block dispatches no event"
    (#[] : Array Event) (feedAll (utf8 ": keep-alive\n:data: not a field\n\n"))
  let (events, state) := feedAllState (utf8 ": note\ndata: kept\n:id: not a field\n\n")
  let b ← checkEq "C1: comments around a data line dispatch only the data event"
    (#[message "kept"] : Array Event) events
  let c ← checkEq "C1: a comment spelling an id field does not set the last event ID"
    ({} : State) state
  let d ← checkEq "C1: only literal data, id, retry, and event field names act"
    (#[message "kept"] : Array Event)
    (feedAll (utf8 "Data: ignored\nunknown: ignored\ndata: kept\n\n"))
  pure (a && b && c && d)

/-- LF, CR, and CRLF all end a line, including when the CRLF pair is split between pieces. -/
def checkLineEndings : IO Bool := do
  let a ← checkEq "C1: LF terminates the line and the blank line"
    (#[message "x"] : Array Event) (feedAll (utf8 "data: x\n\n"))
  let b ← checkEq "C1: lone CR terminates the line and the blank line"
    (#[message "x"] : Array Event) (feedAll (utf8 "data: x\r\r"))
  let c ← checkEq "C1: CRLF terminates the line and the blank line"
    (#[message "x"] : Array Event) (feedAll (utf8 "data: x\r\n\r\n"))
  let d ← checkEq "C1: one stream mixing CRLF, LF, and CR keeps the three data lines"
    (#[message "a\nb\nc"] : Array Event) (feedAll (utf8 "data: a\r\ndata: b\ndata: c\r\r"))
  let (split, splitState) := feedChunks [utf8 "data: x\r", utf8 "\n\r", utf8 "\n"]
  let e ← checkEq "C1: a CRLF split between pieces terminates the lines as the unsplit pair does"
    (#[message "x"] : Array Event) split
  let f ← checkEq "C1: a split CRLF still commits the state once"
    ({} : State) splitState
  let (withEmpty, _) := feedChunks [utf8 "data: x\r", .empty, utf8 "\n\r\n"]
  let g ← checkEq "C1: an empty piece between a CR and its LF changes nothing"
    (#[message "x"] : Array Event) withEmpty
  let (crEnd, _) := feedChunks [utf8 "data: x\r", utf8 "\r"]
  let h ← checkEq "C1: a CR that ends a piece is a terminator, not a pending byte"
    (#[message "x"] : Array Event) crEnd
  pure (a && b && c && d && e && f && g && h)

/-- One leading BOM is stripped, even when its octets are split, and a later BOM is data. -/
def checkBOM : IO Bool := do
  let bom : ByteArray := rawBytes [0xEF, 0xBB, 0xBF]
  let a ← checkEq "C1: a whole leading BOM is stripped"
    (#[message "x"] : Array Event) (feedAll (bom ++ utf8 "data: x\n\n"))
  let (split, _) := feedChunks
    [rawBytes [0xEF], rawBytes [0xBB], rawBytes [0xBF] ++ utf8 "data: x\n\n"]
  let b ← checkEq "C1: a leading BOM split into its three octets is stripped"
    (#[message "x"] : Array Event) split
  let (splitPair, _) := feedChunks [rawBytes [0xEF], rawBytes [0xBB, 0xBF] ++ utf8 "data: x\n\n"]
  let c ← checkEq "C1: a leading BOM split after its first octet is stripped"
    (#[message "x"] : Array Event) splitPair
  let d ← checkEq "C1: only the leading BOM is stripped; a later one stays in the payload"
    (#[message "\uFEFFx"] : Array Event) (feedAll (utf8 "data: " ++ bom ++ utf8 "x\n\n"))
  pure (a && b && c && d)

/-- A block split at representative positions and one byte per piece yields the same event and
state as the unsplit block. -/
def checkSplitEvent : IO Bool := do
  let bytes := utf8 "id: 7\nevent: update\ndata: first\ndata: second\n\n"
  let expected : Array Event := #[eventWith "update" "first\nsecond" "7"]
  let expectedState : State := { lastEventId := "7" }
  let a ← checkEq "C1: the unsplit block parses to one event with every field bound"
    expected (feedAll bytes)
  let (parts, partsState) := feedChunks
    [bytes.extract 0 1, bytes.extract 1 9, bytes.extract 9 30, bytes.extract 30 bytes.size]
  let b ← checkEq "C1: the block split inside names and lines yields the same event"
    expected parts
  let c ← checkEq "C1: the block split inside names and lines commits the same state"
    expectedState partsState
  let (byteWise, byteWiseState) := feedChunks (bytes.toList.map fun byte => ByteArray.mk #[byte])
  let d ← checkEq "C1: the block fed one byte per piece yields the same event"
    expected byteWise
  let e ← checkEq "C1: the block fed one byte per piece commits the same state"
    expectedState byteWiseState
  pure (a && b && c && d && e)

/-- A multi-byte code point split between pieces decodes to one character, not replacements. -/
def checkMultibyteUTF8 : IO Bool := do
  let twoOctets := utf8 "data: héllo\n\n"
  -- "data: h" is seven ASCII octets, so the two octets of é straddle a cut at eight.
  let (splitTwo, _) := feedChunks [twoOctets.extract 0 8, twoOctets.extract 8 twoOctets.size]
  let a ← checkEq "C1: a two-octet code point split between pieces decodes as one character"
    (#[message "héllo"] : Array Event) splitTwo
  let threeOctets := utf8 "data: €\n\n"
  let (splitThree, _) := feedChunks (threeOctets.toList.map fun byte => ByteArray.mk #[byte])
  let b ← checkEq "C1: a three-octet code point fed one byte per piece decodes as one character"
    (#[message "€"] : Array Event) splitThree
  let fourOctets := utf8 "data: 𝄞\n\n"
  let (splitFour, _) := feedChunks (fourOctets.toList.map fun byte => ByteArray.mk #[byte])
  let c ← checkEq "C1: a four-octet code point fed one byte per piece decodes as one character"
    (#[message "𝄞"] : Array Event) splitFour
  pure (a && b && c)

/-- Invalid UTF-8 replaces each maximal subpart with U+FFFD and leaves the rest of the stream
intact. -/
def checkInvalidUTF8 : IO Bool := do
  let replacement := "\uFFFD"
  let a ← checkEq "C1: E2 28 A1 replaces the invalid lead alone, keeps the ASCII, and replaces the stray octet"
    (#[message (replacement ++ "(" ++ replacement)] : Array Event)
    (feedAll (utf8 "data: " ++ rawBytes [0xE2, 0x28, 0xA1] ++ utf8 "\n\n"))
  let b ← checkEq "C1: an overlong lead and a stray continuation are two replacements"
    (#[message (replacement ++ replacement)] : Array Event)
    (feedAll (utf8 "data: " ++ rawBytes [0xC0, 0xAF] ++ utf8 "\n\n"))
  let c ← checkEq "C1: a sequence the line ends inside is one replacement for its maximal subpart"
    (#[message replacement] : Array Event)
    (feedAll (utf8 "data: " ++ rawBytes [0xF0, 0x9F, 0x92] ++ utf8 "\n\n"))
  let d ← checkEq "C1: an invalid F5 lead and three stray continuations are four replacements"
    (#[message (replacement ++ replacement ++ replacement ++ replacement)] : Array Event)
    (feedAll (utf8 "data: " ++ rawBytes [0xF5, 0x80, 0x80, 0x80] ++ utf8 "\n\n"))
  let e ← checkEq "C1: an invalid sequence split between pieces replaces identically"
    (#[message (replacement ++ "(" ++ replacement)] : Array Event)
    (feedChunks [utf8 "data: ", rawBytes [0xE2], rawBytes [0x28, 0xA1], utf8 "\n\n"]).1
  let f ← checkEq "C1: replacement leaves the following event parseable"
    (#[message replacement, message "ok"] : Array Event)
    (feedAll (utf8 "data: " ++ rawBytes [0xFF] ++ utf8 "\n\ndata: ok\n\n"))
  pure (a && b && c && d && e && f)

/-! ## Reconnection state -/

/-- An id containing NUL is ignored; an earlier id stays in effect. -/
def checkIdNUL : IO Bool := do
  let (events, state) := feedAllState (utf8 "id: 7\ndata: a\n\nid: x\u0000y\ndata: b\n\n")
  let a ← checkEq "C2: a NUL-bearing id is ignored and the earlier id is bound on the next event"
    (#[eventWith "message" "a" "7", eventWith "message" "b" "7"] : Array Event) events
  let b ← checkEq "C2: a NUL-bearing id leaves the last event ID alone"
    ({ lastEventId := "7" } : State) state
  let (noneYet, noneYetState) := feedAllState (utf8 "id: a\u0000b\ndata: x\n\n")
  let c ← checkEq "C2: a NUL-bearing id before any id leaves the event's last event ID empty"
    (#[message "x"] : Array Event) noneYet
  let d ← checkEq "C2: a NUL-bearing id before any id leaves the state empty"
    ({} : State) noneYetState
  pure (a && b && c && d)

/-- An empty id resets the last event ID. -/
def checkIdReset : IO Bool := do
  let (events, state) := feedAllState (utf8 "id: 7\ndata: a\n\nid:\ndata: b\n\n")
  let expected : Array Event := #[eventWith "message" "a" "7", eventWith "message" "b" ""]
  let a ← checkEq "C2: an empty id resets the last event ID on the next event"
    expected events
  let b ← checkEq "C2: an empty id leaves the last event ID empty"
    ({} : State) state
  let (noColon, noColonState) := feedAllState (utf8 "id: 7\ndata: a\n\nid\ndata: b\n\n")
  let c ← checkEq "C2: a bare id line is an empty id and resets the same way"
    expected noColon
  let d ← checkEq "C2: a bare id line leaves the last event ID empty"
    ({} : State) noColonState
  let (spaced, spacedState) := feedAllState (utf8 "id: 7\ndata: a\n\nid: \ndata: b\n\n")
  let e ← checkEq "C2: the one space after the colon is stripped, so a space-only id is empty"
    expected spaced
  let f ← checkEq "C2: a space-only id leaves the last event ID empty"
    ({} : State) spacedState
  pure (a && b && c && d && e && f)

/-- Only a nonempty all-ASCII-digit retry value changes the reconnection time. -/
def checkRetry : IO Bool := do
  let (events, state) := feedAllState (utf8 "retry: 1500\ndata: x\n\n")
  let a ← checkEq "C2: a numeric retry is set alongside the dispatched event"
    (#[message "x"] : Array Event) events
  let b ← checkEq "C2: a numeric retry is the reconnection time"
    (some 1500) state.retry
  let (_, kept) := feedAllState (utf8 "retry: 1500\nretry: 15x\nretry: 2.5\nretry: -1\nretry: \t250\ndata: x\n\n")
  let c ← checkEq "C2: non-numeric retry values are ignored and keep the last numeric one"
    (some 1500) kept.retry
  let (_, empty) := feedAllState (utf8 "retry:\ndata: x\n\n")
  let d ← checkEq "C2: an empty retry value is ignored"
    none empty.retry
  let (_, leading) := feedAllState (utf8 "retry: 007\ndata: x\n\n")
  let e ← checkEq "C2: leading zeros are read as the base-ten integer they spell"
    (some 7) leading.retry
  pure (a && b && c && d && e)

/-- Terminated id and retry lines update the reconnection state without a blank line, so state
changes even when no event is dispatched. -/
def checkStateWithoutDispatch : IO Bool := do
  let (bothEvents, bothState) := feedAllState (utf8 "id: 7\nretry: 900\n")
  let a ← checkEq "C2: terminated id and retry lines dispatch no event"
    (#[] : Array Event) bothEvents
  let b ← checkEq "C2: terminated id and retry lines update state without a blank line"
    ({ lastEventId := "7", retry := some 900 } : State) bothState
  let (idEvents, idState) := feedAllState (utf8 "id: 7\n")
  let c ← checkEq "C2: a terminated id line dispatches no event"
    (#[] : Array Event) idEvents
  let d ← checkEq "C2: a terminated id line updates lastEventId without a blank line"
    ({ lastEventId := "7" } : State) idState
  let (retryEvents, retryState) := feedAllState (utf8 "retry: 250\n")
  let e ← checkEq "C2: a terminated retry line dispatches no event"
    (#[] : Array Event) retryEvents
  let f ← checkEq "C2: a terminated retry line updates retry without a blank line"
    (some 250) retryState.retry
  let (blankEvents, blankState) := feedAllState (utf8 "id: 7\nretry: 900\n\n")
  let g ← checkEq "C2: the blank line after an id/retry-only block dispatches no event"
    (#[] : Array Event) blankEvents
  let h ← checkEq "C2: the blank line leaves the state the terminated lines set"
    ({ lastEventId := "7", retry := some 900 } : State) blankState
  let (midEvents, midState) := feedAllState (utf8 "data: a\nid: 9\ndata: b\n\n")
  let i ← checkEq "C2: an id line in the middle of a block is bound on the dispatched event"
    (#[eventWith "message" "a\nb" "9"] : Array Event) midEvents
  let j ← checkEq "C2: the middle id line's value is also the state's last event ID"
    ({ lastEventId := "9" } : State) midState
  pure (a && b && c && d && e && f && g && h && i && j)

/-! ## End of input -/

/-- End of input separates a terminated line from a final unterminated one. The terminated-line
controls run first; then pending data without its blank line and a final unterminated line are
asserted to emit nothing and to leave the terminated lines' state alone. -/
def checkIncompleteEOF : IO Bool := do
  let (controlRetry, _) := Parser.feed Parser.initial (utf8 "retry: 900\n")
  let a ← checkEq "C3 control: a terminated retry line updates retry"
    (some 900) controlRetry.state.retry
  let (controlId, _) := Parser.feed Parser.initial (utf8 "id: 7\n")
  let b ← checkEq "C3 control: a terminated id line updates lastEventId"
    "7" controlId.state.lastEventId
  let c ← checkEq "C3 control: a complete blank-terminated event is emitted"
    (#[message "x"] : Array Event) (feedAll (utf8 "data: x\n\n"))
  let invalidControl ← checkEq "C3 control: replacement acts on a terminated invalid line"
    (#[message "\uFFFD(\uFFFD"] : Array Event)
    (feedAll (utf8 "data: " ++ rawBytes [0xE2, 0x28, 0xA1] ++ utf8 "\n\n"))
  let (pendingData, pendingEvents) := Parser.feed Parser.initial (utf8 "data: x\n")
  let d ← checkEq "C3: a terminated data line without its blank line emits nothing"
    (#[] : Array Event) pendingEvents
  let e ← checkEq "C3: finish drops the pending data line without an event and without state"
    ({} : State) (Parser.finish pendingData).state
  let (mixed, mixedEvents) := Parser.feed Parser.initial (utf8 "id: 3\ndata: x\n")
  let f ← checkEq "C3: a block whose blank line never arrives emits nothing"
    (#[] : Array Event) mixedEvents
  let g ← checkEq "C3: the terminated id line in that block did set lastEventId"
    ({ lastEventId := "3" } : State) mixed.state
  let h ← checkEq "C3: finish keeps the terminated id line's state and drops the pending data"
    ({ lastEventId := "3" } : State) (Parser.finish mixed).state
  let (unterminatedRetry, retryEvents) := Parser.feed Parser.initial (utf8 "retry: 900")
  let i ← checkEq "C3: a final unterminated retry line emits nothing"
    (#[] : Array Event) retryEvents
  let j ← checkEq "C3: a final unterminated retry line leaves retry unchanged"
    none unterminatedRetry.state.retry
  let k ← checkEq "C3: finish does not process the unterminated retry line"
    none (Parser.finish unterminatedRetry).state.retry
  let (unterminatedId, idEvents) := Parser.feed Parser.initial (utf8 "id: 7")
  let l ← checkEq "C3: a final unterminated id line emits nothing"
    (#[] : Array Event) idEvents
  let m ← checkEq "C3: a final unterminated id line leaves lastEventId unchanged"
    ({} : State) unterminatedId.state
  let n ← checkEq "C3: finish does not process the unterminated id line"
    ({} : State) (Parser.finish unterminatedId).state
  let (invalidPending, invalidEvents) := Parser.feed Parser.initial
    (utf8 "data: " ++ rawBytes [0xE2, 0x28, 0xA1])
  let o ← checkEq "C3: a final unterminated invalid sequence emits nothing"
    (#[] : Array Event) invalidEvents
  let p ← checkEq "C3: finish drops the unterminated invalid line before decoding"
    ({} : State) (Parser.finish invalidPending).state
  pure (a && b && c && invalidControl && d && e && f && g && h && i && j && k && l && m && n && o && p)

/-! ## Serialization -/

/-- A serialized event parses back to itself, including newline-bearing payloads. -/
def checkSerialization : IO Bool := do
  let simple := message "hello"
  let a ← checkEq "C4: a serialized message parses back to the same event"
    #[simple] (feedAll (serialize simple))
  let b ← checkEq "C4: a message block is its id, data, and blank lines"
    (some "id: \ndata: hello\n\n") (String.fromUTF8? (serialize simple))
  let twoLines : Event := { eventType := "message", data := "line one\nline two" }
  let c ← checkEq "C4: a payload with an internal newline round-trips"
    #[twoLines] (feedAll (serialize twoLines))
  let trailing : Event := { eventType := "message", data := "a\n" }
  let d ← checkEq "C4: a payload with a trailing newline round-trips"
    #[trailing] (feedAll (serialize trailing))
  let singleNewline : Event := { eventType := "message", data := "\n" }
  let e ← checkEq "C4: a payload of one newline round-trips"
    #[singleNewline] (feedAll (serialize singleNewline))
  let emptyData : Event := { eventType := "message", data := "" }
  let f ← checkEq "C4: an empty payload still dispatches and round-trips"
    #[emptyData] (feedAll (serialize emptyData))
  let custom : Event := { eventType := "update", data := "x:y", lastEventId := "42" }
  let g ← checkEq "C4: the event type and last event ID round-trip"
    #[custom] (feedAll (serialize custom))
  let h ← checkEq "C4: a full block writes its event, id, and data lines then the blank line"
    (some "event: update\nid: 42\ndata: x:y\n\n") (String.fromUTF8? (serialize custom))
  let prior : Event := { eventType := "message", data := "first", lastEventId := "7" }
  let reset : Event := { eventType := "message", data := "second", lastEventId := "" }
  let composed := serialize prior ++ serialize reset
  let i ← checkEq "C4: an id-bearing event followed by an empty-id event writes both id lines"
    (some "id: 7\ndata: first\n\nid: \ndata: second\n\n") (String.fromUTF8? composed)
  let (composedParser, composedEvents) := Parser.feed Parser.initial composed
  let j ← checkEq "C4: the composed stream dispatches both events with their exact last event IDs"
    (#[prior, reset] : Array Event) composedEvents
  let k ← checkEq "C4: the empty-id reset leaves the final parser state empty"
    ({} : State) composedParser.state
  pure (a && b && c && d && e && f && g && h && i && j && k)

end SseCheck

open SseCheck

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkOneEvent) && allOk
  allOk := (← checkMultipleDataLines) && allOk
  allOk := (← checkComments) && allOk
  allOk := (← checkLineEndings) && allOk
  allOk := (← checkBOM) && allOk
  allOk := (← checkSplitEvent) && allOk
  allOk := (← checkMultibyteUTF8) && allOk
  allOk := (← checkInvalidUTF8) && allOk
  allOk := (← checkIdNUL) && allOk
  allOk := (← checkIdReset) && allOk
  allOk := (← checkRetry) && allOk
  allOk := (← checkStateWithoutDispatch) && allOk
  allOk := (← checkIncompleteEOF) && allOk
  allOk := (← checkSerialization) && allOk
  if allOk then
    IO.println "sse check: all assertions passed"
  else
    throw (IO.userError "sse check: at least one assertion failed")
