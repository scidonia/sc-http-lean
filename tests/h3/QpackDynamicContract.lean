/-
  Contract: the pure QPACK dynamic table, encoder stream, blocked field sections and decoder
  stream over in-memory `ByteArray`/`Decoder.State` values.

  Actor: a server QPACK encoder sending encoder-stream instructions and dynamic field sections
  to a client decoder, and a client decoder emitting decoder-stream instructions; plus a table
  consumer exercising dynamic-table arithmetic.

  Boundary: the public `Http.H3.Qpack` entries (`Table`, `Decoder`, `Encoder`'s decoder-stream
  decoder and encoder-stream encode helpers), invoked as pure functions over in-memory values.
  No socket, clock, external process, or public network is used.

  Given: in-memory wire bytes and values at the RFC 9204 Appendix B.2-B.5 boundaries and the
  dynamic-table/Required-Insert-Count/Delta-Base arithmetic boundaries, each refusal case
  paired with a valid control exercising the same codec entry.

  Outcome: exact dynamic-table sizes, eviction, insert-count and lookup arithmetic; exact
  encoder-stream and decoder-stream instruction bytes; Appendix B.2-B.5 end-to-end state,
  fields and queued decoder-stream bytes; blocked-stream storage, resolution order and
  cancellation; and typed errors with the QPACK error codes. Every assertion prints
  `PASS <label>` or `FAIL <label>`: `detail`; the process exits nonzero when any assertion
  fails.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h3/QpackDynamicContract.lean
-/
import Http.H3

set_option maxRecDepth 10000

open Http.H3
open Http.H3.Qpack

namespace QpackDynamicContract

/-! ## Values and reporting -/

def octets (values : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (values.map UInt8.ofNat))

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun b =>
    let n := b.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def checkTrue (label : String) (condition : Bool) (detail : String) : IO Bool :=
  if condition then pass label else fail label detail

def checkNat (label : String) (actual expected : Nat) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {expected}, got {actual}"

def checkBytes (label : String) (actual expected : ByteArray) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected [{hex expected}], got [{hex actual}]"

def checkCode (label : String) (actual expected : Http.H3.Error.Code) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {reprStr expected}, got {reprStr actual}"

def mkField (name value : String) : Field := ⟨name.toUTF8, value.toUTF8⟩

def authField : Field := mkField ":authority" "www.example.com"
def pathField : Field := mkField ":path" "/sample/path"
def customKeyVal : Field := mkField "custom-key" "custom-value"
def customKeyVal2 : Field := mkField "custom-key" "custom-value2"

def checkField? (label : String) (actual : Option Field)
    (expectedName expectedValue : String) : IO Bool :=
  match actual with
  | some field =>
    if field.name == expectedName.toUTF8 && field.value == expectedValue.toUTF8 then pass label
    else fail label
      s!"expected ({expectedName}, {expectedValue}), got ({hex field.name}, {hex field.value})"
  | none => fail label s!"expected ({expectedName}, {expectedValue}), got none"

def checkNoField (label : String) (actual : Option Field) : IO Bool :=
  match actual with
  | none => pass label
  | some field => fail label s!"expected none, got {reprStr field}"

def checkTableErr {α : Type} (label : String) (actual : Except Table.Error α)
    (expected : Table.Error) (expectedCode : Http.H3.Error.Code) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected && Table.Error.h3Code e == expectedCode then pass label
    else fail label
      s!"expected {reprStr expected} -> {reprStr expectedCode}, got {reprStr e} -> {reprStr (Table.Error.h3Code e)}"
  | .ok _ => fail label s!"expected error {reprStr expected}, got success"

def checkTableNat (label : String) (actual : Except Table.Error Nat) (expected : Nat) : IO Bool :=
  match actual with
  | .ok n => checkNat label n expected
  | .error e => fail label s!"expected {expected}, got error {e}"

def checkTableBase (label : String) (actual : Except Table.Error Nat) (expected : Nat) : IO Bool :=
  match actual with
  | .ok n => checkNat label n expected
  | .error e => fail label s!"expected {expected}, got error {e}"

def expectTable (label : String) (actual : Except Table.Error Table.DynamicTable)
    (k : Table.DynamicTable → IO Bool) : IO Bool :=
  match actual with
  | .ok t => k t
  | .error e => fail label s!"expected success, got error {e}"

def blockedAt? (arr : Array Decoder.BlockedSection) (i : Nat) : Option Decoder.BlockedSection :=
  if h : i < arr.size then some arr[i] else none

def resolvedAt? (arr : Array Decoder.ResolvedSection) (i : Nat) : Option Decoder.ResolvedSection :=
  if h : i < arr.size then some arr[i] else none

def checkTableShape (label : String) (t : Table.DynamicTable) (capacity maxCapacity size insertCount : Nat) :
    IO Bool :=
  if t.capacity == capacity && t.maxCapacity == maxCapacity && t.size == size
      && t.insertCount == insertCount then pass label
  else fail label
    s!"got capacity={t.capacity} maxCapacity={t.maxCapacity} size={t.size} insertCount={t.insertCount}, expected capacity={capacity} maxCapacity={maxCapacity} size={size} insertCount={insertCount}"

def insertAll (table : Table.DynamicTable) (fields : List Field) :
    Except Table.Error Table.DynamicTable :=
  match fields with
  | [] => .ok table
  | field :: rest =>
    match Table.insertField table field with
    | .ok next => insertAll next rest
    | .error e => .error e

def makeTable (maxCapacity : Nat) (capacity : Nat) (fields : List Field) :
    Except Table.Error Table.DynamicTable := do
  let table ← Table.setCapacity (Table.empty maxCapacity) capacity
  insertAll table fields

def checkFeedErr (label : String) (state : Decoder.State) (bytes : ByteArray)
    (expected : Decoder.Error) (expectedCode : Http.H3.Error.Code) : IO Bool :=
  match Decoder.feedEncoderStream state bytes with
  | .error e =>
    if e == expected && Decoder.Error.h3Code e == expectedCode then pass label
    else fail label
      s!"expected {reprStr expected} -> {reprStr expectedCode}, got {reprStr e} -> {reprStr (Decoder.Error.h3Code e)}"
  | .ok _ => fail label s!"expected error {reprStr expected}, got success"

def checkSectionErr (label : String) (state : Decoder.State) (streamId : Nat)
    (bytes : ByteArray) (expected : Decoder.Error) (expectedCode : Http.H3.Error.Code) :
    IO Bool :=
  match Decoder.decodeFieldSection state streamId bytes with
  | .error e =>
    if e == expected && Decoder.Error.h3Code e == expectedCode then pass label
    else fail label
      s!"expected {reprStr expected} -> {reprStr expectedCode}, got {reprStr e} -> {reprStr (Decoder.Error.h3Code e)}"
  | .ok _ => fail label s!"expected error {reprStr expected}, got success"

def checkSectionOk (label : String) (state : Decoder.State) (streamId : Nat)
    (bytes : ByteArray) (expectedFields : Array Field) (expectedBlocked : Bool)
    (expectedRic : Nat) : IO Bool :=
  match Decoder.decodeFieldSection state streamId bytes with
  | .ok result =>
    if result.fields == expectedFields && result.blocked == expectedBlocked
        && result.requiredInsertCount == expectedRic then pass label
    else fail label
      s!"got fields={reprStr result.fields} blocked={result.blocked} ric={result.requiredInsertCount}, expected fields={reprStr expectedFields} blocked={expectedBlocked} ric={expectedRic}"
  | .error e => fail label s!"expected success, got error {e}"

def checkEncoderInstr (label : String) (bytes : ByteArray) (offset : Nat)
    (expected : Decoder.EncoderInstruction) (expectedNext : Nat) : IO Bool :=
  match Decoder.decodeEncoderInstruction bytes offset with
  | .ok (instruction, next) =>
    if instruction == expected && next == expectedNext then pass label
    else fail label
      s!"expected ({reprStr expected}, {expectedNext}), got ({reprStr instruction}, {next})"
  | .error e => fail label s!"expected {reprStr expected}, got error {e}"

def checkEncoderInstrErr (label : String) (bytes : ByteArray) (offset : Nat)
    (expected : Decoder.Error) (expectedCode : Http.H3.Error.Code) : IO Bool :=
  match Decoder.decodeEncoderInstruction bytes offset with
  | .error e =>
    if e == expected && Decoder.Error.h3Code e == expectedCode then pass label
    else fail label
      s!"expected {reprStr expected} -> {reprStr expectedCode}, got {reprStr e} -> {reprStr (Decoder.Error.h3Code e)}"
  | .ok _ => fail label s!"expected error {reprStr expected}, got success"

def checkDecInstrOk (label : String) (actual : Except Decoder.Error ByteArray)
    (expected : ByteArray) : IO Bool :=
  match actual with
  | .ok bytes => checkBytes label bytes expected
  | .error e => fail label s!"expected [{hex expected}], got error {e}"

def checkDecInstrErr (label : String) (actual : Except Decoder.Error ByteArray)
    (expected : Decoder.Error) (expectedCode : Http.H3.Error.Code) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected && Decoder.Error.h3Code e == expectedCode then pass label
    else fail label
      s!"expected {reprStr expected} -> {reprStr expectedCode}, got {reprStr e} -> {reprStr (Decoder.Error.h3Code e)}"
  | .ok bytes => fail label s!"expected error {reprStr expected}, got [{hex bytes}]"

def checkPendingStream (label : String) (state : Decoder.State) (expected : ByteArray) :
    IO Bool :=
  match Decoder.pendingDecoderStream state with
  | .ok bytes => checkBytes label bytes expected
  | .error e => fail label s!"error {e}"

def takeDecoderStreamCheck (state : Decoder.State) (expected : ByteArray) :
    Except String Decoder.State :=
  match Decoder.takeDecoderStream state with
  | .error e => .error s!"decoder error {e}"
  | .ok (bytes, cleared) =>
    if bytes != expected then .error s!"expected [{hex expected}], got [{hex bytes}]"
    else if !(Decoder.pendingDecoderInstructions cleared).isEmpty then
      .error "queue was not cleared"
    else .ok cleared

/-! ## Dynamic table arithmetic -/

def cap220 : ByteArray := octets [0x3f, 0xbd, 0x01]

def checkTableGroup : IO Bool := do
  let mut ok := true
  ok := (← checkNat "Table.maxCapacityLimit is 2^30 - 1"
    Table.maxCapacityLimit 0x3fffffff) && ok
  ok := (← checkNat "entrySize custom-key/custom-value is name + value + 32"
    (Table.entrySize customKeyVal) 54) && ok
  ok := (← checkNat "entrySize :authority/www.example.com is 57"
    (Table.entrySize authField) 57) && ok
  ok := (← checkNat "entrySize :path//sample/path is 49"
    (Table.entrySize pathField) 49) && ok
  ok := (← checkNat "entrySize of two empty octets is 32"
    (Table.entrySize (mkField "" "")) 32) && ok
  let empty0 := Table.empty 0
  ok := (← checkTableShape "Table.empty 0 has capacity 0 maxCapacity 0 size 0 insertCount 0"
    empty0 0 0 0 0) && ok
  ok := (← checkTrue "Table.empty 0 has no entries" empty0.entries.isEmpty
    s!"entries={reprStr empty0.entries}") && ok
  let empty220 := Table.empty 220
  ok := (← checkTableShape "Table.empty 220 has capacity 0 maxCapacity 220 size 0 insertCount 0"
    empty220 0 220 0 0) && ok
  -- setCapacity refusals.
  ok := (← checkTableErr "setCapacity refuses capacity above 2^30 - 1"
    (Table.setCapacity (Table.empty 0x3fffffff) 0x40000000)
    (.capacityAboveLimit 0x40000000) Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← checkTableErr "setCapacity refuses capacity above negotiated maximum"
    (Table.setCapacity (Table.empty 100) 101)
    (.capacityExceedsMaximum 101 100) Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← checkTableErr "setCapacity refuses nonzero capacity with zero maximum"
    (Table.setCapacity (Table.empty 0) 1)
    (.capacityExceedsMaximum 1 0) Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← expectTable "setCapacity accepts capacity at the negotiated maximum"
    (Table.setCapacity (Table.empty 100) 100) fun t => do
      checkTableShape "setCapacity 100 sets capacity 100 and preserves maxCapacity 100"
        t 100 100 0 0) && ok
  -- Lowering capacity evicts oldest entries and preserves insertCount.
  ok := (← expectTable "lowering capacity evicts oldest and preserves insertCount"
    (makeTable 220 220 [authField, pathField]) fun t => do
      match Table.setCapacity t 60 with
      | .error e => fail "setCapacity 60 on a 106-octet table with two entries" s!"error {e}"
      | .ok lowered =>
        let mut inner := true
        inner := (← checkTableShape "setCapacity 60 leaves capacity 60, max 220, size 49, insertCount 2"
          lowered 60 220 49 2) && inner
        inner := (← checkTrue "setCapacity 60 evicts the oldest :authority entry and keeps :path"
          (lowered.entries == #[pathField]) s!"entries={reprStr lowered.entries}") && inner
        pure inner) && ok
  ok := (← expectTable "lowering capacity below every entry evicts all while preserving insertCount"
    (makeTable 220 220 [authField, pathField]) fun t => do
      match Table.setCapacity t 40 with
      | .error e => fail "setCapacity 40 on a two-entry table" s!"error {e}"
      | .ok lowered =>
        let mut inner := true
        inner := (← checkTableShape "setCapacity 40 leaves capacity 40, size 0, insertCount 2"
          lowered 40 220 0 2) && inner
        inner := (← checkTrue "setCapacity 40 evicts every entry"
          lowered.entries.isEmpty s!"entries={reprStr lowered.entries}") && inner
        pure inner) && ok
  -- insert refuses entryTooLarge and leaves the table unchanged; no clear-table success.
  ok := (← expectTable "insert refuses an entry larger than capacity leaving the table unchanged"
    (makeTable 220 50 [pathField]) fun t => do
      let mut inner := true
      inner := (← checkTableErr "insert refuses :authority size 57 over capacity 50"
        (Table.insert t ":authority".toUTF8 "www.example.com".toUTF8)
        (.entryTooLarge 57 50) Http.H3.Error.Code.qpackEncoderStreamError) && inner
      inner := (← checkTableShape "table is unchanged after entryTooLarge"
        t 50 220 49 1) && inner
      inner := (← checkField? "table still holds :path after entryTooLarge"
        (Table.lookupAbsolute? t 0) ":path" "/sample/path") && inner
      pure inner) && ok
  ok := (← checkTableErr "insert on capacity 0 refuses the entry"
    (Table.insert (Table.empty 220) "a".toUTF8 "b".toUTF8)
    (.entryTooLarge 34 0) Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← checkTableErr "insertField on capacity 0 refuses the entry"
    (Table.insertField (Table.empty 220) (mkField "custom-key" "custom-value"))
    (.entryTooLarge 54 0) Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← expectTable "insert at exact capacity accepts the control"
    (makeTable 220 34 [] ) fun t => do
      match Table.insert t "a".toUTF8 "b".toUTF8 with
      | .error e => fail "insert at exact capacity accepts the control" s!"error {e}"
      | .ok next =>
        let mut inner := true
        inner := (← checkTableShape "insert at exact capacity leaves size 34, insertCount 1"
          next 34 220 34 1) && inner
        inner := (← checkField? "insert at exact capacity stores a: b"
          (Table.lookupAbsolute? next 0) "a" "b") && inner
        pure inner) && ok
  -- In-capacity insert evicts oldest until size <= capacity - entrySize.
  ok := (← expectTable "in-capacity insert evicts oldest to fit and increments insertCount"
    (makeTable 220 110 [authField, pathField]) fun t => do
      match Table.insert t "custom-key".toUTF8 "custom-value".toUTF8 with
      | .error e => fail "insert custom-key into capacity 110 table" s!"error {e}"
      | .ok next =>
        let mut inner := true
        inner := (← checkTableShape "insert leaves size 103, capacity 110, insertCount 3"
          next 110 220 103 3) && inner
        inner := (← checkTrue "insert evicts :authority and keeps newest-first [custom-key, :path]"
          (next.entries == #[customKeyVal, pathField]) s!"entries={reprStr next.entries}") && inner
        pure inner) && ok
  -- insertField agrees with insert.
  ok := (← expectTable "insertField inserts the same entry as insert"
    (makeTable 220 220 []) fun t => do
      match Table.insertField t (mkField ":path" "/sample/path") with
      | .ok viaField =>
        match Table.insert t ":path".toUTF8 "/sample/path".toUTF8 with
        | .ok viaNameValue =>
          checkTrue "insertField and insert produce equal tables"
            (viaField == viaNameValue)
            s!"field={reprStr viaField} insert={reprStr viaNameValue}"
        | .error e => fail "insertField and insert produce equal tables" s!"error {e}"
      | .error e => fail "insertField and insert produce equal tables" s!"error {e}") && ok
  -- Duplicate.
  ok := (← expectTable "duplicate inserts a newest copy and refuses out-of-range"
    (makeTable 220 110 [authField, pathField]) fun t => do
      match Table.insert t "custom-key".toUTF8 "custom-value".toUTF8 with
      | .error e => fail "duplicate setup insert" s!"error {e}"
      | .ok t3 =>
        match Table.duplicate t3 1 with
        | .error e => fail "duplicate relative 1 duplicates :path" s!"error {e}"
        | .ok dup =>
          let mut inner := true
          inner := (← checkTableShape "duplicate leaves size 103, capacity 110, insertCount 4"
            dup 110 220 103 4) && inner
          inner := (← checkTrue "duplicate by relative 1 puts the copy newest-first ahead of custom-key"
            (dup.entries == #[pathField, customKeyVal]) s!"entries={reprStr dup.entries}") && inner
          inner := (← checkTableErr "duplicate refuses relative index 5 out of range"
            (Table.duplicate t3 5) (.indexOutOfRange 5)
            Http.H3.Error.Code.qpackDecompressionFailed) && inner
          inner := (← checkTableErr "duplicate refuses relative index 0 on an empty table"
            (Table.duplicate (Table.empty 220) 0) (.indexOutOfRange 0)
            Http.H3.Error.Code.qpackDecompressionFailed) && inner
          inner := (← expectTable "duplicate relative 0 control duplicates the newest entry"
            (Table.duplicate t3 0) fun newest => do
              let mut good := true
              good := (← checkTableShape "duplicate relative 0 leaves two 54-octet copies, size 108, insertCount 4"
                newest 110 220 108 4) && good
              good := (← checkField? "duplicate relative 0's newest entry is custom-key"
                (Table.lookupRelative? newest 0) "custom-key" "custom-value") && good
              pure good) && inner
          pure inner) && ok
  -- Relative/absolute/post-base lookups and eviction behavior.
  ok := (← expectTable "relative, absolute and post-base lookups resolve an inserted table"
    (makeTable 220 220 [authField, pathField, customKeyVal]) fun t => do
      let mut inner := true
      inner := (← checkField? "lookupRelative? 0 is newest custom-key"
        (Table.lookupRelative? t 0) "custom-key" "custom-value") && inner
      inner := (← checkField? "lookupRelative? 1 is :path"
        (Table.lookupRelative? t 1) ":path" "/sample/path") && inner
      inner := (← checkField? "lookupRelative? 2 is oldest :authority"
        (Table.lookupRelative? t 2) ":authority" "www.example.com") && inner
      inner := (← checkNoField "lookupRelative? 3 is none" (Table.lookupRelative? t 3)) && inner
      inner := (← checkField? "lookupAbsolute? 0 is :authority"
        (Table.lookupAbsolute? t 0) ":authority" "www.example.com") && inner
      inner := (← checkField? "lookupAbsolute? 1 is :path"
        (Table.lookupAbsolute? t 1) ":path" "/sample/path") && inner
      inner := (← checkField? "lookupAbsolute? 2 is custom-key"
        (Table.lookupAbsolute? t 2) "custom-key" "custom-value") && inner
      inner := (← checkNoField "lookupAbsolute? 3 is none" (Table.lookupAbsolute? t 3)) && inner
      inner := (← checkField? "lookupRelativeFromBase? base 3 relative 0 is custom-key"
        (Table.lookupRelativeFromBase? t 3 0) "custom-key" "custom-value") && inner
      inner := (← checkField? "lookupRelativeFromBase? base 3 relative 2 is :authority"
        (Table.lookupRelativeFromBase? t 3 2) ":authority" "www.example.com") && inner
      inner := (← checkField? "lookupRelativeFromBase? base 2 relative 0 is :path"
        (Table.lookupRelativeFromBase? t 2 0) ":path" "/sample/path") && inner
      inner := (← checkNoField "lookupRelativeFromBase? base 0 relative 0 is none"
        (Table.lookupRelativeFromBase? t 0 0)) && inner
      inner := (← checkNoField "lookupRelativeFromBase? base 3 relative 3 is none"
        (Table.lookupRelativeFromBase? t 3 3)) && inner
      inner := (← checkField? "lookupPostBase? base 1 post 0 is :path"
        (Table.lookupPostBase? t 1 0) ":path" "/sample/path") && inner
      inner := (← checkField? "lookupPostBase? base 0 post 0 is :authority"
        (Table.lookupPostBase? t 0 0) ":authority" "www.example.com") && inner
      inner := (← checkNoField "lookupPostBase? base 1 post 2 is none"
        (Table.lookupPostBase? t 1 2)) && inner
      pure inner) && ok
  ok := (← expectTable "eviction removes lookup access to evicted absolute entries"
    (makeTable 220 220 [authField, pathField, customKeyVal]) fun t => do
      match Table.setCapacity t 150 with
      | .error e => fail "eviction lookup check setup" s!"error {e}"
      | .ok evicted =>
        let mut inner := true
        inner := (← checkTableShape "setCapacity 150 evicts :authority leaving size 103 insertCount 3"
          evicted 150 220 103 3) && inner
        inner := (← checkNoField "evicted absolute index 0 is gone"
          (Table.lookupAbsolute? evicted 0)) && inner
        inner := (← checkField? "retained absolute index 1 is :path"
          (Table.lookupAbsolute? evicted 1) ":path" "/sample/path") && inner
        inner := (← checkField? "retained absolute index 2 is custom-key"
          (Table.lookupAbsolute? evicted 2) "custom-key" "custom-value") && inner
        inner := (← checkNoField "relative index 2 is gone after eviction"
          (Table.lookupRelative? evicted 2)) && inner
        inner := (← checkField? "relative index 0 is still custom-key"
          (Table.lookupRelative? evicted 0) "custom-key" "custom-value") && inner
        pure inner) && ok
  -- maxEntries and fullRange.
  ok := (← checkNat "maxEntries 220 is 6" (Table.maxEntries 220) 6) && ok
  ok := (← checkNat "fullRange 220 is 12" (Table.fullRange 220) 12) && ok
  ok := (← checkNat "maxEntries 0 is 0" (Table.maxEntries 0) 0) && ok
  ok := (← checkNat "fullRange 0 is 0" (Table.fullRange 0) 0) && ok
  ok := (← checkNat "maxEntries 32 is 1" (Table.maxEntries 32) 1) && ok
  ok := (← checkNat "fullRange 32 is 2" (Table.fullRange 32) 2) && ok
  ok := (← checkNat "maxEntries 0x3fffffff is 33554431"
    (Table.maxEntries 0x3fffffff) 33554431) && ok
  -- Required Insert Count encode/decode.
  ok := (← checkTableNat "encodeRequiredInsertCount 0 is 0 even with zero max capacity"
    (Table.encodeRequiredInsertCount 0 0) 0) && ok
  ok := (← checkTableNat "encodeRequiredInsertCount 220 required 0 is 0"
    (Table.encodeRequiredInsertCount 220 0) 0) && ok
  ok := (← checkTableNat "encodeRequiredInsertCount 220 required 1 is 2"
    (Table.encodeRequiredInsertCount 220 1) 2) && ok
  ok := (← checkTableNat "encodeRequiredInsertCount 220 required 6 is 7"
    (Table.encodeRequiredInsertCount 220 6) 7) && ok
  ok := (← checkTableNat "encodeRequiredInsertCount 220 required 11 is 12"
    (Table.encodeRequiredInsertCount 220 11) 12) && ok
  ok := (← checkTableNat "encodeRequiredInsertCount 220 required 12 wraps to 1"
    (Table.encodeRequiredInsertCount 220 12) 1) && ok
  ok := (← checkTableNat "encodeRequiredInsertCount 220 required 13 wraps to 2"
    (Table.encodeRequiredInsertCount 220 13) 2) && ok
  ok := (← checkTableErr "encodeRequiredInsertCount refuses required above 2^62 - 1"
    (Table.encodeRequiredInsertCount 220 4611686018427387904)
    (.invalidInsertCount "required insert count exceeds 2^62 - 1")
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  ok := (← checkTableErr "encodeRequiredInsertCount refuses nonzero required with zero max capacity"
    (Table.encodeRequiredInsertCount 0 1)
    (.invalidInsertCount "maximum table capacity admits no dynamic table entries")
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  ok := (← checkTableNat "decodeRequiredInsertCount encoded 0 is 0"
    (Table.decodeRequiredInsertCount 220 0 0) 0) && ok
  ok := (← checkTableNat "decodeRequiredInsertCount encoded 2 at insertCount 0 is 1"
    (Table.decodeRequiredInsertCount 220 0 2) 1) && ok
  ok := (← checkTableNat "decodeRequiredInsertCount encoded 3 at insertCount 2 is 2"
    (Table.decodeRequiredInsertCount 220 2 3) 2) && ok
  ok := (← checkTableNat "decodeRequiredInsertCount encoded 2 at insertCount 2 is 1"
    (Table.decodeRequiredInsertCount 220 2 2) 1) && ok
  ok := (← checkTableNat "decodeRequiredInsertCount encoded 1 at insertCount 11 wraps to 12"
    (Table.decodeRequiredInsertCount 220 11 1) 12) && ok
  ok := (← checkTableNat "decodeRequiredInsertCount encoded 2 at insertCount 11 is 13"
    (Table.decodeRequiredInsertCount 220 11 2) 13) && ok
  ok := (← checkTableNat "decodeRequiredInsertCount encoded 7 at insertCount 11 wraps to 6"
    (Table.decodeRequiredInsertCount 220 11 7) 6) && ok
  ok := (← checkTableErr "decodeRequiredInsertCount refuses encoded 1 naming required 0"
    (Table.decodeRequiredInsertCount 220 0 1)
    (.invalidInsertCount "encoded insert count names required insert count zero")
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  ok := (← checkTableErr "decodeRequiredInsertCount refuses encoded 1 at insertCount 2"
    (Table.decodeRequiredInsertCount 220 2 1)
    (.invalidInsertCount "encoded insert count names required insert count zero")
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  ok := (← checkTableErr "decodeRequiredInsertCount refuses encoded 12 wrapping below zero"
    (Table.decodeRequiredInsertCount 220 2 12)
    (.invalidInsertCount "encoded insert count wraps below zero")
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  ok := (← checkTableErr "decodeRequiredInsertCount refuses encoded above the full range"
    (Table.decodeRequiredInsertCount 220 2 13)
    (.invalidInsertCount "encoded insert count exceeds the full range")
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  ok := (← checkTableErr "decodeRequiredInsertCount refuses nonzero with zero max capacity"
    (Table.decodeRequiredInsertCount 0 0 1)
    (.invalidInsertCount "maximum table capacity admits no dynamic table entries")
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  ok := (← checkTableErr "decodeRequiredInsertCount refuses encoded above 2^62 - 1"
    (Table.decodeRequiredInsertCount 220 0 4611686018427387904)
    (.invalidInsertCount "encoded insert count exceeds 2^62 - 1")
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  -- baseOf Delta Base resolution.
  ok := (← checkTableBase "baseOf required 4 positive delta 2 is base 6"
    (Table.baseOf 4 false 2) 6) && ok
  ok := (← checkTableBase "baseOf required 0 positive delta 0 is base 0"
    (Table.baseOf 0 false 0) 0) && ok
  ok := (← checkTableBase "baseOf required max positive delta 0 is max"
    (Table.baseOf 4611686018427387903 false 0) 4611686018427387903) && ok
  ok := (← checkTableBase "baseOf required 4 negative delta 0 is base 3"
    (Table.baseOf 4 true 0) 3) && ok
  ok := (← checkTableBase "baseOf required 4 negative delta 3 is base 0"
    (Table.baseOf 4 true 3) 0) && ok
  ok := (← checkTableErr "baseOf refuses positive overflow"
    (Table.baseOf 4611686018427387903 false 1)
    (.invalidDeltaBase 4611686018427387903 1)
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  ok := (← checkTableErr "baseOf refuses negative underflow delta equal to required"
    (Table.baseOf 4 true 4) (.invalidDeltaBase 4 4)
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  ok := (← checkTableErr "baseOf refuses negative delta with required 0"
    (Table.baseOf 0 true 0) (.invalidDeltaBase 0 0)
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  -- Table.Error.h3Code mapping.
  ok := (← checkCode "Table.Error.h3Code capacityAboveLimit is QPACK_ENCODER_STREAM_ERROR"
    (Table.Error.h3Code (.capacityAboveLimit 1))
    Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← checkCode "Table.Error.h3Code capacityExceedsMaximum is QPACK_ENCODER_STREAM_ERROR"
    (Table.Error.h3Code (.capacityExceedsMaximum 1 0))
    Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← checkCode "Table.Error.h3Code entryTooLarge is QPACK_ENCODER_STREAM_ERROR"
    (Table.Error.h3Code (.entryTooLarge 1 0))
    Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← checkCode "Table.Error.h3Code indexOutOfRange is QPACK_DECOMPRESSION_FAILED"
    (Table.Error.h3Code (.indexOutOfRange 0))
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  ok := (← checkCode "Table.Error.h3Code invalidInsertCount is QPACK_DECOMPRESSION_FAILED"
    (Table.Error.h3Code (.invalidInsertCount "x"))
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  ok := (← checkCode "Table.Error.h3Code invalidDeltaBase is QPACK_DECOMPRESSION_FAILED"
    (Table.Error.h3Code (.invalidDeltaBase 0 0))
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  pure ok

/-! ## Encoder-stream instructions and feedEncoderStream -/

def insAuthWWW : ByteArray := octets [0xc0, 0x0f] ++ "www.example.com".toUTF8
def insPathSample : ByteArray := octets [0xc1, 0x0c] ++ "/sample/path".toUTF8
def insCustomKeyVal : ByteArray :=
  octets [0x4a] ++ "custom-key".toUTF8 ++ octets [0x0c] ++ "custom-value".toUTF8
def dup0 : ByteArray := octets [0x00]
def dup2 : ByteArray := octets [0x02]
def insCustomVal2 : ByteArray := octets [0x81, 0x0d] ++ "custom-value2".toUTF8

def checkEncoderStreamGroup : IO Bool := do
  let mut ok := true
  -- Exact instruction decode.
  ok := (← checkEncoderInstr "decode Set Dynamic Table Capacity 220 from 3fbd01"
    cap220 0 (.setCapacity 220) 3) && ok
  ok := (← checkEncoderInstr "decode Insert With Name Reference T=1 static c00f value"
    insAuthWWW 0 (.insertWithNameReference true 0 "www.example.com".toUTF8) 17) && ok
  ok := (← checkEncoderInstr "decode Insert With Name Reference T=0 dynamic 810d value"
    insCustomVal2 0 (.insertWithNameReference false 1 "custom-value2".toUTF8) 15) && ok
  ok := (← checkEncoderInstr "decode Insert Without Name Reference 4a...0c..."
    insCustomKeyVal 0
    (.insertWithoutNameReference "custom-key".toUTF8 "custom-value".toUTF8) 24) && ok
  ok := (← checkEncoderInstr "decode Duplicate 02"
    dup2 0 (.duplicate 2) 1) && ok
  ok := (← checkEncoderInstr "decodeEncoderInstruction reads at a nonzero offset"
    (octets [0xaa, 0x02]) 1 (.duplicate 2) 2) && ok
  let b2Chunk := cap220 ++ insAuthWWW ++ insPathSample
  match Decoder.decodeEncoderInstructions b2Chunk 0 with
  | .ok instructions =>
    let expected : Array Decoder.EncoderInstruction := #[
      .setCapacity 220,
      .insertWithNameReference true 0 "www.example.com".toUTF8,
      .insertWithNameReference true 1 "/sample/path".toUTF8]
    ok := (← checkTrue "decodeEncoderInstructions decodes capacity and two name-reference inserts"
      (instructions == expected) s!"got {reprStr instructions}") && ok
  | .error e =>
    ok := (← fail "decodeEncoderInstructions decodes capacity and two name-reference inserts"
      s!"error {e}") && ok
  ok := (← checkEncoderInstrErr "decodeEncoderInstruction refuses a truncated instruction"
    (octets [0x3f]) 0 (.encoderStream "truncated encoder stream instruction")
    Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← checkEncoderInstr "decodeEncoderInstruction accepts the complete capacity control"
    cap220 0 (.setCapacity 220) 3) && ok
  -- Exact instruction encode through the Encoder helpers.
  let encCheck (label : String) (actual : Except Encoder.Error ByteArray)
      (expected : ByteArray) : IO Bool :=
    match actual with
    | .ok bytes => checkBytes label bytes expected
    | .error e => fail label s!"expected [{hex expected}], got error {e}"
  ok := (← encCheck "encodeSetCapacity 220 is 3fbd01"
    (Encoder.encodeSetCapacity 220) cap220) && ok
  ok := (← encCheck "encodeInsertWithNameReference static 0 is c00f + bytes"
    (Encoder.encodeInsertWithNameReference true 0 "www.example.com".toUTF8) insAuthWWW) && ok
  ok := (← encCheck "encodeInsertWithNameReference dynamic 1 is 810d + bytes"
    (Encoder.encodeInsertWithNameReference false 1 "custom-value2".toUTF8) insCustomVal2) && ok
  ok := (← encCheck "encodeInsertWithoutNameReference is 4a...0c..."
    (Encoder.encodeInsertWithoutNameReference "custom-key".toUTF8 "custom-value".toUTF8)
    insCustomKeyVal) && ok
  ok := (← encCheck "encodeDuplicate 2 is 02"
    (Encoder.encodeDuplicate 2) dup2) && ok
  -- feedEncoderStream applies complete instructions, buffers partial instructions, and emits
  -- no Insert Count Increment for pending-only or no-insert chunks.
  let mut ok2 := true
  let mut s := Decoder.new 220 2 none
  match Decoder.feedEncoderStream s (octets [0x3f]) with
  | .error e => ok2 := (← fail "feed partial capacity" s!"error {e}") && ok2
  | .ok r =>
    let mut inner := true
    inner := (← checkBytes "feed pendingEncoderBytes holds partial capacity 3f"
      r.state.pendingEncoderBytes (octets [0x3f])) && inner
    inner := (← checkNat "partial capacity chunk leaves capacity 0"
      r.state.table.capacity 0) && inner
    inner := (← checkTrue "no Insert Count Increment for a pending-only chunk"
      (Decoder.pendingDecoderInstructions r.state).isEmpty
      s!"outgoing={reprStr (Decoder.pendingDecoderInstructions r.state)}") && inner
    ok2 := inner && ok2
    s := r.state
  match Decoder.feedEncoderStream s (octets [0xbd, 0x01]) with
  | .error e => ok2 := (← fail "feed capacity completion" s!"error {e}") && ok2
  | .ok r =>
    let mut inner := true
    inner := (← checkNat "completed capacity instruction sets capacity 220"
      r.state.table.capacity 220) && inner
    inner := (← checkTrue "completed capacity chunk leaves pendingEncoderBytes empty"
      r.state.pendingEncoderBytes.isEmpty
      s!"pending=[{hex r.state.pendingEncoderBytes}]") && inner
    inner := (← checkTrue "completed capacity chunk emits no Insert Count Increment"
      (Decoder.pendingDecoderInstructions r.state).isEmpty
      s!"outgoing={reprStr (Decoder.pendingDecoderInstructions r.state)}") && inner
    ok2 := inner && ok2
    s := r.state
  match Decoder.feedEncoderStream s (octets [0xc0]) with
  | .error e => ok2 := (← fail "feed partial insert first byte" s!"error {e}") && ok2
  | .ok r =>
    ok2 := (← checkBytes "partial insert first byte is buffered"
      r.state.pendingEncoderBytes (octets [0xc0])) && ok2
    s := r.state
  match Decoder.feedEncoderStream s (octets [0x0f, 0x77, 0x77]) with
  | .error e => ok2 := (← fail "feed partial insert second chunk" s!"error {e}") && ok2
  | .ok r =>
    let mut inner := true
    inner := (← checkBytes "partial insert second chunk accumulates pending bytes"
      r.state.pendingEncoderBytes (octets [0xc0, 0x0f, 0x77, 0x77])) && inner
    inner := (← checkNat "partial insert leaves insertCount 0" r.state.table.insertCount 0) && inner
    inner := (← checkTrue "no Insert Count Increment while an insert is pending"
      (Decoder.pendingDecoderInstructions r.state).isEmpty
      s!"outgoing={reprStr (Decoder.pendingDecoderInstructions r.state)}") && inner
    ok2 := inner && ok2
    s := r.state
  match Decoder.feedEncoderStream s (octets [0x77, 0x2e, 0x65, 0x78, 0x61, 0x6d, 0x70, 0x6c, 0x65, 0x2e, 0x63, 0x6f, 0x6d]) with
  | .error e => ok2 := (← fail "feed complete insert across chunks" s!"error {e}") && ok2
  | .ok r =>
    let mut inner := true
    inner := (← checkTrue "completed insert across chunks leaves pendingEncoderBytes empty"
      r.state.pendingEncoderBytes.isEmpty
      s!"pending=[{hex r.state.pendingEncoderBytes}]") && inner
    inner := (← checkNat "completed insert increments insertCount to 1"
      r.state.table.insertCount 1) && inner
    inner := (← checkNat "completed insert stores :authority www.example.com size 57"
      r.state.table.size 57) && inner
    let expectedOut : Array Decoder.DecoderInstruction := #[.insertCountIncrement 1]
    inner := (← checkTrue "completed insert emits Insert Count Increment 1"
      (Decoder.pendingDecoderInstructions r.state == expectedOut)
      s!"outgoing={reprStr (Decoder.pendingDecoderInstructions r.state)}") && inner
    ok2 := inner && ok2
  -- Refusals in feedEncoderStream, all QPACK_ENCODER_STREAM_ERROR, with controls.
  let capped : Except Decoder.Error Decoder.State := do
    let r ← Decoder.feedEncoderStream (Decoder.new 220 2 none) cap220
    pure r.state
  let cappedState := match capped with | .ok s => s | .error _ => Decoder.new 220 2 none
  ok := ok2 && ok
  ok := (← checkFeedErr "feed refuses malformed overflowing string length"
    cappedState (octets (0x5f :: List.replicate 10 0xff))
    (.encoderStream "encoder stream string: prefixed integer overflow")
    Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← checkFeedErr "feed refuses capacity above negotiated maximum"
    (Decoder.new 100 0 none) cap220
    (.encoderStreamCapacity 220 100) Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← checkFeedErr "feed refuses capacity above 2^30 - 1"
    (Decoder.new (0x40000000) 0 none) (octets [0x3f, 0xe1, 0xff, 0xff, 0xff, 0x03])
    (.encoderStreamCapacity 0x40000000 0x3fffffff)
    Http.H3.Error.Code.qpackEncoderStreamError) && ok
  match Decoder.feedEncoderStream (Decoder.new 100 0 none) (octets [0x3f, 0x45]) with
  | .ok r =>
    ok := (← checkNat "feed accepts capacity 100 at negotiated maximum control"
      r.state.table.capacity 100) && ok
  | .error e =>
    ok := (← fail "feed accepts capacity 100 at negotiated maximum control" s!"error {e}") && ok
  ok := (← checkFeedErr "feed refuses invalid static name index 99"
    cappedState (octets [0xff, 0x24, 0x00])
    (.encoderStreamIndex 99) Http.H3.Error.Code.qpackEncoderStreamError) && ok
  match Decoder.feedEncoderStream cappedState (octets [0xc0, 0x00]) with
  | .ok r =>
    ok := (← checkNat "feed accepts static name index 0 control"
      r.state.table.insertCount 1) && ok
  | .error e =>
    ok := (← fail "feed accepts static name index 0 control" s!"error {e}") && ok
  ok := (← checkFeedErr "feed refuses invalid dynamic name index 5"
    cappedState (octets [0x85, 0x00])
    (.encoderStreamIndex 5) Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← checkFeedErr "feed refuses Duplicate on an empty table"
    cappedState dup0 (.encoderStreamIndex 0) Http.H3.Error.Code.qpackEncoderStreamError) && ok
  match Decoder.feedEncoderStream cappedState insAuthWWW with
  | .ok r1 =>
    match Decoder.feedEncoderStream r1.state dup0 with
    | .ok r2 =>
      let mut inner := true
      inner := (← checkNat "Duplicate relative 0 control inserts a second entry"
        r2.state.table.insertCount 2) && inner
      inner := (← checkField? "Duplicate relative 0 control's newest entry is :authority"
        (Table.lookupRelative? r2.state.table 0) ":authority" "www.example.com") && inner
      ok := inner && ok
    | .error e =>
      ok := (← fail "Duplicate relative 0 control inserts a second entry" s!"error {e}") && ok
  | .error e =>
    ok := (← fail "Duplicate relative 0 control inserts a second entry" s!"error {e}") && ok
  let cap50 : Except Decoder.Error Decoder.State := do
    let r ← Decoder.feedEncoderStream (Decoder.new 220 0 none) (octets [0x3f, 0x13])
    pure r.state
  let cap50State := match cap50 with | .ok s => s | .error _ => Decoder.new 220 0 none
  ok := (← checkFeedErr "feed refuses an entry larger than capacity"
    cap50State insCustomKeyVal
    (.encoderStreamEntryTooLarge 54 50) Http.H3.Error.Code.qpackEncoderStreamError) && ok
  let cap54 : Except Decoder.Error Decoder.State := do
    let r ← Decoder.feedEncoderStream (Decoder.new 220 0 none) (octets [0x3f, 0x17])
    pure r.state
  let cap54State := match cap54 with | .ok s => s | .error _ => Decoder.new 220 0 none
  match Decoder.feedEncoderStream cap54State insCustomKeyVal with
  | .ok r =>
    let mut inner := true
    inner := (← checkNat "feed accepts an entry at the exact capacity control"
      r.state.table.size 54) && inner
    inner := (← checkNat "feed accepts an entry at the exact capacity, insertCount 1"
      r.state.table.insertCount 1) && inner
    ok := inner && ok
  | .error e =>
    ok := (← fail "feed accepts an entry at the exact capacity control" s!"error {e}") && ok
  ok := (← checkFeedErr "feed refuses a Huffman-coded name with invalid padding"
    cappedState (octets [0x61, 0x00, 0x00])
    (.encoderStreamHuffman .invalidPadding) Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← checkFeedErr "feed refuses a Huffman-coded name containing EOS"
    cappedState (octets [0x64, 0xff, 0xff, 0xff, 0xff, 0x00])
    (.encoderStreamHuffman .eos) Http.H3.Error.Code.qpackEncoderStreamError) && ok
  match Decoder.feedEncoderStream cappedState (octets [0x41, 0x61, 0x00]) with
  | .ok r =>
    let mut inner := true
    inner := (← checkNat "feed accepts a raw one-octet name control, insertCount 1"
      r.state.table.insertCount 1) && inner
    inner := (← checkField? "feed accepts a raw one-octet name control, field a:"
      (Table.lookupRelative? r.state.table 0) "a" "") && inner
    ok := inner && ok
  | .error e =>
    ok := (← fail "feed accepts a raw one-octet name control" s!"error {e}") && ok
  pure ok

/-! ## Appendix B.2-B.5 sequence -/

def sectionB2Stream4 : ByteArray := octets [0x03, 0x81, 0x10, 0x11]
def sectionB4Stream8 : ByteArray := octets [0x05, 0x00, 0x80, 0xc1, 0x81]

def checkAppendixSequence : IO Bool := do
  let mut ok := true
  let mut state := Decoder.new 220 2 none
  -- B.2: Set capacity 220 plus two inserts -> size 106, Insert Count Increment 2.
  match Decoder.feedEncoderStream state (cap220 ++ insAuthWWW ++ insPathSample) with
  | .error e => ok := (← fail "B.2 encoder stream feed" s!"{e}") && ok
  | .ok r =>
    let s := r.state
    let mut inner := true
    inner := (← checkTableShape "B.2 table has capacity 220, size 106, insertCount 2"
      s.table 220 220 106 2) && inner
    inner := (← checkField? "B.2 absolute entry 0 is :authority www.example.com"
      (Table.lookupAbsolute? s.table 0) ":authority" "www.example.com") && inner
    inner := (← checkField? "B.2 absolute entry 1 is :path /sample/path"
      (Table.lookupAbsolute? s.table 1) ":path" "/sample/path") && inner
    inner := (← checkField? "B.2 relative entry 0 is :path /sample/path"
      (Table.lookupRelative? s.table 0) ":path" "/sample/path") && inner
    let expectedOut : Array Decoder.DecoderInstruction := #[.insertCountIncrement 2]
    inner := (← checkTrue "B.2 queues Insert Count Increment 2"
      (Decoder.pendingDecoderInstructions s == expectedOut)
      s!"outgoing={reprStr (Decoder.pendingDecoderInstructions s)}") && inner
    inner := (← checkPendingStream "B.2 decoder-stream bytes are 02"
      s (octets [0x02])) && inner
    match takeDecoderStreamCheck s (octets [0x02]) with
    | .error msg => inner := (← fail "B.2 takeDecoderStream emits 02 and clears" msg) && inner
    | .ok cleared =>
      inner := (← pass "B.2 takeDecoderStream emits 02 and clears") && inner
      state := cleared
    ok := inner && ok
  -- B.2 stream 4 field section 03 81 10 11 -> two fields, Section Ack 84.
  match Decoder.decodeFieldSection state 4 sectionB2Stream4 with
  | .error e => ok := (← fail "B.2 stream 4 field section decodes" s!"{e}") && ok
  | .ok r =>
    let mut inner := true
    let expectedFields : Array Field := #[authField, pathField]
    inner := (← checkTrue "B.2 stream 4 decodes :authority then :path in wire order"
      (r.fields == expectedFields) s!"fields={reprStr r.fields}") && inner
    inner := (← checkTrue "B.2 stream 4 is unblocked with required insert count 2"
      (!r.blocked && r.requiredInsertCount == 2)
      s!"blocked={r.blocked} ric={r.requiredInsertCount}") && inner
    let expectedOut : Array Decoder.DecoderInstruction := #[.sectionAcknowledgment 4]
    inner := (← checkTrue "B.2 stream 4 queues Section Acknowledgment 4"
      (Decoder.pendingDecoderInstructions r.state == expectedOut)
      s!"outgoing={reprStr (Decoder.pendingDecoderInstructions r.state)}") && inner
    inner := (← checkPendingStream "B.2 stream 4 decoder-stream bytes are 84"
      r.state (octets [0x84])) && inner
    match takeDecoderStreamCheck r.state (octets [0x84]) with
    | .error msg => inner := (← fail "B.2 stream 4 takeDecoderStream emits 84 and clears" msg) && inner
    | .ok cleared =>
      inner := (← pass "B.2 stream 4 takeDecoderStream emits 84 and clears") && inner
      state := cleared
    ok := inner && ok
  -- B.3 speculative insert -> size 160, increment 01.
  match Decoder.feedEncoderStream state insCustomKeyVal with
  | .error e => ok := (← fail "B.3 speculative insert feeds" s!"{e}") && ok
  | .ok r =>
    let mut inner := true
    inner := (← checkTableShape "B.3 table size is 160 and insertCount 3"
      r.state.table 220 220 160 3) && inner
    inner := (← checkField? "B.3 absolute entry 2 is custom-key custom-value"
      (Table.lookupAbsolute? r.state.table 2) "custom-key" "custom-value") && inner
    inner := (← checkPendingStream "B.3 decoder-stream bytes are 01"
      r.state (octets [0x01])) && inner
    match takeDecoderStreamCheck r.state (octets [0x01]) with
    | .error msg => inner := (← fail "B.3 takeDecoderStream emits 01 and clears" msg) && inner
    | .ok cleared =>
      inner := (← pass "B.3 takeDecoderStream emits 01 and clears") && inner
      state := cleared
    ok := inner && ok
  -- B.4 duplicate 02 -> size 217, increment 01.
  match Decoder.feedEncoderStream state dup2 with
  | .error e => ok := (← fail "B.4 duplicate feeds" s!"{e}") && ok
  | .ok r =>
    let mut inner := true
    inner := (← checkTableShape "B.4 table size is 217 and insertCount 4"
      r.state.table 220 220 217 4) && inner
    inner := (← checkField? "B.4 absolute entry 3 is the duplicate :authority"
      (Table.lookupAbsolute? r.state.table 3) ":authority" "www.example.com") && inner
    inner := (← checkField? "B.4 absolute entry 0 is the original :authority"
      (Table.lookupAbsolute? r.state.table 0) ":authority" "www.example.com") && inner
    inner := (← checkPendingStream "B.4 duplicate decoder-stream bytes are 01"
      r.state (octets [0x01])) && inner
    match takeDecoderStreamCheck r.state (octets [0x01]) with
    | .error msg => inner := (← fail "B.4 duplicate takeDecoderStream emits 01 and clears" msg) && inner
    | .ok cleared =>
      inner := (← pass "B.4 duplicate takeDecoderStream emits 01 and clears") && inner
      state := cleared
    ok := inner && ok
  -- B.4 stream 8 field section 05 00 80 c1 81.
  match Decoder.decodeFieldSection state 8 sectionB4Stream8 with
  | .error e => ok := (← fail "B.4 stream 8 field section decodes" s!"{e}") && ok
  | .ok r =>
    let mut inner := true
    let expectedFields : Array Field := #[
      authField, mkField ":path" "/", customKeyVal]
    inner := (← checkTrue "B.4 stream 8 decodes :authority, :path=/, custom-key in wire order"
      (r.fields == expectedFields) s!"fields={reprStr r.fields}") && inner
    inner := (← checkTrue "B.4 stream 8 is unblocked with required insert count 4"
      (!r.blocked && r.requiredInsertCount == 4)
      s!"blocked={r.blocked} ric={r.requiredInsertCount}") && inner
    inner := (← checkNat "B.4 stream 8 leaves table size 217"
      r.state.table.size 217) && inner
    let expectedOut : Array Decoder.DecoderInstruction := #[.sectionAcknowledgment 8]
    inner := (← checkTrue "B.4 stream 8 queues Section Acknowledgment 8"
      (Decoder.pendingDecoderInstructions r.state == expectedOut)
      s!"outgoing={reprStr (Decoder.pendingDecoderInstructions r.state)}") && inner
    inner := (← checkPendingStream "B.4 stream 8 decoder-stream bytes are 88"
      r.state (octets [0x88])) && inner
    match takeDecoderStreamCheck r.state (octets [0x88]) with
    | .error msg => inner := (← fail "B.4 stream 8 takeDecoderStream emits 88 and clears" msg) && inner
    | .ok cleared =>
      inner := (← pass "B.4 stream 8 takeDecoderStream emits 88 and clears") && inner
      state := cleared
    ok := inner && ok
  -- cancelStream on the known stream 8 queues Stream Cancellation 48; unknown stream emits none.
  match Decoder.cancelStream state 8 with
  | .error e =>
    ok := (← fail "cancelStream on known stream 8 succeeds" s!"{e}") && ok
  | .ok cancelled =>
    let mut inner := true
    let expectedOut : Array Decoder.DecoderInstruction := #[.streamCancellation 8]
    inner := (← checkTrue "cancelStream on stream 8 queues Stream Cancellation 8"
      (Decoder.pendingDecoderInstructions cancelled == expectedOut)
      s!"outgoing={reprStr (Decoder.pendingDecoderInstructions cancelled)}") && inner
    inner := (← checkPendingStream "cancelStream stream 8 decoder-stream bytes are 48"
      cancelled (octets [0x48])) && inner
    inner := (← checkTrue "cancelStream drops stream 8 from knownStreams"
      (!(cancelled.knownStreams.contains 8))
      s!"knownStreams={reprStr cancelled.knownStreams}") && inner
    match takeDecoderStreamCheck cancelled (octets [0x48]) with
    | .error msg =>
      inner := (← fail "cancelStream stream 8 takeDecoderStream emits 48" msg) && inner
    | .ok cleared =>
      inner := (← pass "cancelStream stream 8 takeDecoderStream emits 48 and clears") && inner
      match Decoder.cancelStream cleared 9 with
      | .error e =>
        inner := (← fail "cancelStream on unknown stream 9 emits nothing" s!"{e}") && inner
      | .ok unknown =>
        let mut uinner := true
        uinner := (← checkTrue "cancelStream on unknown stream 9 queues nothing"
          (Decoder.pendingDecoderInstructions unknown).isEmpty
          s!"outgoing={reprStr (Decoder.pendingDecoderInstructions unknown)}") && uinner
        uinner := (← checkTrue "cancelStream on unknown stream 9 leaves the table unchanged"
          (unknown.table == cleared.table) s!"table changed") && uinner
        inner := uinner && inner
        state := unknown
    ok := inner && ok
  -- B.5 insert 81 0d custom-value2 evicts entry 0 -> size 215, retained entries 1..4.
  match Decoder.feedEncoderStream state insCustomVal2 with
  | .error e => ok := (← fail "B.5 insert feeds" s!"{e}") && ok
  | .ok r =>
    let mut inner := true
    inner := (← checkTableShape "B.5 table size is 215 and insertCount 5"
      r.state.table 220 220 215 5) && inner
    inner := (← checkNoField "B.5 evicted absolute entry 0 is gone"
      (Table.lookupAbsolute? r.state.table 0)) && inner
    inner := (← checkField? "B.5 absolute entry 1 is :path /sample/path"
      (Table.lookupAbsolute? r.state.table 1) ":path" "/sample/path") && inner
    inner := (← checkField? "B.5 absolute entry 2 is custom-key custom-value"
      (Table.lookupAbsolute? r.state.table 2) "custom-key" "custom-value") && inner
    inner := (← checkField? "B.5 absolute entry 3 is :authority www.example.com"
      (Table.lookupAbsolute? r.state.table 3) ":authority" "www.example.com") && inner
    inner := (← checkField? "B.5 absolute entry 4 is custom-key custom-value2"
      (Table.lookupAbsolute? r.state.table 4) "custom-key" "custom-value2") && inner
    inner := (← checkNoField "B.5 absolute entry 5 is none"
      (Table.lookupAbsolute? r.state.table 5)) && inner
    inner := (← checkField? "B.5 newest relative entry 0 is custom-key custom-value2"
      (Table.lookupRelative? r.state.table 0) "custom-key" "custom-value2") && inner
    inner := (← checkNoField "B.5 relative entry 4 is none"
      (Table.lookupRelative? r.state.table 4)) && inner
    inner := (← checkPendingStream "B.5 decoder-stream bytes are 01"
      r.state (octets [0x01])) && inner
    match takeDecoderStreamCheck r.state (octets [0x01]) with
    | .error msg => inner := (← fail "B.5 takeDecoderStream emits 01 and clears" msg) && inner
    | .ok cleared =>
      inner := (← pass "B.5 takeDecoderStream emits 01 and clears") && inner
      state := cleared
    ok := inner && ok
  pure ok

/-! ## Blocked field sections and cancellation -/

def block4 : ByteArray := octets [0x02, 0x80, 0x10]
def block6 : ByteArray := octets [0x03, 0x80, 0x10]

def cappedState (maxTable maxBlocked : Nat) (maxSize : Option Nat) :
    Except Decoder.Error Decoder.State := do
  let r ← Decoder.feedEncoderStream (Decoder.new maxTable maxBlocked maxSize) cap220
  pure r.state

def blockTwoIfPossible (maxBlocked : Nat) : Except Decoder.Error Decoder.State := do
  let s0 ← cappedState 220 maxBlocked none
  let r4 ← Decoder.decodeFieldSection s0 4 block4
  let r6 ← Decoder.decodeFieldSection r4.state 6 block6
  pure r6.state

def blockOneIfPossible (maxBlocked : Nat) (maxSize : Option Nat) (streamId : Nat) :
    Except Decoder.Error Decoder.State := do
  let s0 ← cappedState 220 maxBlocked maxSize
  let r ← Decoder.decodeFieldSection s0 streamId block4
  pure r.state

def checkBlockedGroup : IO Bool := do
  let mut ok := true
  -- Blocking stores the section without fields or an acknowledgment.
  match cappedState 220 2 none with
  | .error e => ok := (← fail "blocked setup" s!"{e}") && ok
  | .ok s0 =>
    match Decoder.decodeFieldSection s0 4 block4 with
    | .error e => ok := (← fail "decode blocked section stream 4" s!"{e}") && ok
    | .ok r =>
      let mut inner := true
      inner := (← checkTrue "blocked section returns empty fields with blocked = true"
        (r.fields.isEmpty && r.blocked) s!"fields={reprStr r.fields} blocked={r.blocked}") && inner
      inner := (← checkNat "blocked section records required insert count 1"
        r.requiredInsertCount 1) && inner
      inner := (← checkNat "blocked section occupies one blocked slot"
        r.state.blocked.size 1) && inner
      match blockedAt? r.state.blocked 0 with
      | none =>
        inner := (← fail "blocked slot records stream 4, required 1, base 0, bodyStart 2, bytes"
          "no blocked section") && inner
      | some blocked =>
        inner := (← checkTrue "blocked slot records stream 4, required 1, base 0, bodyStart 2, bytes"
          (blocked.streamId == 4 && blocked.requiredInsertCount == 1 && blocked.base == 0
            && blocked.bodyStart == 2 && blocked.bytes == block4)
          s!"blocked={reprStr blocked}") && inner
      inner := (← checkTrue "blocked stream is tracked as known"
        (r.state.knownStreams.contains 4) s!"knownStreams={reprStr r.state.knownStreams}") && inner
      inner := (← checkTrue "blocked section emits no decoder-stream instruction"
        (Decoder.pendingDecoderInstructions r.state).isEmpty
        s!"outgoing={reprStr (Decoder.pendingDecoderInstructions r.state)}") && inner
      -- Second section for the same blocked stream is refused.
      inner := (← checkSectionErr "a second section for an already-blocked stream is refused"
        r.state 4 block4 (.decompression "stream already has a blocked field section")
        Http.H3.Error.Code.qpackDecompressionFailed) && inner
      -- A different stream may block in the second slot.
      inner := (← checkSectionOk "a second stream blocks in the remaining slot"
        r.state 6 block6 #[] true 2) && inner
      ok := inner && ok
  -- maxBlockedStreams exceeded, paired with the maxBlocked = 2 control above.
  match cappedState 220 1 none with
  | .error e => ok := (← fail "blocked limit setup" s!"{e}") && ok
  | .ok s0 =>
    match Decoder.decodeFieldSection s0 4 block4 with
    | .error e => ok := (← fail "first blocked stream fills the single slot" s!"{e}") && ok
    | .ok r =>
      ok := (← checkSectionErr "exceeding maxBlockedStreams refuses blockedStreamsExceeded"
        r.state 6 block6 (.blockedStreamsExceeded 1 1)
        Http.H3.Error.Code.qpackDecompressionFailed) && ok
  -- Blocked resolution: two blocked streams resolved in arrival order by later inserts.
  match blockTwoIfPossible 2 with
  | .error e => ok := (← fail "blocked resolution setup" s!"{e}") && ok
  | .ok stateBoth =>
    match Decoder.feedEncoderStream stateBoth (insCustomKeyVal ++ dup0) with
    | .error e =>
      ok := (← fail "blocked resolution feed of two inserts" s!"{e}") && ok
    | .ok r =>
      let mut inner := true
      let expectedFields : Array Field := #[customKeyVal]
      let orderOk := match resolvedAt? r.resolved 0, resolvedAt? r.resolved 1 with
        | some a, some b =>
          r.resolved.size == 2 && a.streamId == 4 && b.streamId == 6
            && a.fields == expectedFields && b.fields == expectedFields
        | _, _ => false
      inner := (← checkTrue "two inserts resolve both blocked sections in arrival order [4, 6]"
        orderOk
        s!"resolved={reprStr (r.resolved.map fun s => (s.streamId, s.fields))}") && inner
      inner := (← checkTrue "resolved blocked sections are removed from the blocked queue"
        r.state.blocked.isEmpty s!"blocked={reprStr r.state.blocked}") && inner
      inner := (← checkNat "resolved table has insertCount 2" r.state.table.insertCount 2) && inner
      let expectedOut : Array Decoder.DecoderInstruction := #[
        .insertCountIncrement 2, .sectionAcknowledgment 4, .sectionAcknowledgment 6]
      inner := (← checkTrue "resolution queues Increment 2 then Section Ack 4 then 6"
        (Decoder.pendingDecoderInstructions r.state == expectedOut)
        s!"outgoing={reprStr (Decoder.pendingDecoderInstructions r.state)}") && inner
      inner := (← checkPendingStream "resolution decoder-stream bytes are 02 84 86"
        r.state (octets [0x02, 0x84, 0x86])) && inner
      ok := inner && ok
  -- Partial resolution: one insert resolves only the reached blocked stream.
  match blockTwoIfPossible 2 with
  | .error e => ok := (← fail "partial resolution setup" s!"{e}") && ok
  | .ok stateBoth =>
    match Decoder.feedEncoderStream stateBoth insCustomKeyVal with
    | .error e =>
      ok := (← fail "partial resolution feed of one insert" s!"{e}") && ok
    | .ok r =>
      let mut inner := true
      inner := (← checkTrue "one insert resolves only stream 4"
        (r.resolved.size == 1
          && (match resolvedAt? r.resolved 0 with
              | some a => a.streamId == 4
              | none => false))
        s!"resolved={reprStr (r.resolved.map fun s => s.streamId)}") && inner
      inner := (← checkTrue "stream 6 remains blocked with required insert count 2"
        (r.state.blocked.size == 1
          && (match blockedAt? r.state.blocked 0 with
              | some b => b.streamId == 6 && b.requiredInsertCount == 2
              | none => false))
        s!"blocked={reprStr r.state.blocked}") && inner
      inner := (← checkPendingStream "partial resolution queues 01 then 84"
        r.state (octets [0x01, 0x84])) && inner
      ok := inner && ok
  -- Cancelling a blocked stream drops it and emits Stream Cancellation (48 for stream 8).
  match blockOneIfPossible 1 none 8 with
  | .error e => ok := (← fail "cancel blocked stream setup" s!"{e}") && ok
  | .ok blockedState =>
    match Decoder.cancelStream blockedState 9 with
    | .error e => ok := (← fail "cancel unknown stream on blocked state" s!"{e}") && ok
    | .ok afterUnknown =>
      let mut inner := true
      inner := (← checkTrue "cancel unknown stream leaves the blocked section in place"
        (afterUnknown.blocked.size == 1
          && (match blockedAt? afterUnknown.blocked 0 with
              | some b => b.streamId == 8
              | none => false))
        s!"blocked={reprStr afterUnknown.blocked}") && inner
      inner := (← checkTrue "cancel unknown stream queues no instruction"
        (Decoder.pendingDecoderInstructions afterUnknown).isEmpty
        s!"outgoing={reprStr (Decoder.pendingDecoderInstructions afterUnknown)}") && inner
      match Decoder.cancelStream afterUnknown 8 with
      | .error e =>
        inner := (← fail "cancel blocked stream 8 drops it and emits cancellation" s!"{e}") && inner
      | .ok cancelled =>
        let mut cinner := true
        cinner := (← checkTrue "cancelStream on blocked stream 8 drops the blocked slot"
          cancelled.blocked.isEmpty s!"blocked={reprStr cancelled.blocked}") && cinner
        let expectedOut : Array Decoder.DecoderInstruction := #[.streamCancellation 8]
        cinner := (← checkTrue "cancelStream on blocked stream 8 queues Stream Cancellation 8"
          (Decoder.pendingDecoderInstructions cancelled == expectedOut)
          s!"outgoing={reprStr (Decoder.pendingDecoderInstructions cancelled)}") && cinner
        cinner := (← checkPendingStream "cancel blocked stream 8 bytes are 48"
          cancelled (octets [0x48])) && cinner
        match Decoder.feedEncoderStream cancelled insCustomKeyVal with
        | .error e =>
          cinner := (← fail "resolving after cancellation feed" s!"{e}") && cinner
        | .ok resolvedResult =>
          cinner := (← checkTrue "cancelled blocked stream is not resolved by a later insert"
            resolvedResult.resolved.isEmpty
            s!"resolved={reprStr (resolvedResult.resolved.map fun s => s.streamId)}") && cinner
        inner := cinner && inner
      ok := inner && ok
  -- Blocked resolution respects maxFieldSectionSize.
  match blockOneIfPossible 1 (some 40) 4 with
  | .error e => ok := (← fail "maxFieldSectionSize blocked setup" s!"{e}") && ok
  | .ok limited =>
    ok := (← checkFeedErr "blocked resolution refuses a field section over maxFieldSectionSize"
      limited insCustomKeyVal (.fieldSectionTooLarge 54 40)
      Http.H3.Error.Code.h3ExcessiveLoad) && ok
  match blockOneIfPossible 1 (some 54) 4 with
  | .error e => ok := (← fail "maxFieldSectionSize exact control setup" s!"{e}") && ok
  | .ok exact =>
    match Decoder.feedEncoderStream exact insCustomKeyVal with
    | .error e =>
      ok := (← fail "blocked resolution accepts a section at the exact maxFieldSectionSize"
        s!"error {e}") && ok
    | .ok r =>
      let expectedFields : Array Field := #[customKeyVal]
      ok := (← checkTrue "blocked resolution accepts a section at the exact maxFieldSectionSize"
        (r.resolved.size == 1
          && (match resolvedAt? r.resolved 0 with
              | some a => a.streamId == 4 && a.fields == expectedFields
              | none => false))
        s!"resolved={reprStr (r.resolved.map fun s => (s.streamId, s.fields))}") && ok
  -- Invalid/evicted references, invalid encoded insert count and invalid Delta Base.
  match cappedState 220 2 none with
  | .error e => ok := (← fail "B.2 lookup-decoder setup" s!"{e}") && ok
  | .ok capState =>
    match Decoder.feedEncoderStream capState (insAuthWWW ++ insPathSample) with
    | .error e => ok := (← fail "B.2 lookup inserts feed" s!"{e}") && ok
    | .ok r =>
      let b2 := r.state
      let expectedAuth : Array Field := #[authField]
      let expectedPath : Array Field := #[pathField]
      ok := (← checkSectionErr "a relative reference at base is refused decompressionIndex"
        b2 4 (octets [0x03, 0x00, 0x82]) (.decompressionIndex 2)
        Http.H3.Error.Code.qpackDecompressionFailed) && ok
      ok := (← checkSectionOk "a relative reference into Base control decodes :authority"
        b2 4 (octets [0x03, 0x00, 0x81]) expectedAuth false 2) && ok
      ok := (← checkSectionErr "a relative reference to an absolute index at Required Insert Count is refused"
        b2 4 (octets [0x03, 0x01, 0x80]) (.decompressionIndex 0)
        Http.H3.Error.Code.qpackDecompressionFailed) && ok
      ok := (← checkSectionOk "a relative reference to the newest entry control decodes :path"
        b2 4 (octets [0x03, 0x00, 0x80]) expectedPath false 2) && ok
      ok := (← checkSectionErr "a post-base reference at Required Insert Count is refused"
        b2 4 (octets [0x03, 0x80, 0x11]) (.decompressionIndex 1)
        Http.H3.Error.Code.qpackDecompressionFailed) && ok
      ok := (← checkSectionOk "a post-base reference below Required Insert Count control decodes :path"
        b2 4 (octets [0x03, 0x80, 0x10]) expectedPath false 2) && ok
      ok := (← checkSectionErr "an invalid encoded insert count naming zero is refused"
        b2 4 (octets [0x01, 0x00]) (.decompressionInsertCount 1)
        Http.H3.Error.Code.qpackDecompressionFailed) && ok
      ok := (← checkSectionErr "an encoded insert count above the full range is refused"
        b2 4 (octets [0x0d, 0x00]) (.decompressionInsertCount 13)
        Http.H3.Error.Code.qpackDecompressionFailed) && ok
      ok := (← checkSectionOk "an encoded insert count 0 control decodes to required 0"
        b2 4 (octets [0x00, 0x00]) #[] false 0) && ok
      ok := (← checkSectionErr "a negative Delta Base underflow is refused decompressionBase"
        b2 4 (octets [0x03, 0x82]) (.decompressionBase 2 2)
        Http.H3.Error.Code.qpackDecompressionFailed) && ok
      ok := (← checkSectionOk "a valid negative Delta Base control decodes to base 0"
        b2 4 (octets [0x03, 0x81]) #[] false 2) && ok
      -- Evicted reference: lower capacity to 55 so entry 0 is evicted while insertCount stays 2.
      match Decoder.feedEncoderStream b2 (octets [0x3f, 0x18]) with
      | .error e => ok := (← fail "eviction setup feed" s!"{e}") && ok
      | .ok ev =>
        let evicted := ev.state
        ok := (← checkTableShape "setCapacity 55 evicts entry 0 and preserves insertCount 2"
          evicted.table 55 220 49 2) && ok
        ok := (← checkSectionErr "a reference to an evicted entry is refused decompressionIndex"
          evicted 4 (octets [0x03, 0x00, 0x81]) (.decompressionIndex 1)
          Http.H3.Error.Code.qpackDecompressionFailed) && ok
        ok := (← checkSectionOk "a reference to the retained entry control decodes :path"
          evicted 4 (octets [0x03, 0x00, 0x80]) expectedPath false 2) && ok
  pure ok

/-! ## Decoder-stream encoding and queue semantics -/

def checkDecodeHelperErr (label : String) (actual : Except Decoder.Error ByteArray)
    (expected : Decoder.Error) (expectedCode : Http.H3.Error.Code) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected && Decoder.Error.h3Code e == expectedCode then pass label
    else fail label
      s!"expected {reprStr expected} -> {reprStr expectedCode}, got {reprStr e} -> {reprStr (Decoder.Error.h3Code e)}"
  | .ok bytes => fail label s!"expected error {reprStr expected}, got [{hex bytes}]"

def checkDecodeHelperOk (label : String) (actual : Except Decoder.Error ByteArray)
    (expected : ByteArray) : IO Bool :=
  match actual with
  | .ok bytes => checkBytes label bytes expected
  | .error e => fail label s!"expected [{hex expected}], got error {e}"

def checkDecoderStreamGroup : IO Bool := do
  let mut ok := true
  -- Exact decoder-stream encode bytes.
  ok := (← checkDecodeHelperOk "encodeSectionAcknowledgment stream 0 is 80"
    (Decoder.encodeSectionAcknowledgment 0) (octets [0x80])) && ok
  ok := (← checkDecodeHelperOk "encodeSectionAcknowledgment stream 4 is 84"
    (Decoder.encodeSectionAcknowledgment 4) (octets [0x84])) && ok
  ok := (← checkDecodeHelperOk "encodeSectionAcknowledgment stream 127 is ff00"
    (Decoder.encodeSectionAcknowledgment 127) (octets [0xff, 0x00])) && ok
  ok := (← checkDecodeHelperOk "encodeSectionAcknowledgment stream 128 is ff01"
    (Decoder.encodeSectionAcknowledgment 128) (octets [0xff, 0x01])) && ok
  ok := (← checkDecodeHelperOk "encodeStreamCancellation stream 0 is 40"
    (Decoder.encodeStreamCancellation 0) (octets [0x40])) && ok
  ok := (← checkDecodeHelperOk "encodeStreamCancellation stream 8 is 48"
    (Decoder.encodeStreamCancellation 8) (octets [0x48])) && ok
  ok := (← checkDecodeHelperOk "encodeStreamCancellation stream 63 is 7f00"
    (Decoder.encodeStreamCancellation 63) (octets [0x7f, 0x00])) && ok
  ok := (← checkDecodeHelperOk "encodeStreamCancellation stream 64 is 7f01"
    (Decoder.encodeStreamCancellation 64) (octets [0x7f, 0x01])) && ok
  ok := (← checkDecodeHelperOk "encodeInsertCountIncrement 1 is 01"
    (Decoder.encodeInsertCountIncrement 1) (octets [0x01])) && ok
  ok := (← checkDecodeHelperOk "encodeInsertCountIncrement 63 is 3f00"
    (Decoder.encodeInsertCountIncrement 63) (octets [0x3f, 0x00])) && ok
  ok := (← checkDecodeHelperOk "encodeInsertCountIncrement 64 is 3f01"
    (Decoder.encodeInsertCountIncrement 64) (octets [0x3f, 0x01])) && ok
  ok := (← checkDecodeHelperErr "encodeInsertCountIncrement refuses zero increment"
    (Decoder.encodeInsertCountIncrement 0)
    (.invalidDecoderInstruction "insert count increment must be greater than zero")
    Http.H3.Error.Code.qpackDecoderStreamError) && ok
  ok := (← checkDecodeHelperErr "encodeSectionAcknowledgment refuses stream above 2^62 - 1"
    (Decoder.encodeSectionAcknowledgment 4611686018427387904)
    (.invalidDecoderInstruction s!"section acknowledgment: {Prefix.Error.describe Prefix.Error.overflow}")
    Http.H3.Error.Code.qpackDecoderStreamError) && ok
  ok := (← checkDecodeHelperErr "encodeStreamCancellation refuses stream above 2^62 - 1"
    (Decoder.encodeStreamCancellation 4611686018427387904)
    (.invalidDecoderInstruction s!"stream cancellation: {Prefix.Error.describe Prefix.Error.overflow}")
    Http.H3.Error.Code.qpackDecoderStreamError) && ok
  ok := (← checkDecodeHelperErr "encodeInsertCountIncrement refuses increment above 2^62 - 1"
    (Decoder.encodeInsertCountIncrement 4611686018427387904)
    (.invalidDecoderInstruction s!"insert count increment: {Prefix.Error.describe Prefix.Error.overflow}")
    Http.H3.Error.Code.qpackDecoderStreamError) && ok
  -- encodeDecoderInstruction agrees with the per-instruction encoders.
  ok := (← checkDecodeHelperOk "encodeDecoderInstruction agrees on Section Ack 4"
    (Decoder.encodeDecoderInstruction (.sectionAcknowledgment 4)) (octets [0x84])) && ok
  ok := (← checkDecodeHelperOk "encodeDecoderInstruction agrees on Stream Cancellation 8"
    (Decoder.encodeDecoderInstruction (.streamCancellation 8)) (octets [0x48])) && ok
  ok := (← checkDecodeHelperOk "encodeDecoderInstruction agrees on Increment 1"
    (Decoder.encodeDecoderInstruction (.insertCountIncrement 1)) (octets [0x01])) && ok
  ok := (← checkDecodeHelperErr "encodeDecoderInstruction maps zero increment to invalidDecoderInstruction"
    (Decoder.encodeDecoderInstruction (.insertCountIncrement 0))
    (.invalidDecoderInstruction "insert count increment must be greater than zero")
    Http.H3.Error.Code.qpackDecoderStreamError) && ok
  -- Queue semantics: build a state with Insert Count Increment 2 then Section Ack 4.
  match cappedState 220 2 none with
  | .error e => ok := (← fail "decoder-stream queue setup" s!"{e}") && ok
  | .ok capState =>
    match Decoder.feedEncoderStream capState (insAuthWWW ++ insPathSample) with
    | .error e => ok := (← fail "decoder-stream queue inserts" s!"{e}") && ok
    | .ok fed =>
      match Decoder.decodeFieldSection fed.state 4 sectionB2Stream4 with
      | .error e => ok := (← fail "decoder-stream queue field section" s!"{e}") && ok
      | .ok decoded =>
        let queued := decoded.state
        let expectedQueue : Array Decoder.DecoderInstruction := #[
          .insertCountIncrement 2, .sectionAcknowledgment 4]
        let mut inner := true
        inner := (← checkTrue "pendingDecoderInstructions returns the queued instructions in order"
          (Decoder.pendingDecoderInstructions queued == expectedQueue)
          s!"got {reprStr (Decoder.pendingDecoderInstructions queued)}") && inner
        inner := (← checkPendingStream "pendingDecoderStream encodes 02 84 without clearing"
          queued (octets [0x02, 0x84])) && inner
        let (taken, afterTake) := Decoder.takeDecoderInstructions queued
        inner := (← checkTrue "takeDecoderInstructions returns the queue"
          (taken == expectedQueue) s!"got {reprStr taken}") && inner
        inner := (← checkTrue "takeDecoderInstructions clears the returned state's queue"
          (Decoder.pendingDecoderInstructions afterTake).isEmpty
          s!"got {reprStr (Decoder.pendingDecoderInstructions afterTake)}") && inner
        inner := (← checkTrue "takeDecoderInstructions leaves the original state's queue intact"
          (Decoder.pendingDecoderInstructions queued == expectedQueue)
          s!"got {reprStr (Decoder.pendingDecoderInstructions queued)}") && inner
        match Decoder.takeDecoderStream queued with
        | .error e =>
          inner := (← fail "takeDecoderStream returns the encoded queue" s!"{e}") && inner
        | .ok (bytes, afterStream) =>
          inner := (← checkBytes "takeDecoderStream returns 02 84"
            bytes (octets [0x02, 0x84])) && inner
          inner := (← checkTrue "takeDecoderStream clears the returned state's queue"
            (Decoder.pendingDecoderInstructions afterStream).isEmpty
            s!"got {reprStr (Decoder.pendingDecoderInstructions afterStream)}") && inner
          inner := (← checkPendingStream "takeDecoderStream leaves the original pending stream"
            queued (octets [0x02, 0x84])) && inner
        -- Round-trip the emitted decoder-stream bytes through Encoder.decodeDecoderInstructions.
        match Decoder.pendingDecoderStream queued with
        | .error e =>
          inner := (← fail "decoder-stream round-trip encode" s!"{e}") && inner
        | .ok bytes =>
          match Encoder.decodeDecoderInstructions bytes 0 with
          | .ok instructions =>
            inner := (← checkTrue "Encoder.decodeDecoderInstructions round-trips the emitted bytes"
              (instructions == expectedQueue)
              s!"got {reprStr instructions}") && inner
          | .error e =>
            inner := (← fail "Encoder.decodeDecoderInstructions round-trips the emitted bytes"
              s!"error {e}") && inner
        -- Include a Stream Cancellation in the queue and round-trip it.
        match Decoder.cancelStream queued 4 with
        | .error e =>
          inner := (← fail "queue cancellation round-trip cancelStream" s!"{e}") && inner
        | .ok cancelled =>
          let expectedWithCancel : Array Decoder.DecoderInstruction := #[
            .insertCountIncrement 2, .sectionAcknowledgment 4, .streamCancellation 4]
          inner := (← checkTrue "cancelling a known stream appends Stream Cancellation"
            (Decoder.pendingDecoderInstructions cancelled == expectedWithCancel)
            s!"got {reprStr (Decoder.pendingDecoderInstructions cancelled)}") && inner
          match Decoder.pendingDecoderStream cancelled with
          | .error e => inner := (← fail "queue cancellation round-trip encode" s!"{e}") && inner
          | .ok bytes =>
            match Encoder.decodeDecoderInstructions bytes 0 with
            | .ok instructions =>
              inner := (← checkTrue "decodeDecoderInstructions round-trips 02 84 44"
                (instructions == expectedWithCancel && bytes == octets [0x02, 0x84, 0x44])
                s!"bytes=[{hex bytes}] got {reprStr instructions}") && inner
            | .error e =>
              inner := (← fail "decodeDecoderInstructions round-trips 02 84 44"
                s!"error {e}") && inner
        ok := inner && ok
  -- Decoder.Error.h3Code mapping.
  let codeChecks : List (String × Decoder.Error × Http.H3.Error.Code) := [
    ("Decoder.Error.h3Code encoderStream is QPACK_ENCODER_STREAM_ERROR",
      .encoderStream "x", .qpackEncoderStreamError),
    ("Decoder.Error.h3Code encoderStreamCapacity is QPACK_ENCODER_STREAM_ERROR",
      .encoderStreamCapacity 1 0, .qpackEncoderStreamError),
    ("Decoder.Error.h3Code encoderStreamIndex is QPACK_ENCODER_STREAM_ERROR",
      .encoderStreamIndex 0, .qpackEncoderStreamError),
    ("Decoder.Error.h3Code encoderStreamEntryTooLarge is QPACK_ENCODER_STREAM_ERROR",
      .encoderStreamEntryTooLarge 1 0, .qpackEncoderStreamError),
    ("Decoder.Error.h3Code encoderStreamHuffman is QPACK_ENCODER_STREAM_ERROR",
      .encoderStreamHuffman .eos, .qpackEncoderStreamError),
    ("Decoder.Error.h3Code encoderStreamOutputLimit is QPACK_ENCODER_STREAM_ERROR",
      .encoderStreamOutputLimit 0, .qpackEncoderStreamError),
    ("Decoder.Error.h3Code decompression is QPACK_DECOMPRESSION_FAILED",
      .decompression "x", .qpackDecompressionFailed),
    ("Decoder.Error.h3Code decompressionIndex is QPACK_DECOMPRESSION_FAILED",
      .decompressionIndex 0, .qpackDecompressionFailed),
    ("Decoder.Error.h3Code decompressionInsertCount is QPACK_DECOMPRESSION_FAILED",
      .decompressionInsertCount 0, .qpackDecompressionFailed),
    ("Decoder.Error.h3Code decompressionBase is QPACK_DECOMPRESSION_FAILED",
      .decompressionBase 0 0, .qpackDecompressionFailed),
    ("Decoder.Error.h3Code decompressionHuffman is QPACK_DECOMPRESSION_FAILED",
      .decompressionHuffman .eos, .qpackDecompressionFailed),
    ("Decoder.Error.h3Code decompressionOutputLimit is QPACK_DECOMPRESSION_FAILED",
      .decompressionOutputLimit 0, .qpackDecompressionFailed),
    ("Decoder.Error.h3Code blockedStreamsExceeded is QPACK_DECOMPRESSION_FAILED",
      .blockedStreamsExceeded 1 0, .qpackDecompressionFailed),
    ("Decoder.Error.h3Code fieldSectionTooLarge is H3_EXCESSIVE_LOAD",
      .fieldSectionTooLarge 1 0, .h3ExcessiveLoad),
    ("Decoder.Error.h3Code invalidDecoderInstruction is QPACK_DECODER_STREAM_ERROR",
      .invalidDecoderInstruction "x", .qpackDecoderStreamError)
  ]
  for (label, error, expectedCode) in codeChecks do
    ok := (← checkCode label (Decoder.Error.h3Code error) expectedCode) && ok
  pure ok

end QpackDynamicContract

open QpackDynamicContract

def main : IO Unit := do
  let mut ok := true
  ok := (← checkTableGroup) && ok
  ok := (← checkEncoderStreamGroup) && ok
  ok := (← checkAppendixSequence) && ok
  ok := (← checkBlockedGroup) && ok
  ok := (← checkDecoderStreamGroup) && ok
  if ok then
    IO.println "QpackDynamicContract: all assertions passed"
  else
    throw (IO.userError "QpackDynamicContract: at least one assertion failed")
