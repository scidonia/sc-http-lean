/-
  Borrowing slice views over immutable `ByteArray` values.

  This module is pure: no `IO`, `Task`, `Mutex`, `Promise`, and no carrier or runtime types. A
  `ByteView` is a `ByteArray` together with an offset and a length; slicing it shares the same
  backing bytes and copies nothing. `RetainedBuffer` keeps a retained offset into its immutable
  byte array, so consuming a leading view never copies the unconsumed suffix. Every operation
  replaces its value rather than mutating the array in place, so a view stays valid after later
  reads or appends.

  `ByteArray` remains the compatibility boundary: `ByteView.toByteArray` returns the same array
  when the view already spans all of it, and otherwise copies the viewed extent once.
  `MessageView` is the message-layer view: a text message keeps its string, a binary message
  borrows its payload array without copying, and converting back to `Message` copies a binary
  view's extent once.
-/
import Http.WebSocket.Message
import Http.WebSocket.Frame

namespace Http.WebSocket

/-! ## ByteView -/

/-- A borrowed slice of an immutable byte array. `bytes` is the backing array, `offset` the first
viewed octet, and `length` how many octets are viewed. -/
structure ByteView where
  /-- The immutable backing array. -/
  bytes : ByteArray
  /-- The first viewed octet in `bytes`. -/
  offset : Nat := 0
  /-- How many octets the view spans. -/
  length : Nat := 0
deriving Repr, BEq, DecidableEq

namespace ByteView

/-- The empty view over the empty byte array. -/
def empty : ByteView := { bytes := ByteArray.empty, offset := 0, length := 0 }

/-- A view spanning all of `bytes`, without copying. -/
def ofByteArray (bytes : ByteArray) : ByteView :=
  { bytes := bytes, offset := 0, length := bytes.size }

/-- The number of viewed octets. -/
def size (view : ByteView) : Nat := view.length

/-- Whether the view spans no octets. -/
def isEmpty (view : ByteView) : Bool := view.length == 0

/-- The octet at `index` within the view, or `none` past its length. -/
def get? (view : ByteView) (index : Nat) : Option UInt8 :=
  if index < view.length then
    some (view.bytes.get! (view.offset + index))
  else
    none

/-- The sub-view of `count` octets starting at `start`, or `none` when the range is not within the
view. The returned view shares the same backing array; nothing is copied. -/
def slice? (view : ByteView) (start count : Nat) : Option ByteView :=
  if start > view.length then
    none
  else if count > view.length - start then
    none
  else
    some { bytes := view.bytes, offset := view.offset + start, length := count }

/-- The leading `count` octets as a view, or `none` when `count` exceeds the view's length. -/
def take? (view : ByteView) (count : Nat) : Option ByteView :=
  if count > view.length then none
  else some { view with length := count }

/-- The view after dropping its leading `count` octets, or `none` when `count` exceeds the view's
length. -/
def drop? (view : ByteView) (count : Nat) : Option ByteView :=
  if count > view.length then
    none
  else
    some { bytes := view.bytes, offset := view.offset + count, length := view.length - count }

/-- The viewed octets as a `ByteArray`. A view spanning the whole backing array returns that same
array; any other view copies exactly its viewed extent once. -/
def toByteArray (view : ByteView) : ByteArray :=
  if view.offset == 0 && view.length == view.bytes.size then
    view.bytes
  else
    view.bytes.extract view.offset (view.offset + view.length)

/-- The binary payload of a message as a view without copying; `none` for a text or close
message. -/
def binaryView? (message : Message) : Option ByteView :=
  match message with
  | .binary bytes => some (ofByteArray bytes)
  | .text _ => none
  | .close _ _ => none

end ByteView

/-! ## RetainedBuffer -/

/-- A byte array with a retained leading offset. Consumption advances `offset`; an append replaces
`bytes` with a new immutable array carrying the remaining octets followed by the appended octets.
The old array is never mutated, so any view taken before the append stays valid. -/
structure RetainedBuffer where
  /-- The immutable backing array. -/
  bytes : ByteArray := ByteArray.empty
  /-- The first unconsumed octet in `bytes`. -/
  offset : Nat := 0
deriving Repr, BEq, DecidableEq

namespace RetainedBuffer

/-- The empty retained buffer. -/
def empty : RetainedBuffer := {}

/-- A retained buffer over all of `bytes`, without copying. -/
def ofByteArray (bytes : ByteArray) : RetainedBuffer :=
  { bytes := bytes, offset := 0 }

/-- The number of unconsumed octets. -/
def size (buffer : RetainedBuffer) : Nat := buffer.bytes.size - buffer.offset

/-- Whether the buffer has no unconsumed octets. -/
def isEmpty (buffer : RetainedBuffer) : Bool := size buffer == 0

/-- The unconsumed octets as a view sharing the backing array, without copying. -/
def view (buffer : RetainedBuffer) : ByteView :=
  { bytes := buffer.bytes,
    offset := buffer.offset,
    length := buffer.bytes.size - buffer.offset }

/-- Append `bytes` after the unconsumed octets, without mutating the old backing array. Appending
empty bytes returns the buffer unchanged. When nothing remains unread the appended bytes become
the new backing array without a copy. -/
def append (buffer : RetainedBuffer) (bytes : ByteArray) : RetainedBuffer :=
  if bytes.isEmpty then
    buffer
  else if buffer.offset ≥ buffer.bytes.size then
    { bytes := bytes, offset := 0 }
  else if buffer.offset == 0 then
    { bytes := buffer.bytes ++ bytes, offset := 0 }
  else
    { bytes := (buffer.bytes.extract buffer.offset buffer.bytes.size) ++ bytes, offset := 0 }

/-- Take the leading `min count size` octets as a view and return the retained suffix with its
offset advanced. Nothing is copied. `count = 0` returns the empty view and the buffer unchanged;
`count ≥ size` returns the whole remainder view and an empty retained buffer. -/
def takeView? (buffer : RetainedBuffer) (count : Nat) :
    Option (ByteView × RetainedBuffer) :=
  if count == 0 then
    some (ByteView.empty, buffer)
  else
    let available := buffer.bytes.size - buffer.offset
    let taken := min count available
    if taken == available then
      some (view buffer, { bytes := ByteArray.empty, offset := 0 })
    else
      some ({ bytes := buffer.bytes, offset := buffer.offset, length := taken },
            { bytes := buffer.bytes, offset := buffer.offset + taken })

/-- Take the leading `min count size` octets as a `ByteArray`, copying exactly that extent once,
and return the retained suffix. -/
def takeByteArray? (buffer : RetainedBuffer) (count : Nat) :
    Option (ByteArray × RetainedBuffer) :=
  match takeView? buffer count with
  | none => none
  | some (leading, suffix) => some (leading.toByteArray, suffix)

end RetainedBuffer

/-! ## MessageView -/

/-- One message with its binary payload borrowed as a view rather than copied. -/
inductive MessageView where
  /-- A complete text message. -/
  | text (value : String)
  /-- A complete binary message whose payload is borrowed. -/
  | binary (view : ByteView)
  /-- A close observation with its status code and reason when present. -/
  | close (code : Option Nat) (reason : String)
deriving Repr, BEq, DecidableEq

namespace MessageView

/-- View a message: a binary payload borrows its array without copying, while a text message keeps
its string and a close keeps its code and reason. -/
def ofMessage : Message → MessageView
  | .text value => .text value
  | .binary value => .binary (ByteView.ofByteArray value)
  | .close code reason => .close code reason

/-- Materialize a view as a `Message`. A binary view copies its viewed extent once at this
boundary; text and close convert directly. -/
def toMessage : MessageView → Message
  | .text value => .text value
  | .binary view => .binary view.toByteArray
  | .close code reason => .close code reason

end MessageView

namespace Message

/-- The binary payload of a message as a view without copying; `none` for text and close. -/
def payloadView? (message : Message) : Option ByteView :=
  ByteView.binaryView? message

end Message

end Http.WebSocket
