/-
Copyright © 2026, Riley Betts Ltd (rileybetts.ai)
Released under Apache 2.0 license as described in the file LICENSE.

Copied from RileyBetts/lean-grpc at commit
2e7712ae2f43a26a03790b573e2d788616cef655 (`Bytes/Slice.lean`, blob
37cd62050a116fa43623435eeaf7859af1d269a9). Changes: the namespace is nested under
`Http.H2.Codec`, and the declarations this codec does not use are removed.
-/
namespace Http.H2.Codec.Bytes

/-- A view into a `ByteArray` without copying. -/
structure Slice where
  data : ByteArray
  start : Nat
  stop : Nat
  deriving Inhabited

namespace Slice

@[inline] def size (s : Slice) : Nat := s.stop - s.start

@[inline] def ofByteArray (b : ByteArray) : Slice := ⟨b, 0, b.size⟩

@[inline] def isEmpty (s : Slice) : Bool := s.size == 0

/-- Bounds-checked byte access relative to the slice. -/
def get? (s : Slice) (i : Nat) : Option UInt8 :=
  if _h : i < s.size then
    some (s.data.get! (s.start + i))
  else
    none

def get! (s : Slice) (i : Nat) : UInt8 :=
  s.data.get! (s.start + i)

/-- Sub-slice; clamps to available range. -/
def sub (s : Slice) (off len : Nat) : Slice :=
  let start' := s.start + off
  let stop' := min s.stop (start' + len)
  if start' ≥ s.stop then ⟨s.data, s.stop, s.stop⟩
  else ⟨s.data, start', stop'⟩

/-- Materialize a copy (avoid on hot paths). -/
def toByteArray (s : Slice) : ByteArray :=
  s.data.extract s.start s.stop

end Slice
end Http.H2.Codec.Bytes
