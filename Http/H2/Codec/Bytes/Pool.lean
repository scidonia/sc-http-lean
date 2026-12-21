/-
Copyright © 2026, Riley Betts Ltd (rileybetts.ai)
Released under Apache 2.0 license as described in the file LICENSE.

Copied from RileyBetts/lean-grpc at commit
2e7712ae2f43a26a03790b573e2d788616cef655 (`Bytes/Pool.lean`, blob
b8194aa498e79b98a422aea3701c152214979dc3). Changes: the namespace is nested under
`Http.H2.Codec`, and the recycle pool and its buffer reuse are removed because the HPACK
copy uses only the append helper. `pushBytes` copies the bytes into `acc` with
`ByteArray.copySlice`, allocating only when capacity must grow.
-/
namespace Http.H2.Codec.Bytes

namespace Pool

/-- Grow a buffer by appending bytes, copying into `acc` when it is uniquely owned and
allocating only when its capacity must grow. -/
@[inline] def pushBytes (acc : ByteArray) (bs : ByteArray) : ByteArray :=
  if bs.size == 0 then acc
  else bs.copySlice 0 acc acc.size bs.size false

end Pool
end Http.H2.Codec.Bytes
