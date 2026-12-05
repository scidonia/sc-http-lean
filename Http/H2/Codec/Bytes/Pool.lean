/-
Copyright © 2026, Riley Betts Ltd (rileybetts.ai)
Released under Apache 2.0 license as described in the file LICENSE.

Copied from RileyBetts/lean-grpc at commit
2e7712ae2f43a26a03790b573e2d788616cef655 (`Bytes/Pool.lean`, blob
b8194aa498e79b98a422aea3701c152214979dc3). Changes: the namespace is nested under
`Http.H2.Codec`, and the recycle pool and its buffer reuse are removed because the HPACK
copy uses only the append helper.
-/
namespace Http.H2.Codec.Bytes

namespace Pool

/-- Grow a buffer by appending bytes (may allocate). -/
def pushBytes (acc : ByteArray) (bs : ByteArray) : ByteArray :=
  acc ++ bs

end Pool
end Http.H2.Codec.Bytes
