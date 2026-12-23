/-
Copyright © 2026, Riley Betts Ltd (rileybetts.ai)
Released under Apache 2.0 license as described in the file LICENSE.

Copied from RileyBetts/lean-grpc at commit
2e7712ae2f43a26a03790b573e2d788616cef655 (`Hpack/StaticTable.lean`, blob
8a7e9304cc69656639d20b4ceddae0cd9f696429). Changes: the namespace is nested under
`Http.H2.Codec`; the unused `Bytes.Slice` import is removed; exact and name lookups test
common static entries directly before falling back to a full table scan, preserving the
lowest matching 1-based index.
-/
namespace Http.H2.Codec.Hpack

/-- Static table entry (RFC 7541 Appendix A). Indices are 1-based. -/
structure StaticEntry where
  name : ByteArray
  value : ByteArray
  deriving Inhabited

private def ascii (s : String) : ByteArray :=
  ByteArray.mk (s.toList.map (·.toNat.toUInt8)).toArray

/-- RFC 7541 static table (61 entries). -/
def staticTable : Array StaticEntry := #[
  ⟨ascii ":authority", ByteArray.empty⟩,
  ⟨ascii ":method", ascii "GET"⟩,
  ⟨ascii ":method", ascii "POST"⟩,
  ⟨ascii ":path", ascii "/"⟩,
  ⟨ascii ":path", ascii "/index.html"⟩,
  ⟨ascii ":scheme", ascii "http"⟩,
  ⟨ascii ":scheme", ascii "https"⟩,
  ⟨ascii ":status", ascii "200"⟩,
  ⟨ascii ":status", ascii "204"⟩,
  ⟨ascii ":status", ascii "206"⟩,
  ⟨ascii ":status", ascii "304"⟩,
  ⟨ascii ":status", ascii "400"⟩,
  ⟨ascii ":status", ascii "404"⟩,
  ⟨ascii ":status", ascii "500"⟩,
  ⟨ascii "accept-charset", ByteArray.empty⟩,
  ⟨ascii "accept-encoding", ascii "gzip, deflate"⟩,
  ⟨ascii "accept-language", ByteArray.empty⟩,
  ⟨ascii "accept-ranges", ByteArray.empty⟩,
  ⟨ascii "accept", ByteArray.empty⟩,
  ⟨ascii "access-control-allow-origin", ByteArray.empty⟩,
  ⟨ascii "age", ByteArray.empty⟩,
  ⟨ascii "allow", ByteArray.empty⟩,
  ⟨ascii "authorization", ByteArray.empty⟩,
  ⟨ascii "cache-control", ByteArray.empty⟩,
  ⟨ascii "content-disposition", ByteArray.empty⟩,
  ⟨ascii "content-encoding", ByteArray.empty⟩,
  ⟨ascii "content-language", ByteArray.empty⟩,
  ⟨ascii "content-length", ByteArray.empty⟩,
  ⟨ascii "content-location", ByteArray.empty⟩,
  ⟨ascii "content-range", ByteArray.empty⟩,
  ⟨ascii "content-type", ByteArray.empty⟩,
  ⟨ascii "cookie", ByteArray.empty⟩,
  ⟨ascii "date", ByteArray.empty⟩,
  ⟨ascii "etag", ByteArray.empty⟩,
  ⟨ascii "expect", ByteArray.empty⟩,
  ⟨ascii "expires", ByteArray.empty⟩,
  ⟨ascii "from", ByteArray.empty⟩,
  ⟨ascii "host", ByteArray.empty⟩,
  ⟨ascii "if-match", ByteArray.empty⟩,
  ⟨ascii "if-modified-since", ByteArray.empty⟩,
  ⟨ascii "if-none-match", ByteArray.empty⟩,
  ⟨ascii "if-range", ByteArray.empty⟩,
  ⟨ascii "if-unmodified-since", ByteArray.empty⟩,
  ⟨ascii "last-modified", ByteArray.empty⟩,
  ⟨ascii "link", ByteArray.empty⟩,
  ⟨ascii "location", ByteArray.empty⟩,
  ⟨ascii "max-forwards", ByteArray.empty⟩,
  ⟨ascii "proxy-authenticate", ByteArray.empty⟩,
  ⟨ascii "proxy-authorization", ByteArray.empty⟩,
  ⟨ascii "range", ByteArray.empty⟩,
  ⟨ascii "referer", ByteArray.empty⟩,
  ⟨ascii "refresh", ByteArray.empty⟩,
  ⟨ascii "retry-after", ByteArray.empty⟩,
  ⟨ascii "server", ByteArray.empty⟩,
  ⟨ascii "set-cookie", ByteArray.empty⟩,
  ⟨ascii "strict-transport-security", ByteArray.empty⟩,
  ⟨ascii "transfer-encoding", ByteArray.empty⟩,
  ⟨ascii "user-agent", ByteArray.empty⟩,
  ⟨ascii "vary", ByteArray.empty⟩,
  ⟨ascii "via", ByteArray.empty⟩,
  ⟨ascii "www-authenticate", ByteArray.empty⟩
]

/-- 1-based static lookup. -/
def staticGet? (idx : Nat) : Option StaticEntry :=
  if idx == 0 ∨ idx > staticTable.size then none
  else some staticTable[idx - 1]!

private def stEntry (idx : Nat) : StaticEntry := staticTable[idx - 1]!

/-- Lowest 1-based static index for a common header name, or `none` for a name left to the
full scan. Pseudo-header names return the first entry carrying that name. -/
private def commonNameIndex? (name : ByteArray) : Option Nat :=
  if name == (stEntry 1).name then some 1
  else if name == (stEntry 2).name then some 2
  else if name == (stEntry 4).name then some 4
  else if name == (stEntry 6).name then some 6
  else if name == (stEntry 8).name then some 8
  else if name == (stEntry 16).name then some 16
  else if name == (stEntry 17).name then some 17
  else if name == (stEntry 19).name then some 19
  else if name == (stEntry 23).name then some 23
  else if name == (stEntry 24).name then some 24
  else if name == (stEntry 26).name then some 26
  else if name == (stEntry 28).name then some 28
  else if name == (stEntry 31).name then some 31
  else if name == (stEntry 32).name then some 32
  else if name == (stEntry 33).name then some 33
  else if name == (stEntry 38).name then some 38
  else if name == (stEntry 41).name then some 41
  else if name == (stEntry 46).name then some 46
  else if name == (stEntry 51).name then some 51
  else if name == (stEntry 54).name then some 54
  else if name == (stEntry 55).name then some 55
  else if name == (stEntry 58).name then some 58
  else if name == (stEntry 59).name then some 59
  else none

private def scanStaticExact (name value : ByteArray) : Option Nat :=
  Id.run do
    for i in [:staticTable.size] do
      let e : StaticEntry := staticTable[i]!
      if e.name == name && e.value == value then
        return some (i + 1)
    return none

private def scanStaticName (name : ByteArray) : Option Nat :=
  Id.run do
    for i in [:staticTable.size] do
      let e : StaticEntry := staticTable[i]!
      if e.name == name then
        return some (i + 1)
    return none

/-- Find static index for exact name/value (1-based), preferring value match. -/
def findStaticExact (name value : ByteArray) : Option Nat :=
  match commonNameIndex? name with
  | some 1 => if value == (stEntry 1).value then some 1 else none
  | some 2 =>
    if value == (stEntry 2).value then some 2
    else if value == (stEntry 3).value then some 3
    else none
  | some 4 =>
    if value == (stEntry 4).value then some 4
    else if value == (stEntry 5).value then some 5
    else none
  | some 6 =>
    if value == (stEntry 6).value then some 6
    else if value == (stEntry 7).value then some 7
    else none
  | some 8 =>
    if value == (stEntry 8).value then some 8
    else if value == (stEntry 9).value then some 9
    else if value == (stEntry 10).value then some 10
    else if value == (stEntry 11).value then some 11
    else if value == (stEntry 12).value then some 12
    else if value == (stEntry 13).value then some 13
    else if value == (stEntry 14).value then some 14
    else none
  | some idx => if value == (stEntry idx).value then some idx else none
  | none => scanStaticExact name value

/-- Find static index for name only (1-based). -/
def findStaticName (name : ByteArray) : Option Nat :=
  match commonNameIndex? name with
  | some idx => some idx
  | none => scanStaticName name

end Http.H2.Codec.Hpack
