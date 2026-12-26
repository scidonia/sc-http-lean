/-
  HTTP/3 SETTINGS parameters (RFC 9114 §7.2.4 and §7.2.4.1, RFC 9204 §5 and RFC 9297 §3).

  A SETTINGS payload is a sequence of variable-length identifier and value pairs. This module
  defines the identifiers HTTP/3 and QPACK use, parses and validates each parameter, and
  follows the rules RFC 9114 states for a parameter it does not recognize:

  * The HTTP/2-only identifiers 0x00, 0x02, 0x03, 0x04 and 0x05 are reserved by HTTP/3; a
    parameter with one of them is `reservedIdentifier`, refused with `H3_SETTINGS_ERROR` on
    both decode and encode, because RFC 9114 §7.2.4.1 forbids sending a reserved setting and
    makes receiving one a connection error.
  * Any other identifier this vocabulary does not define, including the GREASE identifiers of
    the form `0x1f * N + 0x21` (§7.2.4.1), is ignored on decode: the identifier and value are
    parsed as variable-length integers and the parameter is omitted from the decoded list, as
    RFC 9114 §7.2.4 requires for a parameter whose identifier is not understood. `encode`
    writes such a parameter when given one, validating only that its identifier and value fit
    in a variable-length integer, so a caller can send a GREASE parameter.
  * An identifier that appears more than once in one payload is `duplicate`, refused with
    `H3_SETTINGS_ERROR`. Duplicates are tracked across every wire identifier, including the
    ignored unknown and GREASE identifiers.
  * `ENABLE_CONNECT_PROTOCOL` and `H3_DATAGRAM` admit only 0 or 1, and
    `QPACK_MAX_TABLE_CAPACITY` and `QPACK_BLOCKED_STREAMS` at most 2^30 - 1; an out-of-range
    value for a defined identifier is `invalidValue`, refused with `H3_SETTINGS_ERROR`.
  * A payload that is not a whole sequence of identifier-value varints is `malformed`, refused
    with `H3_FRAME_ERROR`.

  Encoding validates the same rules, so this module cannot emit a reserved identifier, a
  duplicate identifier or an out-of-range defined value.
-/
import Http.H3.VarInt
import Http.H3.Error

namespace Http.H3

namespace Settings

/-- A SETTINGS identifier. An identifier outside the defined set keeps its numeric value,
covering the reserved HTTP/2-only identifiers and the GREASE identifiers. -/
inductive Id where
  /-- `QPACK_MAX_TABLE_CAPACITY` (0x01): the maximum QPACK dynamic-table capacity. -/
  | qpackMaxTableCapacity
  /-- `MAX_FIELD_SECTION_SIZE` (0x06): the largest field section the peer will accept. -/
  | maxFieldSectionSize
  /-- `QPACK_BLOCKED_STREAMS` (0x07): the maximum number of blocked QPACK streams. -/
  | qpackBlockedStreams
  /-- `ENABLE_CONNECT_PROTOCOL` (0x08): whether extended CONNECT is enabled (0 or 1). -/
  | enableConnectProtocol
  /-- `H3_DATAGRAM` (0x33): whether HTTP/3 DATAGRAMs are supported (0 or 1). -/
  | h3Datagram
  /-- An identifier this vocabulary does not define. -/
  | unknown (id : Nat)
  deriving Repr, BEq, DecidableEq

namespace Id

/-- The numeric value of the identifier on the wire. -/
def toNat : Id → Nat
  | .qpackMaxTableCapacity => 0x01
  | .maxFieldSectionSize => 0x06
  | .qpackBlockedStreams => 0x07
  | .enableConnectProtocol => 0x08
  | .h3Datagram => 0x33
  | .unknown id => id

/-- The identifier a numeric value names; any value outside the defined set becomes
`.unknown`. -/
def ofNat (id : Nat) : Id :=
  match id with
  | 1 => .qpackMaxTableCapacity
  | 6 => .maxFieldSectionSize
  | 7 => .qpackBlockedStreams
  | 8 => .enableConnectProtocol
  | 51 => .h3Datagram
  | _ => .unknown id

/-- The wire spelling of the identifier, or `UNKNOWN(0x...)` for an unrecognized value. -/
def name : Id → String
  | .qpackMaxTableCapacity => "QPACK_MAX_TABLE_CAPACITY"
  | .maxFieldSectionSize => "MAX_FIELD_SECTION_SIZE"
  | .qpackBlockedStreams => "QPACK_BLOCKED_STREAMS"
  | .enableConnectProtocol => "ENABLE_CONNECT_PROTOCOL"
  | .h3Datagram => "H3_DATAGRAM"
  | .unknown id => s!"UNKNOWN({Http.H3.Error.hexNat id})"

/-- Whether a wire identifier is one of the HTTP/2-only SETTINGS identifiers RFC 9114 §7.2.4.1
reserves: 0x00, 0x02, 0x03, 0x04 and 0x05. -/
def isReservedNat (wireId : Nat) : Bool :=
  wireId == 0x00 || wireId == 0x02 || wireId == 0x03
    || wireId == 0x04 || wireId == 0x05

/-- Whether the identifier's wire value is one of the reserved HTTP/2-only SETTINGS
identifiers 0x00, 0x02, 0x03, 0x04 and 0x05. -/
def isReserved (id : Id) : Bool :=
  isReservedNat id.toNat

end Id

/-- The largest `QPACK_MAX_TABLE_CAPACITY` value: 2^30 - 1, the QPACK dynamic-table capacity
bound. -/
def qpackMaxTableCapacityLimit : Nat := 0x3fffffff

/-- The largest `QPACK_BLOCKED_STREAMS` value: 2^30 - 1, a local implementation bound that keeps
blocked-stream accounting within a fixed-width count. -/
def qpackBlockedStreamsLimit : Nat := 0x3fffffff

/-- The default values the RFCs assign when a parameter is absent. -/
def defaultQpackMaxTableCapacity : Nat := 0
/-- The default maximum number of blocked streams when `QPACK_BLOCKED_STREAMS` is absent. -/
def defaultQpackBlockedStreams : Nat := 0
/-- The default `ENABLE_CONNECT_PROTOCOL` value when the parameter is absent. -/
def defaultEnableConnectProtocol : Nat := 0
/-- The default `H3_DATAGRAM` value when the parameter is absent. -/
def defaultH3Datagram : Nat := 0

/-- One SETTINGS parameter. -/
structure Setting where
  /-- The parameter identifier. -/
  id : Id
  /-- The parameter value as a variable-length integer. -/
  value : Nat
  deriving Repr, BEq

/-- Why a SETTINGS payload or parameter list is not acceptable. -/
inductive Error where
  /-- The payload is not a whole sequence of identifier-value varints. -/
  | malformed (detail : String)
  /-- The identifier is one of the reserved HTTP/2-only settings 0x00, 0x02, 0x03, 0x04 or
  0x05, which HTTP/3 forbids sending or receiving. -/
  | reservedIdentifier (id : Id) (value : Nat)
  /-- The identifier appears more than once in one payload. -/
  | duplicate (id : Id)
  /-- The identifier or value is outside the range a variable-length integer holds, or the
  value is outside the range the defined identifier admits. -/
  | invalidValue (id : Id) (value : Nat)
  deriving Repr, BEq

namespace Error

/-- The HTTP/3 error code the failure maps to: a malformed payload is `H3_FRAME_ERROR`, and a
reserved identifier, duplicate or invalid value is `H3_SETTINGS_ERROR`. -/
def h3Code : Error → Http.H3.Error.Code
  | .malformed _ => .h3FrameError
  | .reservedIdentifier _ _ => .h3SettingsError
  | .duplicate _ => .h3SettingsError
  | .invalidValue _ _ => .h3SettingsError

/-- A one-line description of the failure. -/
def describe : Error → String
  | .malformed detail => s!"malformed SETTINGS payload: {detail}"
  | .reservedIdentifier id value =>
    s!"reserved HTTP/2 SETTINGS identifier {Http.H3.Error.hexNat id.toNat} (value {value}) is forbidden in HTTP/3"
  | .duplicate id => s!"duplicate SETTINGS identifier {Id.name id}"
  | .invalidValue id value => s!"invalid value {value} for SETTINGS identifier {Id.name id}"

end Error

instance : ToString Error := ⟨Error.describe⟩

/-- Check one setting against the rules its wire identifier carries. The rule is selected from
the wire identifier, so an `.unknown` constructor carrying a defined identifier cannot bypass
it. A reserved HTTP/2-only identifier is refused with `reservedIdentifier`; any other unknown
identifier is accepted, with only the variable-length integer range checked. -/
private def validateSetting (id : Id) (value : Nat) : Except Error Unit := do
  let wireId := id.toNat
  if wireId > VarInt.maxValue || value > VarInt.maxValue then
    throw (.invalidValue id value)
  if Id.isReservedNat wireId then
    throw (.reservedIdentifier (Id.ofNat wireId) value)
  match Id.ofNat wireId with
  | .unknown _ => pure ()
  | .qpackMaxTableCapacity =>
    if value > qpackMaxTableCapacityLimit then
      throw (.invalidValue id value)
    else pure ()
  | .maxFieldSectionSize => pure ()
  | .qpackBlockedStreams =>
    if value > qpackBlockedStreamsLimit then
      throw (.invalidValue id value)
    else pure ()
  | .enableConnectProtocol =>
    if value > 1 then throw (.invalidValue id value) else pure ()
  | .h3Datagram =>
    if value > 1 then throw (.invalidValue id value) else pure ()

/-- Read one setting at `offset` from `payload`, returning the setting and the offset after its
value. -/
private def readSetting (payload : ByteArray) (offset : Nat) :
    Except Error (Setting × Nat) := do
  let (wireId, afterId) ←
    match VarInt.decode payload offset with
    | .ok result => pure result
    | .error error => throw (.malformed (VarInt.Error.describe error))
  let (value, afterValue) ←
    match VarInt.decode payload afterId with
    | .ok result => pure result
    | .error error => throw (.malformed (VarInt.Error.describe error))
  let id := Id.ofNat wireId
  validateSetting id value
  return (⟨id, value⟩, afterValue)

private def decodeLoop (fuel : Nat) (payload : ByteArray) (offset : Nat)
    (settings : Array Setting) (seen : Array Nat) : Except Error (Array Setting) := do
  if offset >= payload.size then
    return settings
  match fuel with
  | 0 => throw (.malformed "SETTINGS payload did not terminate")
  | fuel + 1 =>
    let (setting, afterValue) ← readSetting payload offset
    let wireId := setting.id.toNat
    if seen.any (fun existing => existing == wireId) then
      throw (.duplicate setting.id)
    let seen := seen.push wireId
    match setting.id with
    | .unknown _ => decodeLoop fuel payload afterValue settings seen
    | _ => decodeLoop fuel payload afterValue (settings.push setting) seen

/-- Decode a SETTINGS payload: a sequence of identifier-value varint pairs. A reserved
HTTP/2-only identifier is refused; an unknown identifier other than a reserved one is parsed
and omitted from the result; every wire identifier must appear at most once; and each defined
identifier must carry a value its range admits. -/
def decode (payload : ByteArray) : Except Error (Array Setting) :=
  decodeLoop payload.size payload 0 #[] #[]

/-- Encode a SETTINGS payload. A reserved HTTP/2-only identifier, a duplicate wire identifier
or an out-of-range defined value is refused before any octet is produced. An unknown identifier
other than a reserved one, including a GREASE identifier, is written with its value after only
the variable-length integer range is checked. -/
def encode (settings : Array Setting) : Except Error ByteArray := do
  let mut out := ByteArray.empty
  let mut seen : Array Nat := #[]
  for setting in settings do
    validateSetting setting.id setting.value
    let wireId := setting.id.toNat
    if seen.any (fun existing => existing == wireId) then
      throw (.duplicate setting.id)
    seen := seen.push wireId
    let idBytes ←
      match VarInt.encode wireId with
      | .ok bytes => pure bytes
      | .error _ => throw (.invalidValue setting.id setting.value)
    let valueBytes ←
      match VarInt.encode setting.value with
      | .ok bytes => pure bytes
      | .error _ => throw (.invalidValue setting.id setting.value)
    out := out ++ idBytes ++ valueBytes
  return out

/-- The value of `id` in `settings`, matched by wire identifier, or `none` when absent. -/
def value? (settings : Array Setting) (id : Id) : Option Nat :=
  match settings.toList.find? (fun setting => setting.id.toNat == id.toNat) with
  | some setting => some setting.value
  | none => none

end Settings

end Http.H3
