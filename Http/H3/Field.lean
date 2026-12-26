/-
  HTTP/3 fields and message-head validation (RFC 9114 §4.2 and §4.3, RFC 9110 §5).

  A wire field is a name and a value, each a raw octet array. Keeping the octets rather than
  decoding them as text means an obs-text value octet above 0x7F survives validation and
  reaches a consumer unchanged; only error descriptions render octets, one character per
  octet, so a non-ASCII byte is never decoded as UTF-8 there either.

  Validation refuses what RFC 9114 requires:

  * A field name is a nonempty lowercase token (RFC 9110 §5.6.2); an uppercase letter is
    `uppercaseName`, any other byte outside the lowercase token alphabet is `invalidName`.
  * A field value contains no NUL, CR, LF or other control octet except HTAB; HTAB, SP,
    visible ASCII and obs-text are field content (RFC 9110 §5.5).
  * The connection-specific fields `connection`, `proxy-connection`, `keep-alive`,
    `transfer-encoding` and `upgrade` are `connectionSpecific`, and `te` is accepted only with
    a comma-separated list whose every member is `trailers` (RFC 9114 §4.2).
  * Pseudo-header fields come before every regular field, each appears at most once, and only
    the request pseudo-headers `:method`, `:scheme`, `:authority` and `:path` (or the response
    pseudo-header `:status`) are defined. A regular field may not carry `:`, and a trailer field
    may not be a pseudo-header.
  * A request carries `:method`, `:scheme`, `:authority` and `:path`; a CONNECT request carries
    `:method` and `:authority` and omits `:scheme` and `:path`, as RFC 9114 §4.3.4 requires.
    The `:status` value is three ASCII decimal digits naming 100 through 999.
  * A field section's size is the sum of every field name length, value length and 32 per
    field (RFC 9114 §4.2.2); exceeding a caller-supplied limit is `fieldSectionTooLarge`.

  Every refusal carries a typed `Field.Error` whose `h3Code` is `H3_MESSAGE_ERROR`, except a
  field section over its size limit, which maps to `H3_EXCESSIVE_LOAD`.
-/
import Http.H3.Error

namespace Http.H3

/-- One wire field as a name and a value, both raw octets. The octets are preserved exactly, so
an obs-text value octet above 0x7F is never lost to a UTF-8 decode. -/
structure Field where
  /-- The field name octets. -/
  name : ByteArray
  /-- The field value octets. -/
  value : ByteArray
  deriving Inhabited, BEq

namespace Field

/-- Whether every octet is at most 0x7F. -/
private def isAsciiBytes (bytes : ByteArray) : Bool :=
  Id.run do
    for i in [:bytes.size] do
      if bytes.get! i > 0x7F then
        return false
    return true

/-- Raw octets as a one-character-per-octet carrier: each byte becomes the character of the same
code point, so a byte above 0x7F is not decoded as UTF-8. This rendering is used only for error
descriptions. -/
private def carrier (bytes : ByteArray) : String :=
  if isAsciiBytes bytes then
    String.fromUTF8! bytes
  else
    Id.run do
      let mut out : ByteArray := ByteArray.empty
      for i in [:bytes.size] do
        let b := bytes.get! i
        let n := b.toNat
        if n ≤ 0x7F then
          out := out.push b
        else
          out := out.push (0xC0 + n / 64).toUInt8
          out := out.push (0x80 + n % 64).toUInt8
      return String.fromUTF8! out

/-- The diagnostic rendering of a field: its name and value octets through the
one-character-per-octet carrier. -/
instance : Repr Field where
  reprPrec field _ :=
    reprStr s!"Field({carrier field.name}, {carrier field.value})"

/-- Why a field or field section is not an acceptable HTTP/3 message. -/
inductive Error where
  /-- A field name is empty or carries a byte outside the lowercase token alphabet. -/
  | invalidName (name : ByteArray) (detail : String)
  /-- A field name carried an ASCII uppercase letter. -/
  | uppercaseName (name : ByteArray)
  /-- A field name is connection-specific and forbidden in HTTP/3. -/
  | connectionSpecific (name : ByteArray)
  /-- The `te` field carried a value other than `trailers`. -/
  | teNotTrailers (value : ByteArray)
  /-- A field value carries NUL, CR, LF or another forbidden control octet. -/
  | invalidValue (name : ByteArray) (detail : String)
  /-- A pseudo-header field followed a regular field. -/
  | pseudoAfterRegular (name : ByteArray)
  /-- A pseudo-header field appeared more than once. -/
  | duplicatePseudo (name : ByteArray)
  /-- A pseudo-header field this message type does not define. -/
  | unknownPseudo (name : ByteArray)
  /-- A required pseudo-header field is absent. -/
  | missingPseudo (name : String)
  /-- A pseudo-header field present in a message that must omit it. -/
  | forbiddenPseudo (name : ByteArray)
  /-- A present pseudo-header field carried an empty value. -/
  | emptyPseudo (name : ByteArray)
  /-- The `:method` value is not an RFC 9110 token. -/
  | invalidMethod (value : ByteArray)
  /-- The `:scheme` value is not a nonempty RFC 3986 scheme. -/
  | invalidScheme (value : ByteArray)
  /-- The `:authority` value is empty or carries a byte outside visible ASCII. -/
  | invalidAuthority (value : ByteArray)
  /-- The `:path` value is empty, is not a slash-led target (or `*` for OPTIONS), or carries a
  byte outside visible ASCII. -/
  | invalidPath (value : ByteArray)
  /-- The `:status` value is not three ASCII decimal digits naming 100 through 999. -/
  | invalidStatus (value : ByteArray)
  /-- The field section exceeds the caller's maximum field-section size. -/
  | fieldSectionTooLarge (size limit : Nat)
  deriving BEq

namespace Error

/-- The HTTP/3 error code the failure maps to: a malformed message is `H3_MESSAGE_ERROR`, and
a field section over its size limit is `H3_EXCESSIVE_LOAD`. -/
def h3Code : Error → Http.H3.Error.Code
  | .fieldSectionTooLarge _ _ => .h3ExcessiveLoad
  | _ => .h3MessageError

/-- A one-line description of the failure. -/
def describe : Error → String
  | .invalidName name detail => s!"invalid field name {carrier name}: {detail}"
  | .uppercaseName name => s!"field name {carrier name} carries an uppercase letter"
  | .connectionSpecific name =>
    s!"connection-specific field {carrier name} is forbidden in HTTP/3"
  | .teNotTrailers value => s!"te field carries a value other than trailers: {carrier value}"
  | .invalidValue name detail => s!"field {carrier name} has an invalid value: {detail}"
  | .pseudoAfterRegular name =>
    s!"pseudo-header field {carrier name} follows a regular field"
  | .duplicatePseudo name => s!"pseudo-header field {carrier name} appears more than once"
  | .unknownPseudo name => s!"pseudo-header field {carrier name} is not defined here"
  | .missingPseudo name => s!"required pseudo-header field {name} is absent"
  | .forbiddenPseudo name => s!"pseudo-header field {carrier name} is forbidden here"
  | .emptyPseudo name => s!"pseudo-header field {carrier name} has an empty value"
  | .invalidMethod value => s!"invalid :method value {carrier value}"
  | .invalidScheme value => s!"invalid :scheme value {carrier value}"
  | .invalidAuthority value => s!"invalid :authority value {carrier value}"
  | .invalidPath value => s!"invalid :path value {carrier value}"
  | .invalidStatus value => s!"invalid :status value {carrier value}"
  | .fieldSectionTooLarge size limit =>
    s!"field section of {size} octets exceeds the maximum {limit}"

end Error

instance : ToString Error := ⟨Error.describe⟩

/-- The diagnostic rendering of a field error is its one-line description. -/
instance : Repr Error where
  reprPrec error _ := reprStr (Error.describe error)

/-- A validated HTTP/3 request head. `scheme` and `path` are empty only for CONNECT, which
RFC 9114 §4.3.4 requires to omit them. `fields` holds the regular fields in wire order with
their octets preserved. -/
structure RequestHead where
  /-- The `:method` value. -/
  method : String
  /-- The `:scheme` value; empty for CONNECT. -/
  scheme : String
  /-- The `:authority` value. -/
  authority : String
  /-- The `:path` value; empty for CONNECT. -/
  path : String
  /-- The regular fields in wire order. -/
  fields : Array Field := #[]
  deriving Repr, BEq

/-- A validated HTTP/3 response head. -/
structure ResponseHead where
  /-- The three-digit `:status` value, 100 through 999. -/
  status : Nat
  /-- The regular fields in wire order. -/
  fields : Array Field := #[]
  deriving Repr, BEq

/-- Render validated ASCII octets as text. Every caller has already refused bytes above 0x7F,
so the conversion is lossless. -/
private def asciiText (bytes : ByteArray) : String :=
  String.fromUTF8! bytes

/-- Whether the array is nonempty and starts with `byte`. -/
private def startsWithByte (bytes : ByteArray) (byte : UInt8) : Bool :=
  bytes.size != 0 && bytes.get! 0 == byte

/-- Whether `bytes` equals the UTF-8 octets of the ASCII `text`. -/
private def equalsAscii (bytes : ByteArray) (text : String) : Bool :=
  let target := text.toUTF8
  if bytes.size != target.size then
    false
  else
    Id.run do
      for i in [:bytes.size] do
        if bytes.get! i != target.get! i then
          return false
      return true

/-- Whether `bytes[start..stop)` equals the ASCII `text`, ignoring ASCII letter case. -/
private def equalsAsciiIgnoreCaseRange (bytes : ByteArray) (start stop : Nat)
    (text : String) : Bool :=
  let target := text.toUTF8
  if stop < start || stop - start != target.size then
    false
  else
    Id.run do
      for i in [:target.size] do
        let a := (bytes.get! (start + i)).toNat
        let b := (target.get! i).toNat
        let al := if 65 ≤ a && a ≤ 90 then a + 32 else a
        let bl := if 65 ≤ b && b ≤ 90 then b + 32 else b
        if al != bl then
          return false
      return true

/-- Whether `bytes` carries an ASCII uppercase letter. -/
private def hasUppercase (bytes : ByteArray) : Bool :=
  Id.run do
    for i in [:bytes.size] do
      let n := (bytes.get! i).toNat
      if 65 ≤ n && n ≤ 90 then
        return true
    return false

/-- Whether `byte` is a lowercase token character (RFC 9110 §5.6.2): a digit, a lowercase ASCII
letter, or one of ``!#$%&'*+-.^_`|~``. -/
def isLowercaseTokenByte (byte : UInt8) : Bool :=
  let n := byte.toNat
  (48 ≤ n && n ≤ 57) || (97 ≤ n && n ≤ 122)
    || n == 0x21 || n == 0x23 || n == 0x24 || n == 0x25 || n == 0x26 || n == 0x27
    || n == 0x2A || n == 0x2B || n == 0x2D || n == 0x2E
    || n == 0x5E || n == 0x5F || n == 0x60 || n == 0x7C || n == 0x7E

/-- Whether `byte` is a token character with ASCII uppercase admitted, for methods and schemes
whose spellings are case-sensitive or case-insensitive tokens. -/
private def isTokenByte (byte : UInt8) : Bool :=
  let n := byte.toNat
  isLowercaseTokenByte byte || (65 ≤ n && n ≤ 90)

/-- Whether `byte` is a field-value octet (RFC 9110 §5.5): HTAB, SP, visible ASCII, or
obs-text. NUL, CR, LF, DEL and every other control octet are excluded. -/
def isFieldValueByte (byte : UInt8) : Bool :=
  let n := byte.toNat
  n == 0x09 || (0x20 ≤ n && n ≤ 0x7E) || n ≥ 0x80

/-- Whether `byte` is an ASCII decimal digit. -/
private def isDecimalByte (byte : UInt8) : Bool :=
  let n := byte.toNat
  48 ≤ n && n ≤ 57

/-- Whether `byte` is optional whitespace: SP or HTAB. -/
private def isOws (byte : UInt8) : Bool :=
  byte == 0x20 || byte == 0x09

/-- The connection-specific fields RFC 9114 §4.2 forbids in HTTP/3, compared
case-insensitively. -/
def isConnectionSpecific (name : ByteArray) : Bool :=
  equalsAsciiIgnoreCaseRange name 0 name.size "connection"
    || equalsAsciiIgnoreCaseRange name 0 name.size "proxy-connection"
    || equalsAsciiIgnoreCaseRange name 0 name.size "keep-alive"
    || equalsAsciiIgnoreCaseRange name 0 name.size "transfer-encoding"
    || equalsAsciiIgnoreCaseRange name 0 name.size "upgrade"

/-- Whether a `te` field value is a comma-separated list whose every member is `trailers`,
ignoring optional whitespace around each member and ASCII case. -/
private def onlyTrailers (value : ByteArray) : Bool :=
  Id.run do
    let n := value.size
    let mut partStart := 0
    let mut ok := true
    for i in [:n + 1] do
      if ok && (i == n || value.get! i == 0x2C) then
        let mut start := partStart
        let mut stop := i
        while start < stop && isOws (value.get! start) do
          start := start + 1
        while stop > start && isOws (value.get! (stop - 1)) do
          stop := stop - 1
        if !equalsAsciiIgnoreCaseRange value start stop "trailers" then
          ok := false
        partStart := i + 1
    return ok

/-- The RFC 9114 §4.2.2 field-section size: every field contributes its name length, its value
length and 32 octets. -/
def fieldSectionSize (fields : Array Field) : Nat :=
  fields.foldl (fun total field => total + field.name.size + field.value.size + 32) 0

/-- Check a field name: nonempty, no ASCII uppercase letter, and every byte a lowercase token
character. A colon is not a token character, so a pseudo-header name is refused here. -/
def validateName (name : ByteArray) : Except Error Unit := do
  if name.size == 0 then
    throw (.invalidName name "empty field name")
  else if hasUppercase name then
    throw (.uppercaseName name)
  else
    let bad := Id.run do
      for i in [:name.size] do
        if !isLowercaseTokenByte (name.get! i) then
          return true
      return false
    if bad then
      throw (.invalidName name "field name is not a lowercase token")
    else
      pure ()

/-- Check a field value: every octet is HTAB, SP, visible ASCII or obs-text, so NUL, CR, LF,
DEL and any other control octet is refused. -/
def validateValue (name value : ByteArray) : Except Error Unit := do
  let bad := Id.run do
    for i in [:value.size] do
      if !isFieldValueByte (value.get! i) then
        return true
    return false
  if bad then
    throw (.invalidValue name "field value contains NUL, CR, LF or another control octet")
  else
    pure ()

/-- Validate one regular field: lowercase token name, no connection-specific field, `te` only
with `trailers`, and a value without NUL, CR, LF or another control octet. -/
def validateField (field : Field) : Except Error Unit := do
  validateName field.name
  if isConnectionSpecific field.name then
    throw (.connectionSpecific field.name)
  if equalsAscii field.name "te" && !onlyTrailers field.value then
    throw (.teNotTrailers field.value)
  validateValue field.name field.value

/-- Check a field section against an optional size limit. -/
private def validateSize (fields : Array Field) (limit : Option Nat) :
    Except Error Unit :=
  match limit with
  | some max =>
    let size := fieldSectionSize fields
    if size > max then .error (.fieldSectionTooLarge size max) else .ok ()
  | none => .ok ()

/-- Whether a token of `bytes` is nonempty and every byte is a token character (RFC 9110
§5.6.2), admitting uppercase for case-sensitive method names. -/
private def validToken (bytes : ByteArray) : Bool :=
  if bytes.size == 0 then false
  else
    Id.run do
      for i in [:bytes.size] do
        if !isTokenByte (bytes.get! i) then
          return false
      return true

/-- Whether `value` is a nonempty RFC 3986 scheme: an ASCII letter followed by ASCII letters,
digits, `+`, `-` or `.`. -/
private def validScheme (value : ByteArray) : Bool :=
  if value.size == 0 then
    false
  else
    let first := (value.get! 0).toNat
    if !((65 ≤ first && first ≤ 90) || (97 ≤ first && first ≤ 122)) then
      false
    else
      Id.run do
        for i in [:value.size] do
          if i != 0 then
            let b := value.get! i
            let n := b.toNat
            let alpha := (65 ≤ n && n ≤ 90) || (97 ≤ n && n ≤ 122)
            if !(alpha || isDecimalByte b || n == 0x2B || n == 0x2D || n == 0x2E) then
              return false
        return true

/-- Whether `value` is nonempty visible ASCII (0x21 through 0x7E). -/
private def validAuthority (value : ByteArray) : Bool :=
  if value.size == 0 then
    false
  else
    Id.run do
      for i in [:value.size] do
        let n := (value.get! i).toNat
        if n < 0x21 || n > 0x7E then
          return false
      return true

/-- Whether `value` is an origin-form target led by `/`, or `*` for an OPTIONS request, with
every octet visible ASCII other than `#`. -/
private def validPath (methodText : String) (value : ByteArray) : Bool :=
  if equalsAscii value "*" then
    methodText == "OPTIONS"
  else if !startsWithByte value 0x2F then
    false
  else
    Id.run do
      for i in [:value.size] do
        let n := (value.get! i).toNat
        if n < 0x21 || n > 0x7E || n == 0x23 then
          return false
      return true

/-- Decode a `:status` value: exactly three ASCII decimal digits naming 100 through 999. -/
private def parseStatus (value : ByteArray) : Except Error Nat := do
  if value.size != 3 || !isDecimalByte (value.get! 0)
      || !isDecimalByte (value.get! 1) || !isDecimalByte (value.get! 2) then
    throw (.invalidStatus value)
  let code := ((value.get! 0).toNat - 48) * 100
    + ((value.get! 1).toNat - 48) * 10
    + ((value.get! 2).toNat - 48)
  if code < 100 || code > 999 then
    throw (.invalidStatus value)
  return code

/-- Validate a request head. Pseudo-header fields must come first, each at most once, and only
`:method`, `:scheme`, `:authority` and `:path` are defined for a request. A non-CONNECT request
requires all four; a CONNECT request requires `:method` and `:authority` and omits `:scheme`
and `:path`. Regular fields follow the lowercase, connection-specific and `te` rules, keep
their wire order, and keep their octets. `maxFieldSectionSize` is an optional bound on the
RFC 9114 §4.2.2 field-section size. -/
def validateRequestHead (fields : Array Field)
    (maxFieldSectionSize : Option Nat := none) : Except Error RequestHead := do
  validateSize fields maxFieldSectionSize
  let mut method? : Option ByteArray := none
  let mut scheme? : Option ByteArray := none
  let mut authority? : Option ByteArray := none
  let mut path? : Option ByteArray := none
  let mut regular : Array Field := #[]
  let mut regularStarted := false
  for field in fields do
    if startsWithByte field.name 0x3A then
      if regularStarted then
        throw (.pseudoAfterRegular field.name)
      if equalsAscii field.name ":method" then
        if method?.isSome then throw (.duplicatePseudo field.name)
        if field.value.size == 0 then throw (.emptyPseudo field.name)
        method? := some field.value
      else if equalsAscii field.name ":scheme" then
        if scheme?.isSome then throw (.duplicatePseudo field.name)
        if field.value.size == 0 then throw (.emptyPseudo field.name)
        scheme? := some field.value
      else if equalsAscii field.name ":authority" then
        if authority?.isSome then throw (.duplicatePseudo field.name)
        if field.value.size == 0 then throw (.emptyPseudo field.name)
        authority? := some field.value
      else if equalsAscii field.name ":path" then
        if path?.isSome then throw (.duplicatePseudo field.name)
        if field.value.size == 0 then throw (.emptyPseudo field.name)
        path? := some field.value
      else
        throw (.unknownPseudo field.name)
    else
      regularStarted := true
      validateField field
      regular := regular.push field
  let methodBytes ←
    match method? with
    | some bytes => pure bytes
    | none => throw (.missingPseudo ":method")
  if !validToken methodBytes then
    throw (.invalidMethod methodBytes)
  let methodText := asciiText methodBytes
  if methodText == "CONNECT" then
    if scheme?.isSome then throw (.forbiddenPseudo ":scheme".toUTF8)
    if path?.isSome then throw (.forbiddenPseudo ":path".toUTF8)
    let authorityBytes ←
      match authority? with
      | some bytes => pure bytes
      | none => throw (.missingPseudo ":authority")
    if !validAuthority authorityBytes then
      throw (.invalidAuthority authorityBytes)
    return ⟨methodText, "", asciiText authorityBytes, "", regular⟩
  else
    let schemeBytes ←
      match scheme? with
      | some bytes => pure bytes
      | none => throw (.missingPseudo ":scheme")
    if !validScheme schemeBytes then
      throw (.invalidScheme schemeBytes)
    let authorityBytes ←
      match authority? with
      | some bytes => pure bytes
      | none => throw (.missingPseudo ":authority")
    if !validAuthority authorityBytes then
      throw (.invalidAuthority authorityBytes)
    let pathBytes ←
      match path? with
      | some bytes => pure bytes
      | none => throw (.missingPseudo ":path")
    if !validPath methodText pathBytes then
      throw (.invalidPath pathBytes)
    return ⟨methodText, asciiText schemeBytes, asciiText authorityBytes,
      asciiText pathBytes, regular⟩

/-- Validate a response head: `:status` first, at most once, with a value of three ASCII
decimal digits naming 100 through 999, followed by regular fields. No other pseudo-header
field is defined for a response. -/
def validateResponseHead (fields : Array Field)
    (maxFieldSectionSize : Option Nat := none) : Except Error ResponseHead := do
  validateSize fields maxFieldSectionSize
  let mut status? : Option Nat := none
  let mut regular : Array Field := #[]
  let mut regularStarted := false
  for field in fields do
    if startsWithByte field.name 0x3A then
      if regularStarted then
        throw (.pseudoAfterRegular field.name)
      if !equalsAscii field.name ":status" then
        throw (.unknownPseudo field.name)
      if status?.isSome then
        throw (.duplicatePseudo field.name)
      if field.value.size == 0 then
        throw (.emptyPseudo field.name)
      status? := some (← parseStatus field.value)
    else
      regularStarted := true
      validateField field
      regular := regular.push field
  let status ←
    match status? with
    | some status => pure status
    | none => throw (.missingPseudo ":status")
  return ⟨status, regular⟩

/-- Validate a trailer field section: no pseudo-header field may appear, and every field follows
the regular-field rules. -/
def validateTrailers (fields : Array Field)
    (maxFieldSectionSize : Option Nat := none) : Except Error (Array Field) := do
  validateSize fields maxFieldSectionSize
  let mut trailers : Array Field := #[]
  for field in fields do
    if startsWithByte field.name 0x3A then
      throw (.unknownPseudo field.name)
    validateField field
    trailers := trailers.push field
  return trailers

end Field

end Http.H3
