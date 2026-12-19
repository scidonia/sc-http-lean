/-
  Pure client-core contract for `Http.Client`.

  Actor: a pure consumer holding `Http.Client` values (`Url`, `Header`, `DestinationConfig`,
  `RequestBuilder`, `Profile`, `Signer`, `Auth`, `Request`) and reading pure results.
  Boundary: the public pure entry points of `Http.Client.Config`, `Http.Client.Request`,
  `Http.Client.HeaderPolicy`, and `Http.Client.Profile`. No check opens a socket, reads a clock,
  reaches a network, or performs a runtime effect; a `BodySource.openReader` is a never-invoked
  closure carried as data and each `Signer.sign` is a pure closure deriving headers from its
  input request.

  Given/When/Then per scenario:
  - CLIENT1: Given canonical and refused URL fixtures, when origins, destination defaults, and
    protocol plans are resolved, then scheme/host/port normalize, path/query are ignored,
    defaults are exact, and the plan comes from `Http.Protocol.decide`.
  - CLIENT2: Given default and constructed TLS/mTLS/verification values, when they are read from
    a `TlsConfig` and embedded in a `DestinationConfig`, then the exact nested fields return and
    defaults hold; verification has no disable field.
  - CLIENT3: Given a request builder and a never-invoked body source, when methods, headers,
    bodies, and sources are set and built or copied from a request, then replacement is
    case-insensitive, append preserves order, body and source are mutually exclusive, and
    request order and body forms are preserved.
  - CLIENT4: Given profile defaults, auth, overrides, and request headers, when defaults are
    resolved and a hop is prepared, then layer order, auth header construction, typed header
    refusal, and case-insensitive request override hold.
  - CLIENT5: Given header defaults and request fields in several spellings and orders, when
    they are merged, then request fields override defaults case-insensitively, equal names keep
    combined order, distinct-name permutation yields one deterministic order, and empty sides
    sort stably.
  - CLIENT6: Given defaults and requests carrying credentials and non-credential fields, when
    a hop is computed for same-origin and cross-origin pairs, then credentials appear exactly
    when `Http.Policy.Redirect.sameOrigin` is true, non-credential defaults survive, and
    `Profile.prepareHop` strips credentials over the merged set.
  - CLIENT7: Given destination-bound signers and cross-origin post-strip requests, when a signer
    or profile hop is applied, then off-origin signing is refused without calling `sign`,
    unresolved destinations are refused, signer headers merge deterministically on-origin, and
    profile stripping runs before signing.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/client/ClientCoreContract.lean
-/
import Http.Client
import Http.Protocol
import Http.Policy.Redirect

open Http Http.Client

namespace ClientCoreContract

/-! ## Reporting -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "the condition was false"
    pure false

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

def exceptEquals {ε α : Type} [BEq ε] [BEq α]
    (expected actual : Except ε α) : Bool :=
  match expected, actual with
  | .ok expectedValue, .ok actualValue => expectedValue == actualValue
  | .error expectedError, .error actualError => expectedError == actualError
  | _, _ => false

def describeExcept {ε α : Type} [Repr ε] [Repr α] (result : Except ε α) : String :=
  match result with
  | .ok value => s!".ok {repr value}"
  | .error error => s!".error {repr error}"

def checkExceptEq {ε α : Type} (label : String) (expected actual : Except ε α)
    [BEq ε] [BEq α] [Repr ε] [Repr α] : IO Bool :=
  if exceptEquals expected actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"expected {describeExcept expected}, got {describeExcept actual}"
    pure false

/-! ## Fixtures and result views -/

def utf8 (text : String) : ByteArray := text.toUTF8

def headerValue? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header => if header.nameEq name then some header.value else none

def headerInOption? (headers? : Option (Array Header)) (name : String) : Option String :=
  headers?.bind fun headers => headerValue? headers name

def planOf? : Except Http.Protocol.Refusal Http.Protocol.Plan → Option Http.Protocol.Plan
  | .ok plan => some plan
  | .error _ => none

def builderError? (result : Except HeaderError RequestBuilder) : Option HeaderError :=
  match result with
  | .error error => some error
  | .ok _ => none

def checkBuilderHeaders (label : String) (result : Except HeaderError RequestBuilder)
    (expected : Array Header) : IO Bool :=
  match result with
  | .error error => do
    reportFailure label s!"unexpected HeaderError {repr error}"
    pure false
  | .ok builder => do
    let built := builder.build
    let a ← checkEq label expected built.headers
    let b ← checkEqBytes s!"{label}: body is empty" ByteArray.empty built.body
    let c ← checkTrue s!"{label}: body source is absent" built.bodySource.isNone
    let d ← checkEq s!"{label}: bodyConflict? is none" (none : Option String)
      (Request.bodyConflict? built)
    pure (a && b && c && d)

/-- Check a successful `fromRequest` result's built request state and body-conflict invariant. -/
def checkFromRequestOk (label : String) (result : Except String RequestBuilder)
    (method : Method) (url : Url) (headers : Array Header)
    (expectedBody : ByteArray) (expectedSourceLength : Option (Option Nat)) : IO Bool := do
  match result with
  | .error detail => do
    reportFailure label s!"expected .ok builder, got .error {repr detail}"
    pure false
  | .ok builder => do
    IO.println s!"PASS {label}: result is .ok"
    let built := builder.build
    let a ← checkEq s!"{label}: method" method built.method
    let b ← checkEq s!"{label}: url" url built.url
    let c ← checkEq s!"{label}: headers values and order" headers built.headers
    let d ← checkEqBytes s!"{label}: body" expectedBody built.body
    let e ← checkEq s!"{label}: body source length" expectedSourceLength
      (built.bodySource.map (·.length))
    let f ← checkEq s!"{label}: bodyConflict? is none" (none : Option String)
      (Request.bodyConflict? built)
    pure (a && b && c && d && e && f)

/-- Render a builder's public state for failure messages without exposing its private fields. -/
def describeBuilder (builder : RequestBuilder) : String :=
  let built := builder.build
  s!"method={repr builder.method}, url={repr builder.url}, headers={repr builder.headers}, body={describeBytes built.body}, bodySourceLength={repr (built.bodySource.map (·.length))}"

private instance requestBuilderBEq : BEq RequestBuilder :=
  { beq := fun left right =>
      left.method == right.method && left.url == right.url
        && left.headers == right.headers
        && left.build.body == right.build.body
        && left.build.bodySource.isSome == right.build.bodySource.isSome
        && left.build.bodySource.map (·.length)
          == right.build.bodySource.map (·.length) }

private instance requestBuilderRepr : Repr RequestBuilder :=
  { reprPrec := fun builder _ => repr (describeBuilder builder) }

def signerError? (result : Except SignerError Request) : Option SignerError :=
  match result with
  | .error error => some error
  | .ok _ => none

def signerHeaders? (result : Except SignerError Request) : Option (Array Header) :=
  match result with
  | .ok request => some request.headers
  | .error _ => none

def profileError? (result : Except ProfileError Request) : Option ProfileError :=
  match result with
  | .error error => some error
  | .ok _ => none

def profileHeaders? (result : Except ProfileError Request) : Option (Array Header) :=
  match result with
  | .ok request => some request.headers
  | .error _ => none

/-! ## CLIENT1 — Canonical origin and destination configuration -/

def u1 : Url :=
  { scheme := "HTTPS", host := "API.Example", port := some 443, path := "/a",
    query := .raw "x=1" }

def u2 : Url :=
  { scheme := "https", host := "api.example", path := "/b" }

def u3 : Url :=
  { scheme := "http", host := "API.EXAMPLE", port := some 80, path := "/" }

def u4 : Url :=
  { scheme := "http", host := "api.example", path := "/" }

def uFtp : Url :=
  { scheme := "ftp", host := "api.example" }

def uEmpty : Url :=
  { scheme := "https", host := "" }

/-- Resolve an origin only through `Origin.ofUrl?`, asserting presence and readable fields. -/
def checkResolvedOrigin (label : String) (url : Url)
    (scheme host : String) (port : Nat) : IO (Bool × Option Origin) := do
  match Origin.ofUrl? url with
  | none => do
    reportFailure label "Origin.ofUrl? returned none"
    pure (false, none)
  | some origin => do
    IO.println s!"PASS {label}: Origin.ofUrl? is some"
    let a ← checkEq s!"{label}: scheme" scheme origin.scheme
    let b ← checkEq s!"{label}: host" host origin.host
    let c ← checkEq s!"{label}: port" port origin.port
    pure (a && b && c, some origin)

def checkOriginSecurity (label : String) (origin? : Option Origin)
    (expected : Http.Protocol.Security) : IO Bool :=
  match origin? with
  | some origin => checkEq label expected (Origin.security origin)
  | none => do
    reportFailure label "origin was not resolved"
    pure false

def withConfig (label : String) (config? : Option DestinationConfig)
    (check : DestinationConfig → IO Bool) : IO Bool :=
  match config? with
  | some config => check config
  | none => do
    reportFailure label "DestinationConfig.ofUrl? returned none"
    pure false

def checkClient1 : IO Bool := do
  let mut allOk := true

  let (u1Ok, o1?) ← checkResolvedOrigin
    "CLIENT1: Origin.ofUrl? u1 is the normalized https origin" u1 "https" "api.example" 443
  allOk := u1Ok && allOk
  allOk := (← checkEq "CLIENT1: Origin.ofUrl? u1 equals u2, ignoring path and query"
    (Origin.ofUrl? u2) (Origin.ofUrl? u1)) && allOk
  let (u3Ok, o3?) ← checkResolvedOrigin
    "CLIENT1: Origin.ofUrl? u3 is the normalized http origin" u3 "http" "api.example" 80
  allOk := u3Ok && allOk
  allOk := (← checkEq "CLIENT1: Origin.ofUrl? u3 equals u4, implicit and explicit default port"
    (Origin.ofUrl? u4) (Origin.ofUrl? u3)) && allOk
  allOk := (← checkEq "CLIENT1: Origin.ofUrl? refuses the ftp scheme"
    (none : Option Origin) (Origin.ofUrl? uFtp)) && allOk
  allOk := (← checkEq "CLIENT1: Origin.ofUrl? refuses an empty host"
    (none : Option Origin) (Origin.ofUrl? uEmpty)) && allOk
  allOk := (← checkOriginSecurity "CLIENT1: Origin.security o1 is tls" o1?
    Http.Protocol.Security.tls) && allOk
  allOk := (← checkOriginSecurity "CLIENT1: Origin.security o3 is cleartext" o3?
    Http.Protocol.Security.cleartext) && allOk

  let configHttps? := DestinationConfig.ofUrl? u2
  allOk := (← checkEq "CLIENT1: DestinationConfig.ofUrl? u2 has the normalized origin"
    (Origin.ofUrl? u2) (configHttps?.map (·.origin))) && allOk
  allOk := (← checkEq "CLIENT1: default protocol is .negotiate"
    (some Http.Protocol.Preference.negotiate) (configHttps?.map (·.protocol))) && allOk
  allOk := (← checkEq "CLIENT1: default tls is {}"
    (some ({} : TlsConfig)) (configHttps?.map (·.tls))) && allOk
  allOk := (← checkEq "CLIENT1: default verification caFile is none"
    (some none) (configHttps?.map (·.tls.verification.caFile))) && allOk
  allOk := (← checkEq "CLIENT1: default clientIdentity is none"
    (some none) (configHttps?.map (·.tls.clientIdentity))) && allOk
  allOk := (← checkEq "CLIENT1: default postHandshakeAuth is false"
    (some false) (configHttps?.map (·.tls.postHandshakeAuth))) && allOk
  allOk := (← checkEq "CLIENT1: default retry maxAttempts is 3"
    (some 3) (configHttps?.map (·.retry.maxAttempts))) && allOk
  allOk := (← checkEq "CLIENT1: default retry initialDelayMs is 200"
    (some 200) (configHttps?.map (·.retry.initialDelayMs))) && allOk
  allOk := (← checkEq "CLIENT1: default retry maxDelayMs is 20000"
    (some 20000) (configHttps?.map (·.retry.maxDelayMs))) && allOk
  allOk := (← checkEq "CLIENT1: default retry multiplier is 2"
    (some 2) (configHttps?.map (·.retry.multiplier))) && allOk
  allOk := (← checkEq "CLIENT1: default retry jitterCapMs is 0"
    (some 0) (configHttps?.map (·.retry.jitterCapMs))) && allOk
  allOk := (← checkEq "CLIENT1: default retry retryableCodes is empty"
    (some ([] : List Nat)) (configHttps?.map (·.retry.retryableCodes))) && allOk
  allOk := (← checkEq "CLIENT1: default redirectLimits.maxRedirects is 10"
    (some 10) (configHttps?.map (·.redirectLimits.maxRedirects))) && allOk
  allOk := (← checkEq "CLIENT1: default maxBodyBytes is 1048576"
    (some 1048576) (configHttps?.map (·.maxBodyBytes))) && allOk

  let capsHttps : Http.Protocol.Capabilities := { http1 := true, h2OverTls := true }
  let expectedNegotiate : Except Http.Protocol.Refusal Http.Protocol.Plan :=
    Http.Protocol.decide .negotiate .tls capsHttps
  let protocolOk ← withConfig
    "CLIENT1: DestinationConfig.ofUrl? u2 resolves configHttps" configHttps?
    fun configHttps => do
      let mut ok := true
      let negotiateResult : Except Http.Protocol.Refusal Http.Protocol.Plan :=
        configHttps.protocolPlan capsHttps
      ok := (← checkExceptEq
        "CLIENT1: protocolPlan uses Http.Protocol.decide .negotiate .tls capsHttps"
        expectedNegotiate negotiateResult) && ok
      let negotiatePlan := planOf? negotiateResult
      ok := (← checkEq "CLIENT1: negotiated plan selects http2"
        (some Http.Protocol.Selected.http2) (negotiatePlan.map (·.selected))) && ok
      ok := (← checkEq "CLIENT1: negotiated plan has tls security"
        (some Http.Protocol.Security.tls) (negotiatePlan.map (·.security))) && ok
      ok := (← checkEq "CLIENT1: negotiated plan offers h2 then http/1.1"
        (some #["h2", "http/1.1"]) (negotiatePlan.map (·.alpn))) && ok
      ok := (← checkEq "CLIENT1: negotiated plan has no cleartext h2 mode"
        (some none) (negotiatePlan.map (·.cleartextH2))) && ok
      ok := (← checkEq "CLIENT1: negotiated plan falls back to http1"
        (some (some Http.Protocol.Selected.http1)) (negotiatePlan.map (·.fallback))) && ok

      let configHttp3 : DestinationConfig := { configHttps with protocol := .http3 }
      let http3Expected : Except Http.Protocol.Refusal Http.Protocol.Plan :=
        .error (.reserved .http3)
      ok := (← checkExceptEq "CLIENT1: .http3 preference is refused as reserved"
        http3Expected (configHttp3.protocolPlan capsHttps)) && ok
      pure ok
  allOk := protocolOk && allOk

  let configCleartext? := DestinationConfig.ofUrl? u3
  let capsHttp1 : Http.Protocol.Capabilities := { http1 := true }
  let cleartextOk ← withConfig
    "CLIENT1: DestinationConfig.ofUrl? u3 resolves configCleartext" configCleartext?
    fun configCleartext => do
      let mut ok := true
      let cleartextResult := configCleartext.protocolPlan capsHttp1
      let cleartextExpected : Except Http.Protocol.Refusal Http.Protocol.Plan :=
        .ok { selected := .http1, security := .cleartext }
      ok := (← checkExceptEq
        "CLIENT1: cleartext origin with capsHttp1 yields ok http1 cleartext"
        cleartextExpected cleartextResult) && ok
      let cleartextPlan := planOf? cleartextResult
      ok := (← checkEq "CLIENT1: cleartext plan selects http1"
        (some Http.Protocol.Selected.http1) (cleartextPlan.map (·.selected))) && ok
      ok := (← checkEq "CLIENT1: cleartext plan has cleartext security"
        (some Http.Protocol.Security.cleartext) (cleartextPlan.map (·.security))) && ok
      pure ok
  allOk := cleartextOk && allOk
  pure allOk

/-! ## CLIENT2 — Connection-level TLS/mTLS/verification configuration -/

def checkClient2 : IO Bool := do
  let defaultTls : TlsConfig := {}
  let a ← checkEq "CLIENT2: default Verification.caFile is none"
    (none : Option String) defaultTls.verification.caFile
  let b ← checkEq "CLIENT2: default ClientIdentity is none"
    (none : Option ClientIdentity) defaultTls.clientIdentity
  let c ← checkEq "CLIENT2: default postHandshakeAuth is false" false defaultTls.postHandshakeAuth
  let configHttps? := DestinationConfig.ofUrl? u2
  let d ← checkEq "CLIENT2: DestinationConfig.ofUrl? u2 carries the default TlsConfig"
    (some ({} : TlsConfig)) (configHttps?.map (·.tls))

  let verification : Verification := { caFile := some "/etc/ca.pem" }
  let e ← checkEq "CLIENT2: Verification reads back caFile"
    (some "/etc/ca.pem") verification.caFile
  let identity : ClientIdentity := { certFile := "client.pem", keyFile := "client.key" }
  let f ← checkEq "CLIENT2: ClientIdentity reads back certFile"
    "client.pem" identity.certFile
  let g ← checkEq "CLIENT2: ClientIdentity reads back keyFile"
    "client.key" identity.keyFile

  let customTls : TlsConfig :=
    { verification := verification, clientIdentity := some identity, postHandshakeAuth := true }
  let customOk ←
    match Origin.ofUrl? u1 with
    | none => do
      reportFailure "CLIENT2: Origin.ofUrl? u1 resolves o1 for configCustom" "got none"
      pure false
    | some o1 => do
      IO.println "PASS CLIENT2: Origin.ofUrl? u1 resolves o1 for configCustom"
      let configCustom : DestinationConfig := { origin := o1, tls := customTls }
      let h ← checkEq "CLIENT2: embedded TlsConfig returns the exact caFile"
        (some "/etc/ca.pem") configCustom.tls.verification.caFile
      let i ← checkEq "CLIENT2: embedded TlsConfig returns the exact client identity"
        (some identity) configCustom.tls.clientIdentity
      let j ← checkEq "CLIENT2: embedded TlsConfig returns postHandshakeAuth"
        true configCustom.tls.postHandshakeAuth
      pure (h && i && j)
  -- Verification has no disable field; this is a type-level property confirmed by inspecting
  -- the `Verification` structure, not a runtime assertion.
  pure (a && b && c && d && e && f && g && customOk)

/-! ## CLIENT3 — Request builder -/

def source : BodySource :=
  { length := some 17, openReader := pure { next := pure .end } }

def checkClient3 : IO Bool := do
  let mut allOk := true

  -- `new`: defaults and no body conflict.
  let newBuilt := (RequestBuilder.new u1).build
  allOk := (← checkEq "CLIENT3: new builder defaults to GET" Method.get newBuilt.method) && allOk
  allOk := (← checkEq "CLIENT3: new builder keeps the URL" u1 newBuilt.url) && allOk
  allOk := (← checkEq "CLIENT3: new builder has no headers"
    (#[] : Array Header) newBuilt.headers) && allOk
  allOk := (← checkEqBytes "CLIENT3: new builder has an empty body"
    ByteArray.empty newBuilt.body) && allOk
  allOk := (← checkTrue "CLIENT3: new builder has no body source"
    newBuilt.bodySource.isNone) && allOk
  allOk := (← checkEq "CLIENT3: new builder has no body conflict"
    (none : Option String) (Request.bodyConflict? newBuilt)) && allOk

  -- `withHeader?`/`addHeader?` chains.
  let replaceChain : Except HeaderError RequestBuilder := do
    let b1 ← RequestBuilder.withHeader? (RequestBuilder.new u1) "X-Trace" "one"
    RequestBuilder.withHeader? b1 "x-trace" "two"
  let expectedReplaced : Array Header :=
    #[Header.ofValid "x-trace" "two" (by decide)]
  allOk := (← checkBuilderHeaders
    "CLIENT3: withHeader? replaces case-insensitively and keeps one header"
    replaceChain expectedReplaced) && allOk
  let appendChain : Except HeaderError RequestBuilder := do
    let b1 ← RequestBuilder.withHeader? (RequestBuilder.new u1) "X-Trace" "one"
    let b2 ← RequestBuilder.withHeader? b1 "x-trace" "two"
    RequestBuilder.addHeader? b2 "X-Trace" "three"
  let expectedAppended : Array Header :=
    #[Header.ofValid "x-trace" "two" (by decide),
      Header.ofValid "X-Trace" "three" (by decide)]
  allOk := (← checkBuilderHeaders
    "CLIENT3: addHeader? appends a second value in order"
    appendChain expectedAppended) && allOk
  let badHeader := RequestBuilder.withHeader? (RequestBuilder.new u1) "Bad Name" "v"
  allOk := (← checkEq "CLIENT3: withHeader? refuses a non-token name"
    (some (.nonTokenName "Bad Name")) (builderError? badHeader)) && allOk

  -- Direct `withHeader`/`addHeader` chains still satisfy the no-conflict invariant.
  let directReplace : RequestBuilder :=
    RequestBuilder.withHeader
      (RequestBuilder.withHeader (RequestBuilder.new u1)
        (Header.ofValid "X-Direct" "one" (by decide)))
      (Header.ofValid "x-direct" "two" (by decide))
  let directReplaceExpected : Array Header :=
    #[Header.ofValid "x-direct" "two" (by decide)]
  allOk := (← checkBuilderHeaders
    "CLIENT3: withHeader replaces case-insensitively through the builder"
    (Except.ok directReplace) directReplaceExpected) && allOk
  let directAppend : RequestBuilder :=
    RequestBuilder.addHeader
      (RequestBuilder.withHeader (RequestBuilder.new u1)
        (Header.ofValid "X-Direct" "one" (by decide)))
      (Header.ofValid "X-Direct" "two" (by decide))
  let directAppendExpected : Array Header :=
    #[Header.ofValid "X-Direct" "one" (by decide),
      Header.ofValid "X-Direct" "two" (by decide)]
  allOk := (← checkBuilderHeaders
    "CLIENT3: addHeader appends without replacing through the builder"
    (Except.ok directAppend) directAppendExpected) && allOk

  -- `withMethod` chain: method replaced, body state unchanged, no conflict.
  let methodBuilt := (RequestBuilder.withMethod (RequestBuilder.new u1) .post).build
  allOk := (← checkEq "CLIENT3: withMethod chain sets the method"
    Method.post methodBuilt.method) && allOk
  allOk := (← checkEqBytes "CLIENT3: withMethod chain keeps an empty body"
    ByteArray.empty methodBuilt.body) && allOk
  allOk := (← checkTrue "CLIENT3: withMethod chain has no body source"
    methodBuilt.bodySource.isNone) && allOk
  allOk := (← checkEq "CLIENT3: withMethod chain has no body conflict"
    (none : Option String) (Request.bodyConflict? methodBuilt)) && allOk

  -- Whole-body and body-source transitions.
  let bodyBuilt :=
    (RequestBuilder.withBody (RequestBuilder.new u1) (utf8 "abc")).build
  allOk := (← checkEqBytes "CLIENT3: withBody stores the exact whole-body bytes"
    (utf8 "abc") bodyBuilt.body) && allOk
  allOk := (← checkTrue "CLIENT3: withBody leaves no body source"
    bodyBuilt.bodySource.isNone) && allOk
  allOk := (← checkEq "CLIENT3: withBody request has no body conflict"
    (none : Option String) (Request.bodyConflict? bodyBuilt)) && allOk

  let sourceBuilt :=
    (RequestBuilder.withBodySource (RequestBuilder.new u1) source).build
  allOk := (← checkTrue "CLIENT3: withBodySource clears the whole-body bytes"
    sourceBuilt.body.isEmpty) && allOk
  allOk := (← checkEq "CLIENT3: withBodySource binds the caller's source length"
    (some (some 17)) (sourceBuilt.bodySource.map (·.length))) && allOk
  allOk := (← checkEq "CLIENT3: withBodySource request has no body conflict"
    (none : Option String) (Request.bodyConflict? sourceBuilt)) && allOk

  let sourceAfterBody :=
    (RequestBuilder.withBodySource
      (RequestBuilder.withBody (RequestBuilder.new u1) (utf8 "abc")) source).build
  allOk := (← checkTrue "CLIENT3: withBodySource after withBody clears the body bytes"
    sourceAfterBody.body.isEmpty) && allOk
  allOk := (← checkEq "CLIENT3: withBodySource after withBody binds the source length"
    (some (some 17)) (sourceAfterBody.bodySource.map (·.length))) && allOk
  allOk := (← checkEq "CLIENT3: withBodySource after withBody has no body conflict"
    (none : Option String) (Request.bodyConflict? sourceAfterBody)) && allOk

  let bodyAgainBuilt :=
    (RequestBuilder.withBody
      (RequestBuilder.withBodySource (RequestBuilder.new u1) source) (utf8 "xy")).build
  allOk := (← checkEqBytes "CLIENT3: withBody after withBodySource replaces the body bytes"
    (utf8 "xy") bodyAgainBuilt.body) && allOk
  allOk := (← checkTrue "CLIENT3: withBody after withBodySource clears the source"
    bodyAgainBuilt.bodySource.isNone) && allOk
  allOk := (← checkEq "CLIENT3: withBody after withBodySource has no body conflict"
    (none : Option String) (Request.bodyConflict? bodyAgainBuilt)) && allOk

  let emptyBodyBuilt :=
    (RequestBuilder.withBody (RequestBuilder.new u1) ByteArray.empty).build
  allOk := (← checkEqBytes "CLIENT3: withBody with empty bytes keeps the body empty"
    ByteArray.empty emptyBodyBuilt.body) && allOk
  allOk := (← checkTrue "CLIENT3: withBody with empty bytes leaves no body source"
    emptyBodyBuilt.bodySource.isNone) && allOk
  allOk := (← checkEq "CLIENT3: withBody with empty bytes has no body conflict"
    (none : Option String) (Request.bodyConflict? emptyBodyBuilt)) && allOk

  let alternatingBuilt :=
    (RequestBuilder.withBodySource
      (RequestBuilder.withBody
        (RequestBuilder.withBodySource
          (RequestBuilder.withBody (RequestBuilder.new u1) (utf8 "abc")) source)
        (utf8 "xy")) source).build
  allOk := (← checkTrue "CLIENT3: alternating body forms leave the body bytes empty"
    alternatingBuilt.body.isEmpty) && allOk
  allOk := (← checkEq "CLIENT3: alternating body forms bind the source length"
    (some (some 17)) (alternatingBuilt.bodySource.map (·.length))) && allOk
  allOk := (← checkEq "CLIENT3: alternating body forms have no body conflict"
    (none : Option String) (Request.bodyConflict? alternatingBuilt)) && allOk

  -- Reachable conflict probe: the public `Request` boundary reports the conflict, and
  -- `fromRequest` refuses it with the exact detail instead of producing a builder.
  let conflictRequest : Request :=
    { url := u1, body := utf8 "abc", bodySource := some source }
  let conflictDetail := "the request carries both whole-body bytes and a body source"
  allOk := (← checkEq "CLIENT3: Request.bodyConflict? reports the conflicting request detail"
    (some conflictDetail) (Request.bodyConflict? conflictRequest)) && allOk
  let conflictExpected : Except String RequestBuilder := .error conflictDetail
  allOk := (← checkExceptEq
    "CLIENT3: fromRequest refuses a conflicting Request with the exact detail"
    conflictExpected (RequestBuilder.fromRequest conflictRequest)) && allOk

  -- Non-conflicting `fromRequest` ok cases: body-only, source-only, and empty.
  let rBody : Request :=
    { method := .post, url := u2
      headers := #[Header.ofValid "X-A" "1" (by decide),
        Header.ofValid "X-B" "2" (by decide)]
      body := utf8 "xy" }
  allOk := (← checkFromRequestOk "CLIENT3: fromRequest body-only rBody"
    (RequestBuilder.fromRequest rBody) Method.post u2 rBody.headers (utf8 "xy") none) && allOk

  let rSource : Request :=
    { method := .put, url := u1
      headers := #[Header.ofValid "X-C" "3" (by decide),
        Header.ofValid "X-A" "1" (by decide)]
      bodySource := some source }
  allOk := (← checkFromRequestOk "CLIENT3: fromRequest source-only rSource"
    (RequestBuilder.fromRequest rSource) Method.put u1 rSource.headers ByteArray.empty
    (some (some 17))) && allOk

  let emptyRequest : Request := { url := u1 }
  allOk := (← checkFromRequestOk "CLIENT3: fromRequest empty request"
    (RequestBuilder.fromRequest emptyRequest) Method.get u1 (#[] : Array Header)
    ByteArray.empty none) && allOk

  pure allOk

/-! ## CLIENT4 — Profile layering, auth, and header construction -/

def profileDefaultHeaders : Array Header :=
  #[Header.ofValid "User-Agent" "base" (by decide),
    Header.ofValid "Authorization" "from-default" (by decide),
    Header.ofValid "X-Base" "keep" (by decide)]

def profileOverrides : Array Header :=
  #[Header.ofValid "User-Agent" "override" (by decide),
    Header.ofValid "X-Override" "yes" (by decide)]

def tokenProfile : Profile :=
  { defaultHeaders := profileDefaultHeaders
    auth := some (Auth.bearer "tok")
    overrides := profileOverrides }

def checkClient4 : IO Bool := do
  let resolvedExpected : Array Header :=
    #[Header.ofValid "Authorization" "Bearer tok" (by decide),
      Header.ofValid "User-Agent" "override" (by decide),
      Header.ofValid "X-Base" "keep" (by decide),
      Header.ofValid "X-Override" "yes" (by decide)]
  let resolvedResult := tokenProfile.resolvedDefaults?
  let resolved : Except HeaderError (Array Header) := .ok resolvedExpected
  let a ← checkExceptEq "CLIENT4: resolvedDefaults? layers defaults, auth, and overrides sorted"
    resolved resolvedResult

  let noAuthProfile : Profile := { defaultHeaders := profileDefaultHeaders }
  let noAuthExpected : Array Header :=
    #[Header.ofValid "Authorization" "from-default" (by decide),
      Header.ofValid "User-Agent" "base" (by decide),
      Header.ofValid "X-Base" "keep" (by decide)]
  let noAuthResult := noAuthProfile.resolvedDefaults?
  let noAuthResolved : Except HeaderError (Array Header) := .ok noAuthExpected
  let b ← checkExceptEq "CLIENT4: without auth or overrides defaults keep exact values"
    noAuthResolved noAuthResult

  let bearerExpected : Except HeaderError Header :=
    .ok (Header.ofValid "Authorization" "Bearer tok" (by decide))
  let c ← checkExceptEq "CLIENT4: Auth.header? bearer builds Authorization: Bearer tok"
    bearerExpected (Auth.header? (.bearer "tok"))
  let basicExpected : Except HeaderError Header :=
    .ok (Header.ofValid "Authorization" "Basic QWxhZGRpbjpvcGVuIHNlc2FtZQ==" (by decide))
  let d ← checkExceptEq "CLIENT4: Auth.header? basic base64-encodes username:password"
    basicExpected (Auth.header? (.basic "Aladdin" "open sesame"))
  let badBearer : Except HeaderError Header := .error (.controlInValue "Authorization")
  let e ← checkExceptEq "CLIENT4: Auth.header? refuses a control character in the token"
    badBearer (Auth.header? (.bearer "bad\nvalue"))
  let badProfile : Profile := { auth := some (Auth.bearer "bad\nvalue") }
  let badResolved : Except HeaderError (Array Header) :=
    .error (.controlInValue "Authorization")
  let f ← checkExceptEq "CLIENT4: resolvedDefaults? returns the auth header refusal"
    badResolved badProfile.resolvedDefaults?

  let prepRequest : Request :=
    { url := u1
      headers := #[Header.ofValid "user-agent" "req-agent" (by decide),
        Header.ofValid "authorization" "Bearer req" (by decide)] }
  let prepExpected : Array Header :=
    #[Header.ofValid "authorization" "Bearer req" (by decide),
      Header.ofValid "user-agent" "req-agent" (by decide),
      Header.ofValid "X-Base" "keep" (by decide),
      Header.ofValid "X-Override" "yes" (by decide)]
  let g ← checkEq
    "CLIENT4: prepareHop merges defaults with request headers overriding case-insensitively"
    (some prepExpected) (profileHeaders? (tokenProfile.prepareHop prepRequest))
  pure (a && b && c && d && e && f && g)

/-! ## CLIENT5 — Deterministic header merge -/

def checkClient5 : IO Bool := do
  let defaults5 : Array Header :=
    #[Header.ofValid "B-Def" "1" (by decide),
      Header.ofValid "A-Def" "d" (by decide),
      Header.ofValid "X-Match" "def" (by decide),
      Header.ofValid "C-Def" "3" (by decide)]
  let request5 : Array Header :=
    #[Header.ofValid "x-match" "req1" (by decide),
      Header.ofValid "B-Req" "2" (by decide),
      Header.ofValid "x-match" "req2" (by decide)]
  let expected5 : Array Header :=
    #[Header.ofValid "A-Def" "d" (by decide),
      Header.ofValid "B-Def" "1" (by decide),
      Header.ofValid "B-Req" "2" (by decide),
      Header.ofValid "C-Def" "3" (by decide),
      Header.ofValid "x-match" "req1" (by decide),
      Header.ofValid "x-match" "req2" (by decide)]
  let a ← checkEq
    "CLIENT5: merge drops same-name defaults and keeps request multi-value order sorted"
    expected5 (HeaderPolicy.merge defaults5 request5)

  let defaultsOrder1 : Array Header :=
    #[Header.ofValid "X-D" "4" (by decide),
      Header.ofValid "X-B" "2" (by decide),
      Header.ofValid "X-A" "1" (by decide)]
  let requestOrder1 : Array Header :=
    #[Header.ofValid "X-C" "3" (by decide),
      Header.ofValid "X-E" "5" (by decide)]
  let defaultsOrder2 : Array Header :=
    #[Header.ofValid "X-A" "1" (by decide),
      Header.ofValid "X-D" "4" (by decide),
      Header.ofValid "X-B" "2" (by decide)]
  let requestOrder2 : Array Header :=
    #[Header.ofValid "X-E" "5" (by decide),
      Header.ofValid "X-C" "3" (by decide)]
  let merged1 := HeaderPolicy.merge defaultsOrder1 requestOrder1
  let merged2 := HeaderPolicy.merge defaultsOrder2 requestOrder2
  let expectedOrder : Array Header :=
    #[Header.ofValid "X-A" "1" (by decide),
      Header.ofValid "X-B" "2" (by decide),
      Header.ofValid "X-C" "3" (by decide),
      Header.ofValid "X-D" "4" (by decide),
      Header.ofValid "X-E" "5" (by decide)]
  let b ← checkEq "CLIENT5: permuted distinct-name inputs merge identically"
    merged1 merged2
  let c ← checkEq "CLIENT5: first input order yields x-a..x-e with values 1..5"
    expectedOrder merged1
  let d ← checkEq "CLIENT5: second input order yields x-a..x-e with values 1..5"
    expectedOrder merged2

  let dupDefaults : Array Header :=
    #[Header.ofValid "X-Dup" "d1" (by decide),
      Header.ofValid "X-Dup" "d2" (by decide)]
  let dupRequest : Array Header :=
    #[Header.ofValid "x-dup" "r" (by decide)]
  let dupExpected : Array Header :=
    #[Header.ofValid "x-dup" "r" (by decide)]
  let e ← checkEq "CLIENT5: all same-name defaults are dropped for overriding request"
    dupExpected (HeaderPolicy.merge dupDefaults dupRequest)

  let sortedDefaultsExpected : Array Header :=
    #[Header.ofValid "X-A" "1" (by decide),
      Header.ofValid "X-B" "2" (by decide),
      Header.ofValid "X-D" "4" (by decide)]
  let f ← checkEq "CLIENT5: empty-request merge returns defaults sorted by lowercased name"
    sortedDefaultsExpected (HeaderPolicy.merge defaultsOrder1 #[])
  let sortedRequestExpected : Array Header :=
    #[Header.ofValid "B-Req" "2" (by decide),
      Header.ofValid "x-match" "req1" (by decide),
      Header.ofValid "x-match" "req2" (by decide)]
  let g ← checkEq
    "CLIENT5: empty-defaults merge returns request sorted stably by lowercased name"
    sortedRequestExpected (HeaderPolicy.merge #[] request5)
  pure (a && b && c && d && e && f && g)

/-! ## CLIENT6 — Cross-origin credential stripping over the merged header set -/

def hopDefaults : Array Header :=
  #[Header.ofValid "Authorization" "default-secret" (by decide),
    Header.ofValid "Cookie" "default-cookie" (by decide),
    Header.ofValid "Proxy-Authorization" "default-proxy" (by decide),
    Header.ofValid "User-Agent" "agent" (by decide),
    Header.ofValid "Accept" "application/json" (by decide)]

def hopRequest : Array Header :=
  #[Header.ofValid "X-Req" "one" (by decide),
    Header.ofValid "Authorization" "req-secret" (by decide)]

def sameSource : Url :=
  { scheme := "https", host := "api.example", path := "/old" }

def sameDestination : Url :=
  { scheme := "HTTPS", host := "API.Example", port := some 443, path := "/new" }

def crossDestination : Url :=
  { scheme := "https", host := "other.example", path := "/new" }

def mixedHopDefaults : Array Header :=
  #[Header.ofValid "authorization" "default-secret" (by decide),
    Header.ofValid "cOoKiE" "default-cookie" (by decide),
    Header.ofValid "pRoXy-AuThOrIzAtIoN" "default-proxy" (by decide),
    Header.ofValid "User-Agent" "agent" (by decide),
    Header.ofValid "Accept" "application/json" (by decide)]

def mixedHopRequest : Array Header :=
  #[Header.ofValid "x-req" "one" (by decide),
    Header.ofValid "aUtHoRiZaTiOn" "req-secret" (by decide),
    Header.ofValid "COOKIE" "req-cookie" (by decide)]

def lowerHopDefaults : Array Header :=
  #[Header.ofValid "authorization" "low-secret" (by decide),
    Header.ofValid "cookie" "low-cookie" (by decide),
    Header.ofValid "proxy-authorization" "low-proxy" (by decide),
    Header.ofValid "X-Keep" "keep" (by decide)]

def lowerHopRequest : Array Header :=
  #[Header.ofValid "x-req" "one" (by decide)]

def checkClient6 : IO Bool := do
  let mergedSameExpected : Array Header :=
    #[Header.ofValid "Accept" "application/json" (by decide),
      Header.ofValid "Authorization" "req-secret" (by decide),
      Header.ofValid "Cookie" "default-cookie" (by decide),
      Header.ofValid "Proxy-Authorization" "default-proxy" (by decide),
      Header.ofValid "User-Agent" "agent" (by decide),
      Header.ofValid "X-Req" "one" (by decide)]
  let sameHop := HeaderPolicy.headersForHop hopDefaults hopRequest sameSource sameDestination
  let a ← checkEq "CLIENT6: same-origin hop keeps the merged set with credentials"
    mergedSameExpected sameHop

  let crossHop := HeaderPolicy.headersForHop hopDefaults hopRequest sameSource crossDestination
  let b ← checkEq "CLIENT6: cross-origin hop removes Authorization"
    (none : Option String) (headerValue? crossHop "Authorization")
  let c ← checkEq "CLIENT6: cross-origin hop removes Cookie"
    (none : Option String) (headerValue? crossHop "Cookie")
  let d ← checkEq "CLIENT6: cross-origin hop removes Proxy-Authorization"
    (none : Option String) (headerValue? crossHop "Proxy-Authorization")
  let crossExpected : Array Header :=
    #[Header.ofValid "Accept" "application/json" (by decide),
      Header.ofValid "User-Agent" "agent" (by decide),
      Header.ofValid "X-Req" "one" (by decide)]
  let e ← checkEq "CLIENT6: cross-origin hop retains non-credential entries sorted"
    crossExpected crossHop

  let noAuthRequest : Array Header :=
    #[Header.ofValid "X-Req" "one" (by decide)]
  let sameNoAuth :=
    HeaderPolicy.headersForHop hopDefaults noAuthRequest sameSource sameDestination
  let crossNoAuth :=
    HeaderPolicy.headersForHop hopDefaults noAuthRequest sameSource crossDestination
  let f ← checkEq "CLIENT6: without request auth the default Authorization survives same-origin"
    (some "default-secret") (headerValue? sameNoAuth "Authorization")
  let g ← checkEq "CLIENT6: without request auth the default Cookie survives same-origin"
    (some "default-cookie") (headerValue? sameNoAuth "Cookie")
  let h ← checkEq "CLIENT6: without request auth the default Authorization is absent cross-origin"
    (none : Option String) (headerValue? crossNoAuth "Authorization")
  let i ← checkEq "CLIENT6: without request auth the default Cookie is absent cross-origin"
    (none : Option String) (headerValue? crossNoAuth "Cookie")

  let hasCredential (headers : Array Header) : Bool :=
    headers.any HeaderPolicy.isCredentialField
  let relationPairs : Array (String × Url × Url) :=
    #[("host-case/default-port same origin", sameSource, sameDestination),
      ("different host", sameSource,
        { scheme := "https", host := "other.example", path := "/new" }),
      ("http vs https", sameSource,
        { scheme := "http", host := "api.example", path := "/new" }),
      ("explicit port 8443", sameSource,
        { scheme := "https", host := "api.example", port := some 8443, path := "/new" })]
  let mut relationalOk := true
  for (pairLabel, source, destination) in relationPairs do
    let hop := HeaderPolicy.headersForHop hopDefaults hopRequest source destination
    let sameOrigin := Http.Policy.Redirect.sameOrigin source destination
    let ok ← checkTrue
      s!"CLIENT6: credential presence matches sameOrigin for {pairLabel}"
      (hasCredential hop == sameOrigin)
    relationalOk := ok && relationalOk

  let hopProfile : Profile := { defaultHeaders := hopDefaults }
  let hopRequestValue : Request := { url := crossDestination, headers := hopRequest }
  let noSourceHeaders := profileHeaders? (hopProfile.prepareHop hopRequestValue)
  let j ← checkEq "CLIENT6: Profile.prepareHop with no source retains defaults and merges request"
    (some mergedSameExpected) noSourceHeaders
  let crossSourceHeaders :=
    profileHeaders? (hopProfile.prepareHop hopRequestValue (some sameSource))
  let k ← checkEq
    "CLIENT6: Profile.prepareHop with cross-origin source strips credentials from merged set"
    (some crossExpected) crossSourceHeaders

  -- Mixed-case credential-name fixtures (required).
  let mut addedOk := true

  -- 1. Credential predicate positive and negative controls.
  addedOk := (← checkTrue "CLIENT6: isCredentialField accepts mixed-case aUtHoRiZaTiOn"
    (HeaderPolicy.isCredentialField
      (Header.ofValid "aUtHoRiZaTiOn" "req-secret" (by decide)))) && addedOk
  addedOk := (← checkTrue "CLIENT6: isCredentialField accepts mixed-case cOoKiE"
    (HeaderPolicy.isCredentialField
      (Header.ofValid "cOoKiE" "default-cookie" (by decide)))) && addedOk
  addedOk := (← checkTrue "CLIENT6: isCredentialField accepts mixed-case pRoXy-AuThOrIzAtIoN"
    (HeaderPolicy.isCredentialField
      (Header.ofValid "pRoXy-AuThOrIzAtIoN" "default-proxy" (by decide)))) && addedOk
  addedOk := (← checkTrue "CLIENT6: isCredentialField accepts mixed-case COOKIE"
    (HeaderPolicy.isCredentialField
      (Header.ofValid "COOKIE" "req-cookie" (by decide)))) && addedOk
  addedOk := (← checkTrue "CLIENT6: isCredentialField rejects User-Agent"
    (!(HeaderPolicy.isCredentialField
      (Header.ofValid "User-Agent" "agent" (by decide))))) && addedOk
  addedOk := (← checkTrue "CLIENT6: isCredentialField rejects Accept"
    (!(HeaderPolicy.isCredentialField
      (Header.ofValid "Accept" "application/json" (by decide))))) && addedOk

  -- 2. Mixed-case stripCredentials preserves only the non-credential field.
  let mixedStripInput : Array Header :=
    #[Header.ofValid "aUtHoRiZaTiOn" "req-secret" (by decide),
      Header.ofValid "cOoKiE" "default-cookie" (by decide),
      Header.ofValid "pRoXy-AuThOrIzAtIoN" "default-proxy" (by decide),
      Header.ofValid "COOKIE" "req-cookie" (by decide),
      Header.ofValid "X-Keep" "keep" (by decide)]
  let mixedStripExpected : Array Header :=
    #[Header.ofValid "X-Keep" "keep" (by decide)]
  addedOk := (← checkEq
    "CLIENT6: stripCredentials removes mixed-case credential fields and keeps X-Keep"
    mixedStripExpected (HeaderPolicy.stripCredentials mixedStripInput)) && addedOk

  -- 3. Mixed-case same-origin hop retains all credentials with original spellings, sorted.
  let mixedSameExpected : Array Header :=
    #[Header.ofValid "Accept" "application/json" (by decide),
      Header.ofValid "aUtHoRiZaTiOn" "req-secret" (by decide),
      Header.ofValid "COOKIE" "req-cookie" (by decide),
      Header.ofValid "pRoXy-AuThOrIzAtIoN" "default-proxy" (by decide),
      Header.ofValid "User-Agent" "agent" (by decide),
      Header.ofValid "x-req" "one" (by decide)]
  let mixedSame :=
    HeaderPolicy.headersForHop mixedHopDefaults mixedHopRequest sameSource sameDestination
  addedOk := (← checkEq
    "CLIENT6: mixed-case same-origin hop keeps credentials in sorted order"
    mixedSameExpected mixedSame) && addedOk

  -- 4. Mixed-case cross-origin hop strips all credentials and retains non-credential defaults.
  let mixedCrossExpected : Array Header :=
    #[Header.ofValid "Accept" "application/json" (by decide),
      Header.ofValid "User-Agent" "agent" (by decide),
      Header.ofValid "x-req" "one" (by decide)]
  let mixedCross :=
    HeaderPolicy.headersForHop mixedHopDefaults mixedHopRequest sameSource crossDestination
  addedOk := (← checkEq
    "CLIENT6: mixed-case cross-origin hop strips all mixed-case credentials"
    mixedCrossExpected mixedCross) && addedOk
  addedOk := (← checkEq
    "CLIENT6: case-insensitive lookup finds Authorization in mixed same-origin result"
    (some "req-secret") (headerValue? mixedSame "Authorization")) && addedOk
  addedOk := (← checkEq
    "CLIENT6: case-insensitive lookup finds no Authorization in mixed cross-origin result"
    (none : Option String) (headerValue? mixedCross "Authorization")) && addedOk
  addedOk := (← checkEq
    "CLIENT6: case-insensitive lookup finds Cookie in mixed same-origin result"
    (some "req-cookie") (headerValue? mixedSame "Cookie")) && addedOk
  addedOk := (← checkEq
    "CLIENT6: case-insensitive lookup finds no Cookie in mixed cross-origin result"
    (none : Option String) (headerValue? mixedCross "Cookie")) && addedOk
  addedOk := (← checkEq
    "CLIENT6: case-insensitive lookup finds Proxy-Authorization in mixed same-origin result"
    (some "default-proxy") (headerValue? mixedSame "Proxy-Authorization")) && addedOk
  addedOk := (← checkEq
    "CLIENT6: case-insensitive lookup finds no Proxy-Authorization in mixed cross-origin result"
    (none : Option String) (headerValue? mixedCross "Proxy-Authorization")) && addedOk

  -- 5. Lower-case-only default credential fixture.
  let lowerSameExpected : Array Header :=
    #[Header.ofValid "authorization" "low-secret" (by decide),
      Header.ofValid "cookie" "low-cookie" (by decide),
      Header.ofValid "proxy-authorization" "low-proxy" (by decide),
      Header.ofValid "X-Keep" "keep" (by decide),
      Header.ofValid "x-req" "one" (by decide)]
  let lowerSame :=
    HeaderPolicy.headersForHop lowerHopDefaults lowerHopRequest sameSource sameDestination
  addedOk := (← checkEq
    "CLIENT6: lower-case same-origin hop retains all lower-case credentials sorted"
    lowerSameExpected lowerSame) && addedOk
  let lowerCrossExpected : Array Header :=
    #[Header.ofValid "X-Keep" "keep" (by decide),
      Header.ofValid "x-req" "one" (by decide)]
  let lowerCross :=
    HeaderPolicy.headersForHop lowerHopDefaults lowerHopRequest sameSource crossDestination
  addedOk := (← checkEq
    "CLIENT6: lower-case cross-origin hop keeps only non-credential entries"
    lowerCrossExpected lowerCross) && addedOk
  addedOk := (← checkEq
    "CLIENT6: lower-case cross-origin has no authorization field"
    (none : Option String) (headerValue? lowerCross "authorization")) && addedOk
  addedOk := (← checkEq
    "CLIENT6: lower-case cross-origin has no cookie field"
    (none : Option String) (headerValue? lowerCross "cookie")) && addedOk
  addedOk := (← checkEq
    "CLIENT6: lower-case cross-origin has no proxy-authorization field"
    (none : Option String) (headerValue? lowerCross "proxy-authorization")) && addedOk

  -- 6. Relational invariant over both mixed and lower-case fixtures, and mixed prepareHop.
  let extraFixtures : Array (String × Array Header × Array Header) :=
    #[("mixed-case", mixedHopDefaults, mixedHopRequest),
      ("lower-case", lowerHopDefaults, lowerHopRequest)]
  for (fixtureLabel, fixtureDefaults, fixtureRequest) in extraFixtures do
    for (pairLabel, source, destination) in relationPairs do
      let hop := HeaderPolicy.headersForHop fixtureDefaults fixtureRequest source destination
      let sameOrigin := Http.Policy.Redirect.sameOrigin source destination
      addedOk := (← checkTrue
        s!"CLIENT6: {fixtureLabel} credential presence matches sameOrigin for {pairLabel}"
        (hasCredential hop == sameOrigin)) && addedOk

  let mixedProfile : Profile := { defaultHeaders := mixedHopDefaults }
  let mixedRequestValue : Request := { url := crossDestination, headers := mixedHopRequest }
  let mixedNoSource := profileHeaders? (mixedProfile.prepareHop mixedRequestValue)
  addedOk := (← checkEq
    "CLIENT6: mixed Profile.prepareHop with no source returns same-origin mixed merge"
    (some mixedSameExpected) mixedNoSource) && addedOk
  let mixedCrossSource :=
    profileHeaders? (mixedProfile.prepareHop mixedRequestValue (some sameSource))
  addedOk := (← checkEq
    "CLIENT6: mixed Profile.prepareHop with cross-origin source strips mixed credentials"
    (some mixedCrossExpected) mixedCrossSource) && addedOk

  pure (a && b && c && d && e && f && g && h && i && relationalOk && j && k && addedOk)

/-! ## CLIENT7 — Pure destination-bound signer and post-strip invocation -/

def urlA : Url :=
  { scheme := "https", host := "api.example", path := "/a" }

def urlB : Url :=
  { scheme := "https", host := "other.example", path := "/b" }

def signerSuccessFor (origin : Origin) : Signer :=
  { origin := origin
    sign := fun _ =>
      .ok #[Header.ofValid "Authorization" "signed-success" (by decide)] }

def signerCallsAndErrorsFor (origin : Origin) : Signer :=
  { origin := origin
    sign := fun _ => .error "called" }

def signerOnOriginFor (origin : Origin) : Signer :=
  { origin := origin
    sign := fun _ =>
      .ok #[Header.ofValid "Authorization" "signed:old" (by decide),
        Header.ofValid "X-Signed" "yes" (by decide)] }

def signerNoKeyFor (origin : Origin) : Signer :=
  { origin := origin
    sign := fun _ => .error "no key" }

def signerForB (origin : Origin) : Signer :=
  { origin := origin
    sign := fun request =>
      let sawAuth :=
        match Request.header? request "Authorization" with
        | none => Header.ofValid "X-Saw-Auth" "absent" (by decide)
        | some _ => Header.ofValid "X-Saw-Auth" "present" (by decide)
      .ok #[sawAuth, Header.ofValid "Authorization" "signed:B" (by decide)] }

def signerForA (origin : Origin) : Signer :=
  { origin := origin
    sign := fun request =>
      let sawAuth :=
        match Request.header? request "Authorization" with
        | none => Header.ofValid "X-Saw-Auth" "absent" (by decide)
        | some _ => Header.ofValid "X-Saw-Auth" "present" (by decide)
      .ok #[sawAuth, Header.ofValid "Authorization" "signed:A" (by decide)] }

def checkClient7 : IO Bool := do
  let originA? := Origin.ofUrl? urlA
  let originB? := Origin.ofUrl? urlB
  let a ← checkTrue "CLIENT7: originA resolves through Origin.ofUrl?" originA?.isSome
  let b ← checkTrue "CLIENT7: originB resolves through Origin.ofUrl?" originB?.isSome
  match originA?, originB? with
  | some originA, some originB => do
    let requestB : Request := { url := urlB }
    let wrongSuccess := Signer.apply (signerSuccessFor originA) requestB
    let c ← checkEq "CLIENT7: off-origin signer with success headers is refused as wrongOrigin"
      (some (.wrongOrigin originA originB)) (signerError? wrongSuccess)
    let wrongError := Signer.apply (signerCallsAndErrorsFor originA) requestB
    let d ← checkEq "CLIENT7: off-origin signer is refused as wrongOrigin without calling sign"
      (some (.wrongOrigin originA originB)) (signerError? wrongError)

    let ftpRequest : Request :=
      { url := { scheme := "ftp", host := "api.example" } }
    let unresolved := Signer.apply (signerSuccessFor originA) ftpRequest
    let e ← checkEq "CLIENT7: signer refuses a request URL with no canonical origin"
      (some (.unresolvedDestination ftpRequest.url)) (signerError? unresolved)

    let onOriginRequest : Request :=
      { url := urlA
        headers := #[Header.ofValid "Authorization" "old" (by decide),
          Header.ofValid "X-Keep" "1" (by decide)] }
    let signed := Signer.apply (signerOnOriginFor originA) onOriginRequest
    let signedExpected : Array Header :=
      #[Header.ofValid "Authorization" "signed:old" (by decide),
        Header.ofValid "X-Keep" "1" (by decide),
        Header.ofValid "X-Signed" "yes" (by decide)]
    let f ← checkEq "CLIENT7: on-origin signer headers merge deterministically over request headers"
      (some signedExpected) (signerHeaders? signed)

    let refused := Signer.apply (signerNoKeyFor originA) { url := urlA }
    let g ← checkEq "CLIENT7: on-origin signer refusal maps to refused detail"
      (some (.refused "no key")) (signerError? refused)

    let authDefaults : Array Header :=
      #[Header.ofValid "Authorization" "Bearer default" (by decide),
        Header.ofValid "User-Agent" "agent" (by decide)]
    let profileForB : Profile :=
      { defaultHeaders := authDefaults, signer := some (signerForB originB) }
    let requestAtB : Request := { url := urlB }
    let preparedB := profileForB.prepareHop requestAtB (some urlA)
    let headersB := profileHeaders? preparedB
    let h ← checkEq "CLIENT7: cross-origin strip runs before signing, so signer sees no auth"
      (some "absent") (headerInOption? headersB "X-Saw-Auth")
    let i ← checkEq "CLIENT7: signed Authorization is set after cross-origin strip"
      (some "signed:B") (headerInOption? headersB "Authorization")
    let j ← checkEq "CLIENT7: non-credential default survives cross-origin strip before signing"
      (some "agent") (headerInOption? headersB "User-Agent")

    let profileForA : Profile :=
      { defaultHeaders := authDefaults, signer := some (signerForA originA) }
    let requestAtA : Request := { url := urlA }
    let preparedA := profileForA.prepareHop requestAtA (some urlA)
    let headersA := profileHeaders? preparedA
    let k ← checkEq "CLIENT7: same-origin hop keeps auth so signer sees it present"
      (some "present") (headerInOption? headersA "X-Saw-Auth")
    let l ← checkEq "CLIENT7: signer Authorization overrides the default on same-origin hop"
      (some "signed:A") (headerInOption? headersA "Authorization")

    let badAuthProfile : Profile := { auth := some (Auth.bearer "bad\nvalue") }
    let m ← checkEq "CLIENT7: prepareHop maps an auth header error to ProfileError.header"
      (some (.header (.controlInValue "Authorization")))
      (profileError? (badAuthProfile.prepareHop requestAtA))

    let wrongOriginProfile : Profile := { signer := some (signerSuccessFor originA) }
    let n ← checkEq "CLIENT7: prepareHop maps a wrong-origin signer to ProfileError.signer"
      (some (.signer (.wrongOrigin originA originB)))
      (profileError? (wrongOriginProfile.prepareHop requestB))
    pure (a && b && c && d && e && f && g && h && i && j && k && l && m && n)
  | _, _ =>
    pure false

end ClientCoreContract

open ClientCoreContract

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkClient1) && allOk
  allOk := (← checkClient2) && allOk
  allOk := (← checkClient3) && allOk
  allOk := (← checkClient4) && allOk
  allOk := (← checkClient5) && allOk
  allOk := (← checkClient6) && allOk
  allOk := (← checkClient7) && allOk
  if allOk then
    IO.println "client core check: all assertions passed"
  else
    throw (IO.userError "client core check: at least one assertion failed")
