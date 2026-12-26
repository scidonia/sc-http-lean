/-
  Check: the pure client protocol policy across `Http.Protocol` and
  `Http.Client.DestinationConfig`.

  Actor: a pure consumer holding `Http.Protocol` values (preference, security, capabilities) and
  an `Http.Client.DestinationConfig` value.

  Boundary: public `Http.Protocol.Preference.isAutomatic`,
  `Http.Protocol.Preference.requestsHttp3`, `Http.Protocol.automaticAlpn`,
  `Http.Protocol.decide`, `Http.Client.DestinationConfig.requestsHttp3`, and
  `Http.Client.DestinationConfig.protocolPlan`. No socket, clock, peer, runtime effect, or model
  is used; all inputs are pure structured values.

  Given: every preference in `[.negotiate, .http1, .http2, .http3]`, every security in
  `[.tls, .cleartext]`, all 16 combinations of the four boolean `Http.Protocol.Capabilities`
  fields, and default and explicit HTTP/3 `DestinationConfig` values derived from a canonical
  `https` `Url`.

  When: evaluate the policy classification functions, the automatic ALPN offer, and the pure
  `decide` and `protocolPlan` decisions over every named input combination.

  Then:
    - PP1: `isAutomatic` is true only for `.negotiate`; `requestsHttp3` is true only for `.http3`,
      over all four preferences.
    - PP2: `automaticAlpn` returns `["h2", "http/1.1"]` when `h2OverTls` is carried,
      `["http/1.1"]` when only `http1` is carried, and `#[]` when neither is carried, and never
      contains `"h3"`, over all 16 capability combinations.
    - PP3: for every capability combination and both securities, a `.negotiate` decision selects
      HTTP/1.1 or HTTP/2, never selects `.http3`, never carries `"h3"` in ALPN and never falls
      back to `.http3`; a TLS plan's ALPN equals `automaticAlpn caps`, a cleartext plan carries no
      ALPN offer, and every existing H2/H1/h2c/cleartext plan and refusal is preserved.
    - PP4: for every capability combination and both securities, explicit `.http3` returns the
      typed `.error (.reserved .http3)`, while the paired `.http1` control is accepted where
      `http1` is carried and no plan or fallback selects `.http3`.
    - PP5: for every preference in `[.negotiate, .http1, .http2, .http3]`, a
      `DestinationConfig` carries that preference and `requestsHttp3` is `false` for
      `.negotiate`/`.http1`/`.http2` and `true` only for `.http3`; `protocolPlan` under adapter
      capabilities is h3-free for every preference, while `.http3` still returns
      `.error (.reserved .http3)`.
    - PP6: for every preference, security, and capability combination, no successful `decide`
      result selects `.http3` or carries a `.http3` fallback; an explicit `.http2` plan carries no
      fallback; explicit `.http3` never returns `.ok`.

  Each row prints one `PASS <id>: <summary>` or `FAIL <id>: <details>` line; any failed assertion
  makes the process exit nonzero.

  Run from the repository root through the flake:
    nix develop "path:$PWD" -c bash -c \
      'lake build && lake env lean --run packages/transport-std/check/ProtocolPolicyContract.lean'
-/
import Http.Protocol
import Http.Client
import Http.Client.Config

open Http
open Http.Protocol

namespace ProtocolPolicyCheck

/-! ## Reporting -/

/-- The failed assertions recorded for the row in progress. -/
abbrev Failures := IO.Ref (Array String)

def singleLine (text : String) : String :=
  String.intercalate " | " (text.splitOn "\n")

def fail (failures : Failures) (label detail : String) : IO Unit :=
  failures.modify fun recorded => recorded.push s!"{label}: {detail}"

def checkTrue (failures : Failures) (label : String) (condition : Bool) : IO Bool :=
  if condition then
    pure true
  else do
    fail failures label "the condition was false"
    pure false

def checkEq {α : Type} (failures : Failures) (label : String)
    (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then
    pure true
  else do
    fail failures label s!"expected {repr expected}, got {repr actual}"
    pure false

def checkPlanEq (failures : Failures) (label : String)
    (expected actual : Except Http.Protocol.Refusal Http.Protocol.Plan) : IO Bool :=
  match expected, actual with
  | .ok expectedPlan, .ok actualPlan =>
      checkEq failures label expectedPlan actualPlan
  | .error expectedRefusal, .error actualRefusal =>
      checkEq failures label expectedRefusal actualRefusal
  | _, _ => do
      fail failures label s!"expected {repr expected}, got {repr actual}"
      pure false

/-- Run one row and print exactly one line for it. -/
def runRow (id summary : String) (body : Failures → IO Bool) : IO Bool := do
  let failures ← IO.mkRef (#[] : Array String)
  let ok ←
    try
      body failures
    catch error => do
      fail failures "the row completes" (singleLine (toString error))
      pure false
  let recorded ← failures.get
  if ok && recorded.isEmpty then do
    IO.println s!"PASS {id}: {summary}"
    pure true
  else do
    let detail :=
      if recorded.isEmpty then "the row reported a failure"
      else singleLine (String.intercalate "; " recorded.toList)
    IO.println s!"FAIL {id}: {detail}"
    pure false

/-! ## Shared value shapes and independent expectations -/

def allPreferences : Array Http.Protocol.Preference :=
  #[.negotiate, .http1, .http2, .http3]

def allSecurities : Array Http.Protocol.Security :=
  #[.tls, .cleartext]

def mkCaps (http1 h2OverTls h2cUpgrade h2cPriorKnowledge : Bool) :
    Http.Protocol.Capabilities :=
  { http1 := http1, h2OverTls := h2OverTls, h2cUpgrade := h2cUpgrade,
    h2cPriorKnowledge := h2cPriorKnowledge }

/-- All 16 combinations of the four boolean capability fields. -/
def allCapabilities : Array Http.Protocol.Capabilities := Id.run do
  let mut collected : Array Http.Protocol.Capabilities := #[]
  for http1 in [false, true] do
    for h2OverTls in [false, true] do
      for h2cUpgrade in [false, true] do
        for h2cPriorKnowledge in [false, true] do
          collected := collected.push (mkCaps http1 h2OverTls h2cUpgrade h2cPriorKnowledge)
  return collected

/-- Every capability combination paired with both securities. -/
def allCapabilitySecurities : Array (Http.Protocol.Capabilities × Http.Protocol.Security) :=
  Id.run do
    let mut collected : Array (Http.Protocol.Capabilities × Http.Protocol.Security) := #[]
    for caps in allCapabilities do
      for security in allSecurities do
        collected := collected.push (caps, security)
    return collected

/-- The expected automatic ALPN offer as an independent literal from the capability flags. -/
def expectedAutomaticAlpn (caps : Http.Protocol.Capabilities) : Array String :=
  if caps.h2OverTls then
    #["h2", "http/1.1"]
  else if caps.http1 then
    #["http/1.1"]
  else
    #[]

/-- The expected `.negotiate` decision as an independent reference from the capability flags. -/
def expectedNegotiate (security : Http.Protocol.Security)
    (caps : Http.Protocol.Capabilities) : Except Http.Protocol.Refusal Http.Protocol.Plan :=
  match security with
  | .tls =>
      if caps.h2OverTls then
        .ok { selected := .http2, security := .tls
              alpn := expectedAutomaticAlpn caps, fallback := some .http1 }
      else if caps.http1 then
        .ok { selected := .http1, security := .tls, alpn := expectedAutomaticAlpn caps }
      else
        .error (.unsupported .negotiate .tls)
  | .cleartext =>
      if caps.h2cUpgrade then
        .ok { selected := .http2, security := .cleartext
              cleartextH2 := some .upgrade, fallback := some .http1 }
      else if caps.h2cPriorKnowledge then
        .ok { selected := .http2, security := .cleartext
              cleartextH2 := some .priorKnowledge }
      else if caps.http1 then
        .ok { selected := .http1, security := .cleartext }
      else
        .error (.unsupported .negotiate .cleartext)

def alpnMentionsHttp3 (alpn : Array String) : Bool :=
  alpn.any fun protocol => protocol == "h3"

def planMentionsHttp3 (plan : Http.Protocol.Plan) : Bool :=
  plan.selected == .http3 || plan.fallback == some .http3 || alpnMentionsHttp3 plan.alpn

def urlOf (scheme host path : String) : Url :=
  { scheme, host, path }

/-! ## PP1: preference classification -/

def checkPP1 (failures : Failures) : IO Bool := do
  let results : Array Bool ← allPreferences.mapM fun preference => do
    let expectedAutomatic := preference == .negotiate
    let expectedHttp3 := preference == .http3
    let automaticOk ← checkEq failures s!"PP1 isAutomatic {repr preference}"
      expectedAutomatic (Http.Protocol.Preference.isAutomatic preference)
    let http3Ok ← checkEq failures s!"PP1 requestsHttp3 {repr preference}"
      expectedHttp3 (Http.Protocol.Preference.requestsHttp3 preference)
    pure (automaticOk && http3Ok)
  pure (results.all fun result => result)

/-! ## PP2: automatic ALPN offers -/

def checkPP2 (failures : Failures) : IO Bool := do
  let results : Array Bool ← allCapabilities.mapM fun caps => do
    let expected := expectedAutomaticAlpn caps
    let actual := Http.Protocol.automaticAlpn caps
    let offerOk ← checkEq failures s!"PP2 automaticAlpn {repr caps}" expected actual
    let noHttp3Ok ← checkTrue failures s!"PP2 automaticAlpn excludes h3 {repr caps}"
      (!alpnMentionsHttp3 actual)
    pure (offerOk && noHttp3Ok)
  pure (results.all fun result => result)

/-! ## PP3: automatic negotiation plans -/

def checkPP3 (failures : Failures) : IO Bool := do
  let results : Array Bool ← allCapabilitySecurities.mapM fun (caps, security) => do
    let expectations := expectedNegotiate security caps
    let actual := Http.Protocol.decide .negotiate security caps
    let planOk ← checkPlanEq failures s!"PP3 negotiate {repr security} {repr caps}"
      expectations actual
    match actual with
    | .ok plan =>
        let noHttp3Ok ← checkTrue failures
          s!"PP3 negotiate excludes http3 {repr security} {repr caps}"
          (!planMentionsHttp3 plan)
        let alpnOk ←
          if security == .tls then
            checkEq failures s!"PP3 tls alpn is automaticAlpn {repr caps}"
              (Http.Protocol.automaticAlpn caps) plan.alpn
          else
            checkEq failures s!"PP3 cleartext carries no alpn {repr caps}"
              (#[] : Array String) plan.alpn
        pure (planOk && noHttp3Ok && alpnOk)
    | .error _ =>
        pure planOk
  pure (results.all fun result => result)

/-! ## PP4: explicit HTTP/3 refusal and paired HTTP/1.1 control -/

def controlCaps : Http.Protocol.Capabilities :=
  mkCaps true true true true

def checkPP4 (failures : Failures) : IO Bool := do
  let http3Results : Array Bool ← allCapabilitySecurities.mapM fun (caps, security) => do
    let refused := Http.Protocol.decide .http3 security caps
    let refusalOk ← checkPlanEq failures s!"PP4 http3 refused {repr security} {repr caps}"
      (.error (.reserved .http3)) refused
    let http1Ok ←
      if caps.http1 then
        let expected : Http.Protocol.Plan :=
          { selected := .http1, security := security,
            alpn := if security == .tls then #["http/1.1"] else #[] }
        let accepted ← checkPlanEq failures
          s!"PP4 http1 paired control {repr security} {repr caps}"
          (.ok expected) (Http.Protocol.decide .http1 security caps)
        let noHttp3Ok ← checkTrue failures
          s!"PP4 http1 plan excludes http3 {repr security} {repr caps}"
          (!planMentionsHttp3 expected)
        pure (accepted && noHttp3Ok)
      else
        checkPlanEq failures s!"PP4 http1 unsupported without http1 {repr security} {repr caps}"
          (.error (.unsupported .http1 security)) (Http.Protocol.decide .http1 security caps)
    pure (refusalOk && http1Ok)
  let controlResults : Array Bool ← allSecurities.mapM fun security => do
    let expected : Http.Protocol.Plan :=
      { selected := .http1, security := security,
        alpn := if security == .tls then #["http/1.1"] else #[] }
    let accepted ← checkPlanEq failures s!"PP4 http1 control accepted {repr security}"
      (.ok expected) (Http.Protocol.decide .http1 security controlCaps)
    let noHttp3Ok ← checkTrue failures s!"PP4 control plan excludes http3 {repr security}"
      (!planMentionsHttp3 expected)
    pure (accepted && noHttp3Ok)
  pure ((http3Results ++ controlResults).all fun result => result)

/-! ## PP5: DestinationConfig opt-in projection -/

def checkPP5 (failures : Failures) : IO Bool := do
  let adapterCaps := mkCaps true true false false
  match Http.Client.DestinationConfig.ofUrl? (urlOf "https" "example.test" "/") with
  | none =>
      fail failures "PP5 default destination" "https URL produced no canonical destination"
      pure false
  | some defaultDestination => do
      let defaultProtocolOk ← checkEq failures "PP5 default destination protocol"
        Http.Protocol.Preference.negotiate defaultDestination.protocol
      let preferenceResults : Array Bool ← allPreferences.mapM fun preference => do
        let destination : Http.Client.DestinationConfig :=
          { defaultDestination with protocol := preference }
        let expectedRequests := preference == .http3
        let requestsOk ← checkEq failures
          s!"PP5 destination requestsHttp3 {repr preference}" expectedRequests
          (Http.Client.DestinationConfig.requestsHttp3 destination)
        match destination.protocolPlan adapterCaps with
        | .ok plan =>
            let noHttp3Ok ← checkTrue failures
              s!"PP5 destination plan excludes http3 {repr preference}"
              (!planMentionsHttp3 plan)
            let http3NotOk ←
              if preference == .http3 then
                checkTrue failures s!"PP5 http3 destination plan is refused" false
              else
                pure true
            let defaultPlanOk ←
              if preference == .negotiate then
                let selectedOk ← checkEq failures "PP5 default plan selects http2"
                  Http.Protocol.Selected.http2 plan.selected
                let fallbackOk ← checkEq failures "PP5 default plan fallback http1"
                  (some Http.Protocol.Selected.http1) plan.fallback
                let alpnOk ← checkEq failures "PP5 default plan alpn"
                  (#["h2", "http/1.1"] : Array String) plan.alpn
                pure (selectedOk && fallbackOk && alpnOk)
              else
                pure true
            pure (requestsOk && noHttp3Ok && http3NotOk && defaultPlanOk)
        | .error refusal =>
            if preference == .http3 then
              let refusalOk ← checkEq failures
                "PP5 http3 destination protocolPlan refusal"
                (Http.Protocol.Refusal.reserved .http3) refusal
              pure (requestsOk && refusalOk)
            else do
              fail failures s!"PP5 protocolPlan {repr preference}"
                s!"expected an accepted h3-free plan, got refusal {repr refusal}"
              pure false
      pure (defaultProtocolOk && preferenceResults.all fun result => result)

/-! ## PP6: no silent replacement or upgrade -/

def checkPP6 (failures : Failures) : IO Bool := do
  let inputs : Array (Http.Protocol.Preference × Http.Protocol.Security ×
      Http.Protocol.Capabilities) := Id.run do
    let mut collected : Array (Http.Protocol.Preference × Http.Protocol.Security ×
        Http.Protocol.Capabilities) := #[]
    for preference in allPreferences do
      for security in allSecurities do
        for caps in allCapabilities do
          collected := collected.push (preference, security, caps)
    return collected
  let results : Array Bool ← inputs.mapM fun (preference, security, caps) => do
    let actual := Http.Protocol.decide preference security caps
    match actual with
    | .ok plan =>
        let selectedOk ← checkTrue failures
          s!"PP6 ok selected excludes http3 {repr preference} {repr security} {repr caps}"
          (plan.selected != .http3)
        let fallbackOk ← checkTrue failures
          s!"PP6 ok fallback excludes http3 {repr preference} {repr security} {repr caps}"
          (plan.fallback != some .http3)
        let http2FallbackOk ←
          if preference == .http2 then
            checkEq failures
              s!"PP6 http2 plan has no fallback {repr security} {repr caps}"
              (none : Option Http.Protocol.Selected) plan.fallback
          else
            pure true
        let http3NotOk ←
          if preference == .http3 then
            checkTrue failures
              s!"PP6 http3 never ok {repr security} {repr caps}" false
          else
            pure true
        pure (selectedOk && fallbackOk && http2FallbackOk && http3NotOk)
    | .error _ =>
        if preference == .http3 then
          pure true
        else
          pure true
  pure (results.all fun result => result)

end ProtocolPolicyCheck

open ProtocolPolicyCheck

def main : IO Unit := do
  let pp1 ← runRow "PP1"
    "isAutomatic is true only for negotiate and requestsHttp3 only for http3 over all preferences"
    checkPP1
  let pp2 ← runRow "PP2"
    "automaticAlpn exact offers over all 16 capability combinations and never contains h3"
    checkPP2
  let pp3 ← runRow "PP3"
    "negotiate plans preserve H2/H1/h2c/cleartext expectations, carry automaticAlpn over TLS, and never select, offer, or fall back to http3"
    checkPP3
  let pp4 ← runRow "PP4"
    "explicit http3 is refused as reserved over all capabilities and securities with accepted http1 controls and no http3 plan or fallback"
    checkPP4
  let pp5 ← runRow "PP5"
    "DestinationConfig.requestsHttp3 is false for negotiate/http1/http2 and true only for http3, every protocolPlan excludes http3, and explicit http3 stays reserved"
    checkPP5
  let pp6 ← runRow "PP6"
    "no successful decide selects or falls back to http3, explicit http2 has no fallback, and http3 never succeeds"
    checkPP6
  let allOk := [pp1, pp2, pp3, pp4, pp5, pp6].all fun row => row
  if allOk then
    pure ()
  else
    IO.Process.exit 1
