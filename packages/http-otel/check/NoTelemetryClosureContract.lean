/-
  No-telemetry target closure, source audit and manifest contract.

  Actor: the repository check runner resolving the compiler module closures of `NoTelemetry`,
  `HttpOtel` and `Http.Telemetry` with `Lean.importModules`, reading package-local source files
  and `lake-manifest.json`.
  Boundary: the compiler-resolved module environment, package-local source text and the main
  package manifest; no external service, network beyond already materialized packages, or clock
  is reached.

  Rows:
    N1  NoTelemetry closure zero `Otel`/`Otel.*` modules and zero `Otel`/`Otel.Observer`
        constant references; package-local source audit; positive detector control on `HttpOtel`;
        negative control on `Http.Telemetry`; equivalent-exposure search; exact main manifest
        dependency set and pins.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-otel && lake build no-telemetry && lake build http-otel-no-telemetry-closure-contract && lake exe http-otel-no-telemetry-closure-contract'
-/
import Lean
import Lean.Data.Json
import HttpOtel

open Lean

namespace NoTelemetryClosureContract

/-! ## Reporting -/

private def report (label : String) (ok : Bool) (detail : String := "") : IO Bool := do
  if ok then do
    IO.println s!"PASS {label}"
    pure true
  else do
    if detail.isEmpty then
      IO.println s!"FAIL {label}"
    else
      IO.println s!"FAIL {label}: {detail}"
    pure false

private def containsSubstr (haystack needle : String) : Bool :=
  !needle.isEmpty && (haystack.splitOn needle).length > 1

/-! ## Compiler-resolved module and constant detectors -/

private def isOtelModule (moduleName : Name) : Bool :=
  let path := toString moduleName
  path == "Otel" || path.startsWith "Otel."

private def isOtelConstant (constant : Name) : Bool :=
  let path := toString constant
  path == "Otel" || path.startsWith "Otel."

private def dedupNames (names : Array Name) : Array Name :=
  names.foldl (init := #[]) fun kept name =>
    if kept.contains name then kept else kept.push name

private def otelReferences (env : Environment) (info : ConstantInfo) : Array Name :=
  let typeRefs := info.type.getUsedConstants
  let valueRefs := match info.value? (allowOpaque := true) with
    | some value => value.getUsedConstants
    | none => #[]
  let ctorRefs := match info with
    | .inductInfo ind =>
      ind.ctors.foldl (init := #[]) fun acc ctor =>
        match env.find? ctor with
        | some ctorInfo => acc ++ ctorInfo.type.getUsedConstants
        | none => acc
    | _ => #[]
  dedupNames ((typeRefs ++ valueRefs ++ ctorRefs).filter isOtelConstant)

private def declarationsOfModules (env : Environment) (modules : Array Name) :
    Array (Name × ConstantInfo) :=
  (env.constants.toList.filter fun (decl, _) =>
    match env.getModuleIdxFor? decl with
    | some idx =>
      match env.header.moduleNames[idx.toNat]? with
      | some moduleName => modules.contains moduleName
      | none => false
    | none => false).toArray

private def otelConstantOffenders (env : Environment) (modules : Array Name) :
    Array (Name × Array Name) :=
  (declarationsOfModules env modules).filterMap fun (decl, info) =>
    let hits := otelReferences env info
    if hits.isEmpty then none else some (decl, hits)

private def formatOffender (offender : Name × Array Name) : String :=
  let (decl, hits) := offender
  s!"{decl} ({String.intercalate ", " (hits.toList.map toString)})"

private def otelModulesIn (closure : Array Name) : Array Name :=
  closure.filter isOtelModule

/-! ## Source-text detectors -/

private def localModuleSourcePath (moduleName : Name) : Option String :=
  let path := toString moduleName
  if path == "NoTelemetry" then
    some "no-telemetry/NoTelemetry.lean"
  else if path.startsWith "NoTelemetry." then
    let rest := (path.drop "NoTelemetry.".length).toString
    some ("no-telemetry/NoTelemetry/" ++ String.intercalate "/" (rest.splitOn ".") ++ ".lean")
  else if path == "HttpOtel" then
    some "HttpOtel.lean"
  else if path.startsWith "HttpOtel." then
    let rest := (path.drop "HttpOtel.".length).toString
    some ("HttpOtel/" ++ String.intercalate "/" (rest.splitOn ".") ++ ".lean")
  else
    none

private def textualOtelReference (text : String) : Bool :=
  containsSubstr text "import Otel" || containsSubstr text "Otel."

private def textualHttpOtelReference (text : String) : Bool :=
  containsSubstr text "HttpOtel"

private def textualLeaninOtelApiReference (text : String) : Bool :=
  containsSubstr text "leanin-otel-api"

private def sourceOtelHitCount (text : String) : Nat :=
  let lines := text.splitOn "\n"
  let importHits := (lines.filter fun line => containsSubstr line "import Otel").length
  let referenceHits := (lines.filter fun line => containsSubstr line "Otel.").length
  importHits + referenceHits

private def suspiciousImportLine (line : String) : Bool :=
  let trimmed := line.trimAscii.toString
  if !trimmed.startsWith "import " then
    false
  else
    let moduleName := (trimmed.drop "import ".length).toString.trimAscii.toString
    if moduleName == "Http" || moduleName == "Http.Telemetry" ||
       moduleName.startsWith "Http." then
      false
    else
      let lower := moduleName.toLower
      containsSubstr lower "otel" || containsSubstr lower "observer" ||
        containsSubstr lower "telemetry" || containsSubstr lower "w3c" ||
        containsSubstr lower "opentelemetry"

private def suspiciousImportCount (text : String) : Nat :=
  ((text.splitOn "\n").filter suspiciousImportLine).length

private def suspiciousModuleName (moduleName : Name) : Bool :=
  let path := toString moduleName
  if path == "NoTelemetry" || path == "Http" || path == "Http.Telemetry" ||
     path.startsWith "Http." then
    false
  else
    let lower := path.toLower
    containsSubstr lower "otel" || containsSubstr lower "observer" ||
      containsSubstr lower "telemetry" || containsSubstr lower "w3c" ||
      containsSubstr lower "opentelemetry"

private def packageSourceFiles : IO (Array String) := do
  let rootFiles ← System.FilePath.walkDir "HttpOtel"
  let rootFile := "HttpOtel.lean"
  let nested := rootFiles.filterMap fun file =>
    let path := file.toString
    if path.endsWith ".lean" then some path else none
  pure (#[rootFile] ++ nested)

/-! ## Manifest detectors -/

private def fieldStr? (json : Json) (key : String) : Option String :=
  match json.getObjVal? key with
  | .ok value =>
    match value.getStr? with
    | .ok text => some text
    | .error _ => none
  | .error _ => none

private def fieldBool? (json : Json) (key : String) : Option Bool :=
  match json.getObjVal? key with
  | .ok value =>
    match value.getBool? with
    | .ok flag => some flag
    | .error _ => none
  | .error _ => none

private def manifestPackages (text : String) : Except String (List Json) := do
  let root ← Json.parse text
  let packages ← root.getObjValAs? (Array Json) "packages"
  pure packages.toList

private def findPackage (packages : List Json) (name : String) : Option Json :=
  packages.find? fun package => fieldStr? package "name" == some name

private def forbiddenPackageName (name : String) : Bool :=
  let lower := name.toLower
  name == "leanin-otel" || name == "«leanin-otel»" ||
    containsSubstr lower "transport-leanin" ||
    containsSubstr lower "http-server-leanin" ||
    containsSubstr lower "sc_tls" || containsSubstr lower "sc-tls" ||
    containsSubstr lower "otlp" || containsSubstr lower "journald"

/-! ## Run -/

unsafe def run : IO Unit := do
  initSearchPath (← findSysroot)
  let mut ok := true

  let noTelemetryEnv ← importModules #[{ module := `NoTelemetry }] {} (loadExts := false)
  let noTelemetryClosure := noTelemetryEnv.header.moduleNames

  -- N1.1 Closure contains the HTTP telemetry seam, proving a nontrivial closure.
  ok := (← report "N1.1-no-telemetry-closure-contains-http-telemetry"
    (noTelemetryClosure.contains `Http.Telemetry &&
     noTelemetryClosure.contains `Http.Session)
    s!"closure size {noTelemetryClosure.size}, contains Http.Telemetry={noTelemetryClosure.contains `Http.Telemetry}, contains Http.Session={noTelemetryClosure.contains `Http.Session}") && ok

  -- N1.2 Zero Otel modules in the compiler-resolved NoTelemetry closure.
  let noTelemetryOtelModules := otelModulesIn noTelemetryClosure
  ok := (← report "N1.2-no-telemetry-closure-zero-otel-modules"
    noTelemetryOtelModules.isEmpty
    s!"found {noTelemetryOtelModules.size} Otel modules, first {noTelemetryOtelModules[0]?.map toString}") && ok

  -- N1.3 Zero Otel constant references in declarations of closure modules.
  let noTelemetryOffenders := otelConstantOffenders noTelemetryEnv noTelemetryClosure
  ok := (← report "N1.3-no-telemetry-closure-zero-otel-constants"
    noTelemetryOffenders.isEmpty
    s!"found {noTelemetryOffenders.size} offending declarations: {String.intercalate "; " (noTelemetryOffenders.toList.take 5 |>.map formatOffender)}") && ok

  -- N1.4 Package-local source audit for the closure.
  let localModules := noTelemetryClosure.filter fun moduleName =>
    let path := toString moduleName
    path == "NoTelemetry" || path.startsWith "NoTelemetry." ||
      path == "HttpOtel" || path.startsWith "HttpOtel."
  let localPaths := (localModules.filterMap localModuleSourcePath).toList
  ok := (← report "N1.4-source-audit-target-source-present"
    (localPaths.contains "no-telemetry/NoTelemetry.lean")
    s!"package-local closure modules {reprStr (localModules.toList.map toString)}") && ok
  for path in localPaths do
    let text? ← try pure (some (← IO.FS.readFile path)) catch _ => pure none
    match text? with
    | none =>
      ok := (← report s!"N1.4-source-audit-{path}" false "the source file could not be read") && ok
    | some text =>
      let clean := !textualOtelReference text && !textualHttpOtelReference text &&
        !textualLeaninOtelApiReference text
      let refHit := containsSubstr text "Otel."
      let detail := s!"import Otel={textualOtelReference text}, Otel.={refHit}, HttpOtel={textualHttpOtelReference text}, leanin-otel-api={textualLeaninOtelApiReference text}"
      ok := (← report s!"N1.4-source-audit-{path}" clean detail) && ok

  -- N1.5 Source detector positive and negative controls.
  let httpOtelSourceFiles ← packageSourceFiles
  let mut httpOtelSourceHits := 0
  for path in httpOtelSourceFiles do
    let text ← IO.FS.readFile path
    httpOtelSourceHits := httpOtelSourceHits + sourceOtelHitCount text
  ok := (← report "N1.5-source-detector-positive-control" (httpOtelSourceHits > 0)
    s!"HttpOtel sources matched {httpOtelSourceHits} Otel lines") && ok
  let noTelemetrySource ← IO.FS.readFile "no-telemetry/NoTelemetry.lean"
  ok := (← report "N1.5-source-detector-negative-control"
    (sourceOtelHitCount noTelemetrySource == 0)
    s!"NoTelemetry source matched {sourceOtelHitCount noTelemetrySource} Otel lines") && ok

  -- N1.6 Equivalent-exposure module search, with positive control on HttpOtel closure.
  let suspiciousNoTelemetryModules := noTelemetryClosure.filter suspiciousModuleName
  ok := (← report "N1.6-equivalent-exposure-closure-search"
    suspiciousNoTelemetryModules.isEmpty
    s!"found {suspiciousNoTelemetryModules.size} suspicious modules, first {suspiciousNoTelemetryModules[0]?.map toString}") && ok

  let httpOtelEnv ← importModules #[{ module := `HttpOtel }] {} (loadExts := false)
  let httpOtelClosure := httpOtelEnv.header.moduleNames
  let suspiciousHttpOtelModules := httpOtelClosure.filter suspiciousModuleName
  ok := (← report "N1.6-equivalent-exposure-positive-control"
    (suspiciousHttpOtelModules.size > 0)
    s!"expected HttpOtel closure to expose an Otel/observer module, found none among {httpOtelClosure.size} modules") && ok

  -- N1.7 Equivalent-exposure source import search, with positive control on HttpOtel sources.
  let mut suspiciousNoTelemetryImports := 0
  for path in localPaths do
    let text ← IO.FS.readFile path
    suspiciousNoTelemetryImports := suspiciousNoTelemetryImports + suspiciousImportCount text
  ok := (← report "N1.7-equivalent-exposure-source-import-search"
    (suspiciousNoTelemetryImports == 0)
    s!"found {suspiciousNoTelemetryImports} suspicious import lines in the closure sources") && ok
  let mut suspiciousHttpOtelImports := 0
  for path in httpOtelSourceFiles do
    let text ← IO.FS.readFile path
    suspiciousHttpOtelImports := suspiciousHttpOtelImports + suspiciousImportCount text
  ok := (← report "N1.7-equivalent-exposure-source-positive-control"
    (suspiciousHttpOtelImports > 0)
    s!"expected Otel import lines in HttpOtel sources, found {suspiciousHttpOtelImports}") && ok

  -- N1.8 Positive detector control on the HttpOtel module closure.
  let httpOtelOtelModules := otelModulesIn httpOtelClosure
  ok := (← report "N1.8-module-detector-positive-control"
    (!httpOtelOtelModules.isEmpty && httpOtelOtelModules.contains `Otel.Observer)
    s!"Otel modules in HttpOtel closure: {reprStr (httpOtelOtelModules.toList.map toString |>.take 10)}") && ok
  let httpOtelOffenders := otelConstantOffenders httpOtelEnv httpOtelClosure
  let observerDeclarationFound := httpOtelOffenders.any fun (decl, hits) =>
    decl == `HttpOtel.extractSpanContext &&
      hits.any fun constant =>
        let path := toString constant
        path == "Otel.Observer" || path.startsWith "Otel.Observer."
  ok := (← report "N1.8-constant-detector-positive-control"
    observerDeclarationFound
    s!"HttpOtel.extractSpanContext Otel.Observer reference not detected among {httpOtelOffenders.size} offenders") && ok

  -- N1.9 Negative detector control on Http.Telemetry closure.
  let httpTelemetryEnv ← importModules #[{ module := `Http.Telemetry }] {} (loadExts := false)
  let httpTelemetryClosure := httpTelemetryEnv.header.moduleNames
  let httpTelemetryOtelModules := otelModulesIn httpTelemetryClosure
  let httpTelemetryOffenders := otelConstantOffenders httpTelemetryEnv httpTelemetryClosure
  ok := (← report "N1.9-negative-control-http-telemetry-closure"
    (httpTelemetryOtelModules.isEmpty && httpTelemetryOffenders.isEmpty)
    s!"Otel modules {reprStr (httpTelemetryOtelModules.toList.map toString)}, offenders {httpTelemetryOffenders.size}") && ok

  -- N1.10 Manifest package names exactly http, leanin-otel-api, leanin, leanin-core.
  let manifestText ← IO.FS.readFile "lake-manifest.json"
  match manifestPackages manifestText with
  | .error detail =>
    ok := (← report "N1.10-manifest-package-names" false
      s!"manifest parse failed: {detail}") && ok
  | .ok packages =>
    let names := packages.filterMap fun package => fieldStr? package "name"
    let expectedNames : List String := ["http", "«leanin-core»", "«leanin-otel-api»", "leanin"]
    let exactNames := names.length == expectedNames.length &&
      expectedNames.all fun name => names.contains name
    ok := (← report "N1.10-manifest-package-names" exactNames
      s!"expected {reprStr expectedNames}, got {reprStr names}") && ok

    -- N1.11 leanin-otel-api pin.
    match findPackage packages "«leanin-otel-api»" with
    | none =>
      ok := (← report "N1.11-manifest-leanin-otel-api-pin" false
        "«leanin-otel-api» entry is absent") && ok
    | some package =>
      let rev := fieldStr? package "rev"
      let inputRev := fieldStr? package "inputRev"
      let subDir := fieldStr? package "subDir"
      let url := fieldStr? package "url"
      let apiOk :=
        rev == some "ab218332e098a0f46114dfd5bcd783a08ae2922d" &&
        inputRev == some "v0.4.0" &&
        subDir == some "packages/api" &&
        url == some "https://github.com/scidonia/leanin-otel.git"
      let detail := s!"rev={rev}, inputRev={inputRev}, subDir={subDir}, url={url}"
      ok := (← report "N1.11-manifest-leanin-otel-api-pin" apiOk detail) && ok

    -- N1.12 leanin pin.
    match findPackage packages "leanin" with
    | none =>
      ok := (← report "N1.12-manifest-leanin-pin" false "leanin entry is absent") && ok
    | some package =>
      let rev := fieldStr? package "rev"
      let inputRev := fieldStr? package "inputRev"
      let url := fieldStr? package "url"
      let leaninOk :=
        rev == some "02b5feb520ee03e2a33eef7cb38591c84be6e70a" &&
        inputRev == some "v0.36.0" &&
        url == some "https://github.com/scidonia/leanin"
      let detail := s!"rev={rev}, inputRev={inputRev}, url={url}"
      ok := (← report "N1.12-manifest-leanin-pin" leaninOk detail) && ok

    -- N1.13 inherited leanin-core and path http entries.
    let coreOk := match findPackage packages "«leanin-core»" with
      | some package =>
        fieldBool? package "inherited" == some true &&
        fieldStr? package "dir" == some ".lake/packages/leanin/leanin-core"
      | none => false
    let httpOk := match findPackage packages "http" with
      | some package =>
        fieldBool? package "inherited" == some false &&
        fieldStr? package "type" == some "path" &&
        fieldStr? package "dir" == some "../.."
      | none => false
    ok := (← report "N1.13-manifest-inherited-and-path-entries" (coreOk && httpOk)
      s!"leanin-core inherited/path ok={coreOk}, http path ok={httpOk}") && ok

    -- N1.14 No forbidden transport/server/TLS/SDK/OTLP/journald package entries.
    let forbiddenEntries := packages.filter fun package =>
      match fieldStr? package "name" with
      | some name => forbiddenPackageName name
      | none => true
    let forbiddenNames := forbiddenEntries.map fun package => fieldStr? package "name"
    ok := (← report "N1.14-manifest-forbidden-packages-absent"
      forbiddenEntries.isEmpty
      s!"found {forbiddenEntries.length} forbidden entries: {reprStr forbiddenNames}") && ok

  -- N1.15 Lakefile require lines agree with the manifest pins.
  let lakefileText ← IO.FS.readFile "lakefile.lean"
  let requireLines := ((lakefileText.splitOn "\n").map fun line => line.trimAscii.toString).filter fun line =>
    line.startsWith "require "
  let requireOk := requireLines.length == 3 &&
    requireLines.any fun line =>
      line.startsWith "require http from \"../..\"" &&
    requireLines.any fun line =>
      line.startsWith
        "require «leanin-otel-api» from git \"https://github.com/scidonia/leanin-otel.git\"@\"v0.4.0\" / \"packages/api\"" &&
    requireLines.any fun line =>
      line.startsWith "require leanin from git \"https://github.com/scidonia/leanin\"@\"v0.36.0\""
  ok := (← report "N1.15-lakefile-require-agreement" requireOk
    s!"require lines: {reprStr requireLines}") && ok

  if ok then
    IO.println "http-otel no-telemetry closure contract: all assertions passed"
  else
    throw (IO.userError "http-otel no-telemetry closure contract: at least one assertion failed")

end NoTelemetryClosureContract

unsafe def main : IO Unit :=
  NoTelemetryClosureContract.run
