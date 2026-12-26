/-
  Compiler-resolved import-closure check for the `Http` package and the `Http.H3` family.

  The library's modules are exactly the root `Http` and every `.lean` file under `Http/`,
  which is how the Lake `submodules` glob discovers them. This check enumerates that tree,
  resolves every module with `Lean.importModules`, and reads the resulting environment's
  module names: that list is the compiler's transitive closure, not a textual import scan.
  The closure must contain every requested module, including `Http.H3` and its slice-1
  submodules, and none of `LeanIn` or `Std.Async`.

  The forbidden-module detector is first applied to known-positive names and to the H3 codec
  module, so an absence reported below is an absence observed by a detector that is shown to
  fire.

  The check also performs a compiler-resolved purity scan over every declaration whose
  declaring module is `Http.H3` or a `Http.H3.*` submodule. A declaration is an offender when
  its declared type, value, or constructor field types reference an effectful or driver
  constant: `IO`, `BaseIO`, `EIO`, `ST`, `Task`, `Std.Mutex`/`Std.Sync.Mutex`,
  `Std.Condvar`/`Std.Sync.Condvar`, `Std.Async`, `LeanIn`, or `QuicDriver`, matched by exact
  name or name prefix. The purity detector is likewise shown to fire on `Http.Session` and on
  `Http.H2Driver` declarations; the `Http.H2` family is a clean negative control, and the
  `Http.H3` family is asserted clean.

  `Http.Protocol.decide .http3` is observed directly as a value: it must refuse with the
  reserved preference, paired with an accepted HTTP/1.1 control that the reserved refusal
  detector classifies as non-refused.

  Run from the repository root after the library is built:
    nix develop "path:$PWD" -c lake env lean --run tests/h3/ImportClosureCheck.lean
-/
import Lean
import Http.Protocol

open Lean

namespace H3ImportClosure

private def pass (label : String) : IO Unit :=
  IO.println s!"PASS {label}"

private def fail (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

/-- Every module the Lake `submodules Http` glob discovers, plus the root `Http`. -/
private def httpModuleNames : IO (Array Name) := do
  let files ← System.FilePath.walkDir "Http"
  let names := files.filterMap fun file =>
    let path := file.toString
    if path.endsWith ".lean" then
      let stem := (path.dropEnd 5).toString
      some (String.intercalate "." (stem.splitOn "/")).toName
    else
      none
  if names.isEmpty then
    throw (IO.userError "no Lean modules were found under Http/")
  return names.push `Http

/-- The forbidden runtimes, as a module name or one of its submodules. -/
private def forbidden (module : Name) : Bool :=
  let path := toString module
  path == "LeanIn" || path.startsWith "LeanIn."
    || path == "Std.Async" || path.startsWith "Std.Async."

/-- The effectful runtime and driver families a pure module's declarations must not reference. -/
private def effectfulFamilies : List String :=
  [ "IO", "BaseIO", "EIO", "ST", "Task"
  , "Std.Mutex", "Std.Sync.Mutex"
  , "Std.Condvar", "Std.Sync.Condvar"
  , "Std.Async", "LeanIn", "QuicDriver" ]

/-- True when a constant belongs to one of the effectful families, by exact name or prefix. -/
private def effectful (constant : Name) : Bool :=
  let path := toString constant
  effectfulFamilies.any fun family =>
    path == family || path.startsWith (family ++ ".")

/-- True when a module is `family` itself or a submodule of it. -/
private def inModuleFamily (family : String) (moduleName : Name) : Bool :=
  let path := toString moduleName
  path == family || path.startsWith (family ++ ".")

private def dedupNames (names : Array Name) : Array Name :=
  names.foldl (init := #[]) fun kept name =>
    if kept.contains name then kept else kept.push name

/-- The effectful constants a declaration's declared type, value, or constructor field types
mention. -/
private def effectfulReferences (env : Environment) (info : ConstantInfo) : Array Name :=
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
  dedupNames ((typeRefs ++ valueRefs ++ ctorRefs).filter effectful)

/-- Every declaration in the environment declared by a module of `family`. -/
private def declarationsOfFamily (env : Environment) (family : String) :
    Array (Name × ConstantInfo) :=
  (env.constants.toList.filter fun (decl, _) =>
    match env.getModuleIdxFor? decl with
    | some idx =>
      match env.header.moduleNames[idx.toNat]? with
      | some moduleName => inModuleFamily family moduleName
      | none => false
    | none => false).toArray

/-- Declarations whose declared surface references an effectful constant, paired with the
matched constants. -/
private def purityOffenders (env : Environment) (declarations : Array (Name × ConstantInfo)) :
    Array (Name × Array Name) :=
  declarations.filterMap fun (decl, info) =>
    let hits := effectfulReferences env info
    if hits.isEmpty then none else some (decl, hits)

private def formatOffender (offender : Name × Array Name) : String :=
  let (decl, hits) := offender
  s!"{decl} ({String.intercalate ", " (hits.toList.map toString)})"

/-- Whether the value is the reserved `.http3` refusal. -/
private def isReservedHttp3 (result : Except Http.Protocol.Refusal Http.Protocol.Plan) : Bool :=
  match result with
  | .error (.reserved .http3) => true
  | _ => false

/-- Equality on `Except` values by comparing their `BEq`-equipped components. -/
private def exceptEq {ε α : Type} [BEq ε] [BEq α] :
    Except ε α → Except ε α → Bool
  | .ok a, .ok b => a == b
  | .error a, .error b => a == b
  | _, _ => false

unsafe def run : IO Unit := do
  initSearchPath (← findSysroot)
  let modules ← httpModuleNames
  let imports := modules.map fun module => ({ module := module } : Import)
  let env ← importModules imports {} (loadExts := false)
  let closure := env.header.moduleNames
  let mut ok := true
  -- Forbidden-module detector controls.
  if forbidden `LeanIn.Net.Tcp && forbidden `Std.Async && !forbidden `Http.H3.Frame
      && !forbidden `Http.H2.Codec then
    pass "the forbidden-module detector fires on LeanIn.Net.Tcp and Std.Async and not on Http.H3.Frame"
  else do
    fail "the forbidden-module detector fires on LeanIn.Net.Tcp and Std.Async and not on Http.H3.Frame"
      "the detector did not classify its controls as expected"
    ok := false
  -- Module discovery includes the H3 family and the existing library.
  let required : Array Name := #[
    `Http.H3, `Http.H3.VarInt, `Http.H3.Error, `Http.H3.Settings,
    `Http.H3.Frame, `Http.H3.Field,
    `Http.H2.Codec, `Http.H2.Codec.Hpack.Huffman, `Http.Value]
  let missingRequired := required.filter fun module => !modules.contains module
  if missingRequired.isEmpty then
    pass s!"module discovery includes the Http.H3 family, its VarInt/Error/Settings/Frame/Field submodules, and the existing library among {modules.size} modules"
  else do
    fail "module discovery includes the Http.H3 family, its VarInt/Error/Settings/Frame/Field submodules, and the existing library"
      s!"missing {String.intercalate ", " (missingRequired.toList.map toString)}"
    ok := false
  -- The compiler resolves every discovered module.
  let missing := modules.filter fun module => !closure.contains module
  if missing.isEmpty then
    pass s!"the compiler resolved all {modules.size} discovered modules"
  else do
    fail "the compiler resolved every discovered module"
      s!"{missing.size} modules are missing from the closure, first {missing[0]!}"
    ok := false
  -- The transitive closure contains no forbidden module.
  let offending := closure.filter forbidden
  if offending.isEmpty then
    pass s!"the {closure.size}-module transitive closure contains no LeanIn or Std.Async module"
  else do
    fail "the transitive closure contains no LeanIn or Std.Async module"
      s!"found {offending.size} forbidden modules, first {offending[0]!}"
    ok := false
  -- Purity detector firing controls on Http.Session.
  let sessionOffenders := purityOffenders env (declarationsOfFamily env "Http.Session")
  let sessionOffenderNames := sessionOffenders.map fun (decl, _) => decl
  let pinnedControls : Array Name := #[`Http.Session.Session.run, `Http.Session.Transport]
  let missingControls := pinnedControls.filter fun pinned =>
    !sessionOffenderNames.contains pinned
  if missingControls.isEmpty then
    pass s!"the purity detector fires on Http.Session, naming Http.Session.Session.run and the Http.Session.Transport structure among {sessionOffenders.size} offenders"
  else do
    fail "the purity detector fires on Http.Session naming its pinned offenders"
      s!"missing {String.intercalate ", " (missingControls.toList.map toString)}"
    ok := false
  -- The Http.H2 family is a clean negative control.
  let h2Declarations := declarationsOfFamily env "Http.H2"
  let h2Offenders := purityOffenders env h2Declarations
  if h2Offenders.isEmpty && !h2Declarations.isEmpty then
    pass s!"the {h2Declarations.size} Http.H2-family declarations are clean (negative control)"
  else if h2Declarations.isEmpty then do
    fail "the Http.H2 family is a clean negative control"
      "no Http.H2-family declarations were found in the closure"
    ok := false
  else do
    fail "the Http.H2 family is a clean negative control"
      s!"found {h2Offenders.size} offending declarations: {String.intercalate "; " (h2Offenders.toList.map formatOffender)}"
    ok := false
  -- Purity detector firing control on the Http.H2Driver family.
  let driverDeclarations := declarationsOfFamily env "Http.H2Driver"
  let driverOffenders := purityOffenders env driverDeclarations
  if !driverOffenders.isEmpty then
    pass s!"the purity detector fires on Http.H2Driver declarations, naming {formatOffender driverOffenders[0]!} among {driverOffenders.size} offenders"
  else do
    fail "the purity detector fires on Http.H2Driver declarations"
      s!"found no effectful reference among {driverDeclarations.size} Http.H2Driver-family declarations"
    ok := false
  -- The Http.H3 family is clean.
  let h3Declarations := declarationsOfFamily env "Http.H3"
  let h3Offenders := purityOffenders env h3Declarations
  if h3Offenders.isEmpty && !h3Declarations.isEmpty then
    pass s!"the {h3Declarations.size} Http.H3-family declarations reference no IO, Mutex, Condvar, Task, ST, LeanIn or QuicDriver constant"
  else if h3Declarations.isEmpty then do
    fail "the Http.H3 family declares no effectful surface"
      "no Http.H3-family declarations were found in the closure"
    ok := false
  else do
    fail "the Http.H3 family declares no effectful surface"
      s!"found {h3Offenders.size} offending declarations: {String.intercalate "; " (h3Offenders.toList.map formatOffender)}"
    ok := false
  -- Reserved .http3 preference and valid non-refusal control.
  let caps : Http.Protocol.Capabilities := {}
  let reserved := Http.Protocol.decide .http3 .tls caps
  let expectedReserved : Except Http.Protocol.Refusal Http.Protocol.Plan :=
    .error (.reserved .http3)
  if exceptEq reserved expectedReserved && isReservedHttp3 reserved then
    pass "Http.Protocol.decide .http3 over .tls with default-empty capabilities equals .error (.reserved .http3)"
  else do
    fail "Http.Protocol.decide .http3 over .tls with default-empty capabilities equals .error (.reserved .http3)"
      s!"got {reprStr reserved}"
    ok := false
  let enabledCaps : Http.Protocol.Capabilities := { h2OverTls := true }
  if isReservedHttp3 (Http.Protocol.decide .http3 .tls enabledCaps) then
    pass "Http.Protocol.decide .http3 remains reserved when h2 over TLS is carried"
  else do
    fail "Http.Protocol.decide .http3 remains reserved when h2 over TLS is carried"
      "the preference was accepted"
    ok := false
  let http1Control := Http.Protocol.decide .http1 .tls caps
  let expectedHttp1 : Except Http.Protocol.Refusal Http.Protocol.Plan :=
    .ok { selected := .http1, security := .tls, alpn := #["http/1.1"] }
  if exceptEq http1Control expectedHttp1 && !isReservedHttp3 http1Control then
    pass "the valid control Http.Protocol.decide .http1 .tls is an accepted HTTP/1.1 plan that the reserved detector does not classify as reserved"
  else do
    fail "the valid control Http.Protocol.decide .http1 .tls is an accepted HTTP/1.1 plan that the reserved detector does not classify as reserved"
      s!"got {reprStr http1Control}"
    ok := false
  if ok then
    IO.println "http/3 import closure check: all assertions passed"
  else
    throw (IO.userError "http/3 import closure check: at least one assertion failed")

end H3ImportClosure

unsafe def main : IO Unit :=
  H3ImportClosure.run
