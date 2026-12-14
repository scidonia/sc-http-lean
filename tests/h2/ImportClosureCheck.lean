/-
  Compiler-resolved import-closure check for the `Http` library.

  The library's modules are exactly the root `Http` and every `.lean` file under `Http/`,
  which is how the Lake `submodules` glob discovers them. This check enumerates that tree,
  resolves every module with `Lean.importModules`, and reads the resulting environment's
  module names: that list is the compiler's transitive closure, not a textual import scan.
  The closure must contain every requested module and none of `LeanIn` or `Std.Async`.

  The same detector is first applied to known-positive names and to a library module, so an
  absence reported below is an absence observed by a detector that is shown to fire.

  The check also performs a compiler-resolved purity scan over every declaration whose declaring
  module is `Http.H2` or a `Http.H2.*` submodule. A declaration is an offender when its declared
  type, value, or constructor field types reference an effectful constant: `IO`, `BaseIO`, `EIO`,
  `ST`, `Task`, `Std.Mutex`/`Std.Sync.Mutex`, `Std.Condvar`/`Std.Sync.Condvar`, `Std.Async`, or
  `LeanIn`, matched by exact name or name prefix. `Http.H2Driver` is outside the family by name.
  The purity detector is likewise shown to fire on `Http.Session` before the `Http.H2` family is
  asserted clean.

  Run from the repository root after the library is built:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
-/
import Lean

open Lean

namespace H2ImportClosure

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

/-- The effectful runtime families a pure module's declarations must not reference. -/
private def effectfulFamilies : List String :=
  [ "IO", "BaseIO", "EIO", "ST", "Task"
  , "Std.Mutex", "Std.Sync.Mutex"
  , "Std.Condvar", "Std.Sync.Condvar"
  , "Std.Async", "LeanIn" ]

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

unsafe def run : IO Unit := do
  initSearchPath (← findSysroot)
  let modules ← httpModuleNames
  let imports := modules.map fun module => ({ module := module } : Import)
  let env ← importModules imports {} (loadExts := false)
  let closure := env.header.moduleNames
  let mut ok := true
  if forbidden `LeanIn.Net.Tcp && forbidden `Std.Async && !forbidden `Http.H2.Codec then
    pass "the forbidden-module detector fires on LeanIn and Std.Async and not on the library"
  else do
    fail "the forbidden-module detector fires on LeanIn and Std.Async and not on the library"
      "the detector did not classify its controls as expected"
    ok := false
  if modules.contains `Http.H2.Codec && modules.contains `Http.H2.Codec.Hpack.Huffman
      && modules.contains `Http.Value then
    pass "module discovery includes the codec facade, the HPACK modules and the existing library"
  else do
    fail "module discovery includes the codec facade, the HPACK modules and the existing library"
      "a required module was not discovered under Http/"
    ok := false
  let missing := modules.filter fun module => !closure.contains module
  if missing.isEmpty then
    pass s!"the compiler resolved all {modules.size} discovered modules"
  else do
    fail "the compiler resolved every discovered module"
      s!"{missing.size} modules are missing from the closure, first {missing[0]!}"
    ok := false
  let offending := closure.filter forbidden
  if offending.isEmpty then
    pass s!"the {closure.size}-module transitive closure contains no LeanIn or Std.Async module"
  else do
    fail "the transitive closure contains no LeanIn or Std.Async module"
      s!"found {offending.size} forbidden modules, first {offending[0]!}"
    ok := false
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
  let h2Declarations := declarationsOfFamily env "Http.H2"
  let h2Offenders := purityOffenders env h2Declarations
  if h2Offenders.isEmpty then
    pass s!"the {h2Declarations.size} Http.H2-family declarations reference no IO, Mutex, Condvar, Task, ST or LeanIn constant"
  else do
    fail "the Http.H2 family declares no effectful surface"
      s!"found {h2Offenders.size} offending declarations: {String.intercalate "; " (h2Offenders.toList.map formatOffender)}"
    ok := false
  if ok then
    IO.println "http/2 import closure check: all assertions passed"
  else
    throw (IO.userError "http/2 import closure check: at least one assertion failed")

end H2ImportClosure

unsafe def main : IO Unit :=
  H2ImportClosure.run
