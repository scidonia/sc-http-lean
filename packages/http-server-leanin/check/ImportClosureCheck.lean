/-
  Compiler-resolved import-closure check for the `http-server-leanin` package.

  The package's library modules are exactly the root `HttpServerLeanin` and every `.lean` file
  under `HttpServerLeanin/`, which is how the Lake `globs` discovers them. Its check modules are
  every `.lean` file under `check/`, the `srcDir` the executable targets share. This check
  enumerates both trees and resolves every module with `Lean.importModules`: each check module is
  an executable root with its own `main`, so each module is resolved in its own environment, and
  their union is the package's compiler-resolved transitive closure rather than a textual import
  scan. The closure must contain every requested module and no `LeanIn.Http` module.

  The forbidden-module detector is first applied to known-positive names and to a package module,
  so an absence reported below is an absence observed by a detector that is shown to fire.

  Run from the repository root after the library and every check target are built:
    nix develop "path:$PWD" -c bash -c '
      cd packages/http-server-leanin &&
      lake exe http-server-leanin-import-closure-check'
-/
import Lean

open Lean

namespace HttpServerLeaninImportClosure

private def pass (label : String) : IO Unit :=
  IO.println s!"PASS {label}"

private def fail (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

/-- The module a source file defines, read from its path below `srcRoot`. The library's source
root is the package directory, so its module names keep the `HttpServerLeanin` component the
`globs` gives them; the checks' source root is `check/`, which contributes no name component. -/
private def moduleNameOf (srcRoot : String) (file : System.FilePath) : Option Name :=
  let path := file.toString
  if path.endsWith ".lean" then
    let stem := (path.dropEnd 5).toString
    let relative := ((stem.dropPrefix? (srcRoot ++ "/")).map (·.toString)).getD stem
    some (String.intercalate "." (relative.splitOn "/")).toName
  else
    none

/-- Every module the Lake library `globs` discovers: the root `HttpServerLeanin` plus the tree. -/
private def libraryModuleNames : IO (Array Name) := do
  let files ← System.FilePath.walkDir "HttpServerLeanin"
  let names := files.filterMap (moduleNameOf "")
  if names.isEmpty then
    throw (IO.userError "no Lean modules were found under HttpServerLeanin/")
  return names.push `HttpServerLeanin

/-- Every package check module, read from the `check` source directory the targets share. -/
private def checkModuleNames : IO (Array Name) := do
  -- Skip the nested `check/contracts` package, whose modules the outer package's environment does not resolve.
  let files ← System.FilePath.walkDir "check" (enter := fun path => pure (path.toString != "check/contracts"))
  let names := files.filterMap (moduleNameOf "check")
  if names.isEmpty then
    throw (IO.userError "no Lean modules were found under check/")
  return names

/-- The forbidden dependency: `LeanIn.Http` as a module or one of its submodules. -/
private def forbidden (module : Name) : Bool :=
  let path := toString module
  path == "LeanIn.Http" || path.startsWith "LeanIn.Http."

unsafe def run : IO Unit := do
  initSearchPath (← findSysroot)
  let libraryModules ← libraryModuleNames
  let checkModules ← checkModuleNames
  let modules := libraryModules ++ checkModules
  -- Each check module is an executable root with its own `main`, so the modules are resolved one
  -- environment at a time; the union of those environments' module names is the package closure.
  let mut closure : Array Name := #[]
  for module in modules do
    let env ← importModules #[({ module := module } : Import)] {} (loadExts := false)
    closure := closure ++ env.header.moduleNames
  closure := closure.toList.eraseDups.toArray
  let mut ok := true
  if forbidden `LeanIn.Http && forbidden `LeanIn.Http.H1 && !forbidden `HttpServerLeanin
      && !forbidden `HttpServerLeanin.H1 then
    pass "the forbidden-module detector fires on LeanIn.Http and not on the package library"
  else do
    fail "the forbidden-module detector fires on LeanIn.Http and not on the package library"
      "the detector did not classify its controls as expected"
    ok := false
  if modules.contains `HttpServerLeanin && modules.contains `HttpServerLeanin.Context
      && modules.contains `C10StdHandlerContract && modules.contains `ImportClosureCheck then
    pass "module discovery includes the package root, a library module and two check modules"
  else do
    fail "module discovery includes the package root, a library module and two check modules"
      "a required module was not discovered under HttpServerLeanin/ or check/"
    ok := false
  let missing := modules.filter fun module => !closure.contains module
  if missing.isEmpty then
    pass s!"the compiler resolved all {modules.size} discovered modules"
  else do
    fail "the compiler resolved every discovered module"
      s!"{missing.size} modules are missing from the closure, first {missing[0]!}"
    ok := false
  -- The package's remaining LeanIn and shared-core dependencies must appear in the closure, so an
  -- absence of `LeanIn.Http` below is an absence in a closure that reaches those trees at all.
  if closure.contains `LeanIn.Runtime.Basic && closure.contains `Http.H1 then
    pass "the transitive closure reaches the LeanIn runtime and the shared Http core"
  else do
    fail "the transitive closure reaches the LeanIn runtime and the shared Http core"
      "a module the package still imports is missing from the closure"
    ok := false
  let offending := closure.filter forbidden
  if offending.isEmpty then
    pass s!"the {closure.size}-module transitive closure contains no LeanIn.Http module"
  else do
    fail "the transitive closure contains no LeanIn.Http module"
      s!"found {offending.size} forbidden modules, first {offending[0]!}"
    ok := false
  if ok then
    IO.println "http-server-leanin import closure check: all assertions passed"
  else
    throw (IO.userError "http-server-leanin import closure check: at least one assertion failed")

end HttpServerLeaninImportClosure

unsafe def main : IO Unit :=
  HttpServerLeaninImportClosure.run
