/-
  Compiler-resolved import-closure check for the `Http` library.

  The library's modules are exactly the root `Http` and every `.lean` file under `Http/`,
  which is how the Lake `submodules` glob discovers them. This check enumerates that tree,
  resolves every module with `Lean.importModules`, and reads the resulting environment's
  module names: that list is the compiler's transitive closure, not a textual import scan.
  The closure must contain every requested module and none of `LeanIn` or `Std.Async`.

  The same detector is first applied to known-positive names and to a library module, so an
  absence reported below is an absence observed by a detector that is shown to fire.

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
  if ok then
    IO.println "http/2 import closure check: all assertions passed"
  else
    throw (IO.userError "http/2 import closure check: at least one assertion failed")

end H2ImportClosure

unsafe def main : IO Unit :=
  H2ImportClosure.run
