import Lake
open System Lake DSL

/-!
The `http` package: a runtime-free HTTP/1.1 client, so that any Lean runtime can carry an
exchange over a socket it already owns. The request, response and stream values live here, and
`scidonia-cloud-lean` depends on this package for its client rather than defining a second model.

The `Http` library is the only default target, and that is deliberate. Its root module `Http`
imports nothing today, so a plain `lake build` compiles the library and nothing else. The
submodules (`Http.Value`, `Http.Wire`, `Http.Engine`, `Http.Policy`) and the adapter packages
arrive with later work, and the globs below pick up a module as it lands. A test or adapter
module stays out of this target.
-/

package http where
  version := v!"0.17.0"
  description := "A runtime-free HTTP/1.1 client for Lean 4."
  keywords := #["http", "http/1.1", "client"]
  license := "Apache-2.0"
  licenseFiles := #["LICENSE", "NOTICE"]
  fixedToolchain := true

/-- The HTTP library. Its root module is `Http`, and the submodule glob adds every module under
`Http/` as the values, wire, engine and policy work lands it, so a new file joins the target
without a second list to maintain. Test modules stay out of this target. -/
@[default_target]
lean_lib Http where
  globs := #[.one `Http, .submodules `Http]

/-- The conformance executable: it drives the wire checks, the scripted exchanges, the policy
decisions, and the adapters against loopback peers. Its root module `Main` lives under
`tests/suite/` and arrives with the conformance work, so a plain `lake build` does not build
it. -/
lean_exe «http-contract» where
  root := `Main
  srcDir := "tests/suite"
