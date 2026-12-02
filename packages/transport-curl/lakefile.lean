import Lake
open Lake DSL

/-!
The `transport-curl` package: the curl process engine, as a whole-response fallback for HTTP/2
and for peers the native adapters cannot serve.

`TransportCurl` is the library and a default target. It adapts one curl invocation to
`Http.Request` and `Http.Response`, and keeps the argv rendering and exit classification this
engine has always had. The check executable `transport-curl-check` lives beside it under
`check/`; it is a default target too, so a plain build elaborates it without running it.
-/

package «transport-curl» where
  version := v!"0.1.0"
  description := "The curl process engine for the HTTP client: whole responses via one curl process."
  keywords := #["http", "curl", "transport"]
  license := "Apache-2.0"
  fixedToolchain := true

/-- The shared HTTP package, whose `Http.Request` and `Http.Response` this engine carries. -/
require http from "../.."

/-- The curl engine's library. The root module is `TransportCurl`; the submodule glob adds every
module under `TransportCurl/`, and the peer and check sources stay out of this target. -/
@[default_target]
lean_lib TransportCurl where
  globs := #[.one `TransportCurl, .submodules `TransportCurl]

/-- The self-contained check executable: argv and exit-classification assertions, plus real
whole-response and deadline exchanges against the package-local loopback peer. It is a default
target, so `lake build` elaborates it; compiling does not run it, and `lake exe
transport-curl-check` does. -/
@[default_target]
lean_exe «transport-curl-check» where
  root := `Main
  srcDir := "check"
