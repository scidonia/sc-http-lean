import Lake
open Lake DSL

/-!
The `http-otel` package: an optional adapter from the HTTP telemetry seam to the LeanIn
OpenTelemetry observer API.

The package depends only on the shared `http` package, the pinned `leanin-otel-api` observer
package and LeanIn. The default target is the `HttpOtel` library; the `no-telemetry` executable is
a separate target that builds the HTTP stack without any observer wiring, and the contract
executables are non-default targets whose root modules are supplied as check sources.
-/

package «http-otel» where
  version := v!"0.1.0"
  description := "An OpenTelemetry observer adapter for the HTTP telemetry seam."
  keywords := #["http", "telemetry", "opentelemetry"]
  license := "Apache-2.0"
  fixedToolchain := true

/-- The shared HTTP package, whose telemetry seam, values and session this adapter sits over. -/
require http from "../.."

/-- The OpenTelemetry observer API, pinned to the v0.4.0 release tag. -/
require «leanin-otel-api» from git "https://github.com/scidonia/leanin-otel.git"@"v0.4.0" / "packages/api"

/-- LeanIn, pinned to the same v0.36.0 release tag as the API package. -/
require leanin from git "https://github.com/scidonia/leanin"@"v0.36.0"

/-- The adapter library. Its root module is `HttpOtel`, and the submodule glob adds every module
under `HttpOtel/` as it lands. Check sources and the no-telemetry executable stay out of this
target. `precompileModules := true` builds and loads the module precompilation archive, because
the pinned LeanIn modules carry `@[extern]` opaques whose native implementation lives in LeanIn's
extern archives, which a plain olean build cannot resolve. -/
@[default_target]
lean_lib HttpOtel where
  globs := #[.one `HttpOtel, .submodules `HttpOtel]
  precompileModules := true

/-- The no-telemetry executable: an HTTP stack build that imports only non-Otel HTTP modules and
exercises the inert `Http.Telemetry.Observer` seam. -/
lean_exe «no-telemetry» where
  root := `NoTelemetry
  srcDir := "no-telemetry"

/-- The focused contract executable; its root module is a check source outside the default
target. `-luv` is the libuv LeanIn's carrier shim wraps. -/
lean_exe «http-otel-focused-contract» where
  root := `FocusedContract
  srcDir := "check"
  moreLinkArgs := #["-luv"]

/-- The no-telemetry closure contract executable; its root module is a check source outside the
default target. `-luv` is the libuv LeanIn's carrier shim wraps. -/
lean_exe «http-otel-no-telemetry-closure-contract» where
  root := `NoTelemetryClosureContract
  srcDir := "check"
  moreLinkArgs := #["-luv"]

/-- The HTTP/2 start-based server adapter contract executable; its root module is a check source
outside the default target. `-luv` is the libuv LeanIn's carrier shim wraps. -/
lean_exe «http-otel-server-h2-start-contract» where
  root := `ServerH2StartContract
  srcDir := "check"
  moreLinkArgs := #["-luv"]

/-- The client parenting contract executable; its root module is a check source outside the
default target. `-luv` is the libuv LeanIn's carrier shim wraps. -/
lean_exe «http-otel-client-parenting-contract» where
  root := `ClientParentingContract
  srcDir := "check"
  moreLinkArgs := #["-luv"]
