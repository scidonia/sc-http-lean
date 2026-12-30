import Lake
open Lake DSL

/-!
The `http-otel` integration contract check: a native executable of its own Lake package inside
`check/contracts/`.

The main `http-otel` package stays minimal — it depends only on the shared `http` package, the
pinned `leanin-otel-api` observer package and LeanIn. This nested package carries the packages the
loopback integration contract needs to exercise the adapter through the public client and server
telemetry configurations: `http-otel`, `transport-leanin`, `http-server-leanin`, `http`, LeanIn,
`sc_tls` and the observer API. The outer package's default `lake build` does not build these
targets.
-/

package «http-otel-contracts» where
  version := v!"0.1.0"
  description := "Native integration contract checks for the http-otel package."
  license := "Apache-2.0"
  fixedToolchain := true

/-- The package whose telemetry adapter the contract exercises. -/
require «http-otel» from "../.."

/-- The shared HTTP package, whose telemetry seam and values the contract uses. -/
require http from "../../../.."

/-- The LeanIn HTTP client adapter, whose public telemetry configuration the contract drives. -/
require «transport-leanin» from "../../../transport-leanin"

/-- The LeanIn HTTP server package, whose public serving routes and telemetry glue the contract
drives. -/
require «http-server-leanin» from "../../../http-server-leanin"

/-- LeanIn, pinned to the same v0.37.0 release tag as the outer package. -/
require leanin from git "https://github.com/scidonia/leanin"@"v0.37.0"

/-- The shared TLS session, pinned to the same v0.9.0 release tag as the outer package. -/
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"v0.9.0"

/-- The OpenTelemetry observer API, pinned to the same v0.4.0 release tag as the outer package,
carried directly for the API names the integration contract imports. -/
require «leanin-otel-api» from git "https://github.com/scidonia/leanin-otel.git"@"v0.4.0" / "packages/api"

/-- The loopback integration contract: exercises the adapter through the public client and server
telemetry configurations over loopback peers. It is not a default target and links the native
libraries the dependencies' extern archives wrap. -/
lean_exe «http-otel-integration-contract» where
  root := `HttpOtelIntegrationContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
