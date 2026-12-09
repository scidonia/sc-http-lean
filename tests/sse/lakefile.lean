import Lake
open Lake DSL

/-!
The SSE client check as a native executable.

`Check.lean` covers the codec in memory and needs only the `http` library. This check drives the
pull client over a real `127.0.0.1` event-stream response through `TransportStd.pooledPool`, whose
`Carrier.exchangeStream` is the adapter's incremental body source. `TransportStd` links the pinned
`sc_tls` OpenSSL bridge as a native external library, which the Lean interpreter does not link, so
the check is built as an executable with the root `http` package and `packages/transport-std`
required by path, exactly as the HTTP/2 interop check does. The check binds only loopback
addresses and starts its own responder inside the executable.
-/

package «sse-check» where
  version := v!"0.1.0"
  description := "The SSE client check against a loopback event-stream response."
  license := "Apache-2.0"
  fixedToolchain := true

/-- The shared HTTP package, whose `Http.Sse.Client` the check drives. -/
require http from "../.."

/-- The `Std.Async` adapter, whose pooled carrier supplies the incremental exchange. -/
require «transport-std» from "../../packages/transport-std"

/-- The check executable. `-lssl -lcrypto` are the OpenSSL libraries the pinned TLS bridge wraps;
Lake links the bridge archive itself from the dependency. -/
@[default_target]
lean_exe «sse-client-check» where
  root := `ClientCheck
  srcDir := "."
  moreLinkArgs := #["-lssl", "-lcrypto"]
