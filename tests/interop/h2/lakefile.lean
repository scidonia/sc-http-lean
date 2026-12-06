import Lake
open Lake DSL

/-!
The HTTP/2 interop check as a native executable.

`Check.lean` imports `TransportStd`, whose TLS route links the pinned `sc_tls` OpenSSL bridge as a
native external library. The Lean interpreter does not link that archive, so `lake env lean --run`
cannot start the TLS case. This package builds the check as an executable, with the root `http`
package and `packages/transport-std` required by path so the executable links the same pinned
dependencies the adapter uses. The check binds only loopback addresses, and `run.sh` starts the
nghttpd instances it connects to.
-/

package «h2-interop» where
  version := v!"0.1.0"
  description := "The native HTTP/2 interop check against loopback nghttpd."
  license := "Apache-2.0"
  fixedToolchain := true

/-- The shared HTTP package, whose `Http.H2.Multiplexer` the check drives. -/
require http from "../../.."

/-- The `Std.Async` adapter, whose `H2Carrier` carries the TLS route over the pinned TLS session. -/
require «transport-std» from "../../../packages/transport-std"

/-- The check executable. `-lssl -lcrypto` are the OpenSSL libraries the pinned TLS bridge wraps;
Lake links the bridge archive itself from the dependency. -/
@[default_target]
lean_exe «h2-interop-check» where
  root := `Check
  srcDir := "."
  moreLinkArgs := #["-lssl", "-lcrypto"]
