import Lake
open Lake DSL

/-!
The strict client-identity interop check as a native executable.

`Check.lean` imports `TransportStd`, whose TLS route links the pinned `sc_tls` OpenSSL bridge as a
native external library. The Lean interpreter does not link that archive, so `lake env lean --run`
cannot start a TLS exchange. This package builds the check as an executable, with the root `http`
package and `packages/transport-std` required by path so the executable links the same pinned
dependencies the adapter uses. The check connects only to loopback, and `run.sh` starts the nginx
instance it drives.
-/

package «mtls-interop» where
  version := v!"0.1.0"
  description := "The native strict client-identity interop check against loopback nginx."
  license := "Apache-2.0"
  fixedToolchain := true

/-- The shared HTTP package, whose `Http.Session` and `Http.Session.Pool` the check drives. -/
require http from "../../.."

/-- The `Std.Async` adapter, whose one-shot exchange and pooled pool carry the TLS exchanges. -/
require «transport-std» from "../../../packages/transport-std"

/-- The check executable. `-lssl -lcrypto` are the OpenSSL libraries the pinned TLS bridge wraps;
Lake links the bridge archive itself from the dependency. -/
@[default_target]
lean_exe «mtls-interop-check» where
  root := `Check
  srcDir := "."
  moreLinkArgs := #["-lssl", "-lcrypto"]
