import Lake
open Lake DSL

/-!
The WebSocket interop check as a native executable.

`Check.lean` imports `WebSocketStd`, whose `wss` route links the pinned `sc_tls` OpenSSL bridge as
a native external library. The Lean interpreter does not link that archive, so
`lake env lean --run` cannot start the TLS case. This package builds the check as an executable,
with the root `http` package, `packages/transport-std` and `packages/websocket-std` required by
path so the executable links the same pinned dependencies the client uses. The check binds only
loopback addresses, and `run.sh` starts the Python `websockets` server, the `websocat` mirror and
the nginx proxy it connects to.
-/

package «ws-interop» where
  version := v!"0.1.0"
  description := "The native WebSocket interop check against loopback peers."
  license := "Apache-2.0"
  fixedToolchain := true

/-- The shared HTTP package whose WebSocket codecs and handshake checks the client uses. -/
require http from "../../.."

/-- The `Std.Async` carrier the client upgrades and reads. -/
require «transport-std» from "../../../packages/transport-std"

/-- The RFC 6455 client whose public operations the check drives. -/
require «websocket-std» from "../../../packages/websocket-std"

/-- The check executable. `-lssl -lcrypto` are the OpenSSL libraries the pinned TLS bridge wraps;
Lake links the bridge archive itself from the dependency. -/
@[default_target]
lean_exe «ws-interop-check» where
  root := `Check
  srcDir := "."
  moreLinkArgs := #["-lssl", "-lcrypto"]
