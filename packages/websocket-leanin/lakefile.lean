import Lake
open Lake DSL

/-!
The `websocket-leanin` package: the RFC 6455 client over the `transport-leanin` HTTP carrier.

The upgrade is an ordinary HTTP exchange that renders `Connection: Upgrade` and asks for a `101`;
the response's still-open carrier is taken over through `TransportLeanin.Stream.takeover?`, and
every frame then travels through that `Takeover`. The package opens no socket and holds no TLS
session of its own. `ws` maps to the transport's `http` and `wss` to its verified `https`.

The peer-driven check is a non-default target: its root module is `check/Main.lean`, and a plain
`lake build` must not require a check driver to exist. `-luv` is the libuv LeanIn's socket shim
wraps; `-lssl -lcrypto` are the OpenSSL libraries the shared TLS bridge and the package peer use.
-/

package «websocket-leanin» where
  version := v!"0.18.1"
  description := "An RFC 6455 client over the TransportLeanin HTTP carrier."
  keywords := #["http", "websocket", "leanin"]
  license := "Apache-2.0"
  fixedToolchain := true

/-- The shared HTTP package whose WebSocket codecs and response heads this client uses. -/
require http from "../.."

/-- The HTTP carrier this client upgrades and then takes over. -/
require «transport-leanin» from "../transport-leanin"

/-- The LeanIn TCP carrier/runtime, pinned to the `v0.34.1` release tag alongside the transport
package's pin. -/
require leanin from git "https://github.com/scidonia/leanin"@"v0.34.1"

/-- The shared TLS session, pinned to `v0.9.0` exactly as the transport package pins it. This client
opens no session of its own, but the workspace holds a single `sc_tls` instance, and this
requirement states that pin rather than relying on the path dependency's. LeanIn `v0.34.1`
declares no `sc_tls` requirement of its own. -/
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"v0.9.0"

/-- The client library. The root module is `WebSocketLeanin`, and the submodule glob adds every
module under `WebSocketLeanin/`. The check and peer sources stay out of this target.
`precompileModules := true` builds and loads the module precompilation archive, because LeanIn 0.15
module files carry `@[extern]` opaques whose native implementation lives in LeanIn's `netuv` and
`pinned_cell` extern archives, which a plain olean build cannot resolve. -/
@[default_target]
lean_lib WebSocketLeanin where
  globs := #[.one `WebSocketLeanin, .submodules `WebSocketLeanin]
  precompileModules := true

/-- The check driver: public client cases against the package-local loopback peer. Its root module
arrives with the check source, so it is not a default target. -/
lean_exe «websocket-leanin-check» where
  root := `Main
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned TLS server-name override behavior contract for the `wss` route: a runtime-generated
CA and DNS-name leaf over a loopback TLS WebSocket echo peer, a recording resolver that serves only
`127.0.0.1`, and the public `WebSocketLeanin.connect` / `sendText` / `receive?` / `close` outcomes.
Its root module arrives with the check source, and the executable links the same system libraries
as `websocket-leanin-check`. -/
lean_exe «websocket-leanin-tls-server-name-contract» where
  root := `TlsServerNameWssContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
