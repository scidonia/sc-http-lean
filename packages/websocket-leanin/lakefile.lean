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
  version := v!"0.1.0"
  description := "An RFC 6455 client over the TransportLeanin HTTP carrier."
  keywords := #["http", "websocket", "leanin"]
  license := "Apache-2.0"
  fixedToolchain := true

/-- The shared HTTP package whose WebSocket codecs and response heads this client uses. -/
require http from "../.."

/-- The HTTP carrier this client upgrades and then takes over. -/
require «transport-leanin» from "../transport-leanin"

/-- The LeanIn TCP carrier/runtime, pinned to the size-aware cancelable-read change. -/
require leanin from git "https://github.com/scidonia/leanin"@"a4381a947ddd0a1dba97e48bca58cebbcdec1f57"

/-- The client library. The root module is `WebSocketLeanin`, and the submodule glob adds every
module under `WebSocketLeanin/`. The check and peer sources stay out of this target. -/
@[default_target]
lean_lib WebSocketLeanin where
  globs := #[.one `WebSocketLeanin, .submodules `WebSocketLeanin]

/-- The check driver: public client cases against the package-local loopback peer. Its root module
arrives with the check source, so it is not a default target. -/
lean_exe «websocket-leanin-check» where
  root := `Main
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
