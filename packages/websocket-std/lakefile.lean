import Lake
open Lake DSL

/-!
The `websocket-std` package: the RFC 6455 client over the `transport-std` HTTP carrier.

This client owns the connection while the transport's phase-aware internal carrier path resolves,
connects, and establishes verified TLS for `wss`; `WebSocketStd.connect` reports the failing
phase: setup, TLS handshake, or HTTP upgrade. `Connection.start` writes the upgrade request, and
`Exchange.takeover?` transfers the still-open carrier with its already-read bytes. The package adds
no socket, no TLS session, and no pool of its own. `ws` maps to the transport's `http` and `wss`
to its verified `https`.

The peer-driven check is a non-default target: its root module is `check/Main.lean`, and a plain
`lake build` must not require a check driver to exist. The check binary and its loopback peer are
the existing `websocket-leanin` ones; this package declares only the target. `-lssl -lcrypto` are
the OpenSSL libraries the pinned TLS bridge and that peer use.
-/

package «websocket-std» where
  version := v!"0.18.1"
  description := "An RFC 6455 client over the TransportStd HTTP carrier."
  keywords := #["http", "websocket", "std"]
  license := "Apache-2.0"
  fixedToolchain := true

/-- The shared HTTP package whose WebSocket codecs and handshake checks this client uses. -/
require http from "../.."

/-- The HTTP carrier this client upgrades, takes over, and reads under its own controls. -/
require «transport-std» from "../transport-std"

/-- The client library. The root module is `WebSocketStd`, and the submodule glob adds every
module under `WebSocketStd/`. The check source stays out of this target. -/
@[default_target]
lean_lib WebSocketStd where
  globs := #[.one `WebSocketStd, .submodules `WebSocketStd]

/-- The shared case module: the public checks the package executable and the repository
conformance suite both drive. It is a library root so the suite can import it; it is not a
default target. -/
lean_lib «websocket-std-check-support» where
  srcDir := "check"
  roots := #[`WebSocketStdCases]

/-- The check driver: public client cases against the shared package-local loopback peer. Its root
module arrives with the check source, so it is not a default target. -/
lean_exe «websocket-std-check» where
  root := `Main
  srcDir := "check"
  extraDepTargets := #[`«websocket-std-check-support»]
  moreLinkArgs := #["-lssl", "-lcrypto"]

/-- The TLS server-name override contract executable: WebSocketStd wss rows against runtime-
certified loopback peers. -/
lean_exe «websocket-std-tls-server-name-contract» where
  root := `TlsServerNameWssContract
  srcDir := "check"
  moreLinkArgs := #["-lssl", "-lcrypto"]
