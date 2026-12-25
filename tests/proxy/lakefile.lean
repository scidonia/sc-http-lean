import Lake
open Lake DSL

/-!
The proxy streaming consumer fixture package.

`ProxyFixture` is the application-shaped pass-through composition over the public
`HttpServerLeanin` streaming response-sink routes and the public `TransportLeanin.Client`
streaming handles. `ProxyPeers` holds the check-owned loopback downstream raw HTTP/1.1 and
HTTP/2 clients and the scripted HTTP/1.1 and h2c SSE origin peers with in-process gates. The
check executable `proxy-streaming-fixture-check` is a non-default target; its root module is
supplied with the contract check source.
-/

package «proxy-fixture» where
  version := v!"0.1.0"
  description := "Application-shaped proxy streaming fixture and loopback peers."
  license := "Apache-2.0"
  fixedToolchain := true

/-- The shared HTTP package. -/
require http from "../.."

/-- The public HTTP/1.1 adapter client facade. -/
require «transport-leanin» from "../../packages/transport-leanin"

/-- The public HTTP/1.1 and HTTP/2 server streaming-sink routes. -/
require «http-server-leanin» from "../../packages/http-server-leanin"

/-- LeanIn, pinned to the v0.34.1 release tag. -/
require leanin from git "https://github.com/scidonia/leanin"@"v0.34.1"

/-- The fixture modules the check executable imports. Each library's name is its root module,
so a dependent target loads its precompiled shared library as a plugin. -/
@[default_target]
lean_lib ProxyFixture where
  srcDir := "."
  roots := #[`ProxyFixture]
  precompileModules := true

@[default_target]
lean_lib ProxyPeers where
  srcDir := "."
  roots := #[`ProxyPeers]
  precompileModules := true

/-- The fixture behavior check executable. Its root module arrives with the contract check
source, so a plain build does not require it. -/
lean_exe «proxy-streaming-fixture-check» where
  root := `ProxyStreamingFixtureCheck
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
