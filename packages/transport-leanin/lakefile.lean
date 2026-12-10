import Lake
open Lake DSL

/-!
The `transport-leanin` package: the HTTP/1.1 adapter over LeanIn's TCP carrier and the shared
`sc-tls-lean` session.

`TransportLeanin` is the library and a default target. It carries one exchange over
`LeanIn.Net.Tcp.Client` while `Http.Engine` decides every wire outcome, and the `https` path
drives a `Tls.Session` over the same carrier. The formal seam between the carrier's observations
and the engine's inputs lives in `TransportLeanin/Refinement.lean`, which imports only the pure
HTTP package.

The peer-driven check is a non-default target: its root module is `check/Main.lean`, and a plain
`lake build` must not require a check driver to exist. Build it by name once its source is
present. LeanIn builds its `netuv` and `leanintls` extern archives and the shared TLS package
builds its OpenSSL bridge; Lake links a dependency's archives into an executable, so the
executable names only the system libraries those archives wrap.
-/

package «transport-leanin» where
  version := v!"0.15.0"
  description := "The HTTP/1.1 adapter over LeanIn's carrier and the shared TLS session."
  keywords := #["http", "transport", "leanin", "tls"]
  license := "Apache-2.0"
  fixedToolchain := true

/-- The shared HTTP package, whose values, wire codecs and exchange engine this adapter pumps. -/
require http from "../.."

/-- LeanIn is the concurrency runtime this adapter carries its exchange over, pinned to its release
tag. `v0.9.2` carries `cancelled` in `LeanIn.Net.Error` beside `deadline`; the carrier failure
mapping keeps those two reasons distinct in the detail it reports, though both surface as
`TransportLeanin.Error.connectFailed`; the `v0.6.0` tag predates the `LeanIn.Net.Tcp` and
`LeanIn.Net.Transport` APIs this package uses. -/
require leanin from git "https://github.com/scidonia/leanin"@"v0.9.2"

/-- The shared TLS session, pinned to its release tag. It performs no transport I/O; this package
keeps the socket and feeds the session. -/
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"v0.6.0"

/-- The adapter library. The root module is `TransportLeanin`, and the submodule glob adds every
module under `TransportLeanin/`, the refinement module included. The check and peer sources stay
out of this target. -/
@[default_target]
lean_lib TransportLeanin where
  globs := #[.one `TransportLeanin, .submodules `TransportLeanin]

/-- The check driver: one exchange per case against the package-local loopback peer. Its root
module arrives with the check source, so it is not a default target and a plain build does not
require it. `-luv` is the libuv LeanIn's socket shim wraps; `-lssl -lcrypto` are the OpenSSL the
TLS session's bridge wraps. -/
lean_exe «transport-leanin-check» where
  root := `Main
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
