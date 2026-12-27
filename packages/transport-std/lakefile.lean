import Lake
open Lake DSL

/-!
The `transport-std` package: the `Std.Async` HTTP adapter.

`TransportStd` is the library and a default target. Its one-shot route carries one exchange over a
`Std.Async.TCP.Socket.Client` and pumps `Http.Engine`, delivering the response head, body chunks,
trailers and completion in arrival order. An `https` exchange drives the pinned shared TLS session
over the same socket, and a negotiated `h2` on that one-shot route drives the one-stream
`Http.H2.exchange`. The check executables `transport-std-check`, `transport-std-runtime-check`,
`transport-std-h2-carrier-check` and `transport-std-bodysource-contract` live beside it under
`check/`; all are default targets, so a plain build elaborates them without running them. The
`transport-std-tls-server-name-contract` check executable also lives under `check/` and is built on
demand rather than as a default target.

The shared HTTP package is the root library. The shared TLS session is pinned to its release tag
so the delivered tree builds without a sibling checkout.
-/

package «transport-std» where
  version := v!"0.18.1"
  description := "The Std.Async HTTP transport adapter: HTTP/1.1 exchanges, plain or verified TLS."
  keywords := #["http", "transport", "std", "async"]
  license := "Apache-2.0"
  fixedToolchain := true

/-- The shared HTTP package, whose values, wire codecs and exchange engine this adapter pumps. -/
require http from "../.."

/-- The shared TLS session, pinned to its release tag. The `https` path drives it over the same
socket; it is the package's only native dependency, so an executable that links this library also
links the pinned bridge archive and OpenSSL. -/
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"v0.9.0"

/-- The adapter library. The root module is `TransportStd`; the submodule glob adds every module
under `TransportStd/`, and the peer and check sources stay out of this target. -/
@[default_target]
lean_lib TransportStd where
  globs := #[.one `TransportStd, .submodules `TransportStd]

/-- The OpenSSL libraries the pinned TLS bridge wraps. The dependency declares the bridge archive
as an external library, which Lake links into a dependent's executables; these are the native
libraries its symbols need. -/
def opensslLinkArgs : Array String := #["-lssl", "-lcrypto"]

/-- The base check executable: real exchanges against the package-local loopback peer, one line per
case, nonzero on a mismatch. It is a default target, so `lake build` elaborates it; compiling does
not run it, and `lake exe transport-std-check` does. -/
@[default_target]
lean_exe «transport-std-check» where
  root := `Main
  srcDir := "check"
  moreLinkArgs := opensslLinkArgs

/-- The runtime check executable: the deadline, cancellation and TLS cases against package-local
loopback peers. It is a default target, so `lake build` elaborates it; compiling does not run it,
and `lake exe transport-std-runtime-check` does. -/
@[default_target]
lean_exe «transport-std-runtime-check» where
  root := `Runtime
  srcDir := "check"
  moreLinkArgs := opensslLinkArgs

/-- The h2 carrier check executable: one focused loopback adapter check against the tracked H2
peer. It is a default target, so `lake build` elaborates it; compiling does not run it, and
`lake exe transport-std-h2-carrier-check` does. -/
@[default_target]
lean_exe «transport-std-h2-carrier-check» where
  root := `H2CarrierCheck
  srcDir := "check"
  moreLinkArgs := opensslLinkArgs

/-- The TLS server-name override contract executable: TransportStd direct and Client rows against
runtime-certified loopback peers. -/
lean_exe «transport-std-tls-server-name-contract» where
  root := `TlsServerNameContract
  srcDir := "check"
  moreLinkArgs := opensslLinkArgs

/-- The deferred BodySource HTTPS contract executable: loopback capture peer rows across the
16 KiB TLS record boundary and controls. It is a default target, so `lake build` elaborates it;
compiling does not run it, and `lake exe transport-std-bodysource-contract` does. -/
@[default_target]
lean_exe «transport-std-bodysource-contract» where
  root := `BodySourceContract
  srcDir := "check"
  moreLinkArgs := opensslLinkArgs
