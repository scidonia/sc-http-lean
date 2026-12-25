import Lake
open Lake DSL

/-
The `http-server-leanin` contract checks: native executables of their own Lake package inside
`check/contracts/`.

A contract executable links the LeanIn and `sc_tls` native archives, because LeanIn 0.15 module
files carry `@[extern]` opaques whose native implementation is compiled into their extern
archives. The outer package's default `lake build` does not build these targets, and the
contracts require the outer package, the shared `http` package and `transport-leanin` by path so
they always exercise the tree they live in.
-/

package «http-server-leanin-contracts» where
  version := v!"0.1.0"
  description := "Native contract checks for the http-server-leanin package."
  license := "Apache-2.0"
  fixedToolchain := true

/-- The package whose dispatch surface the contracts exercise. -/
require «http-server-leanin» from "../.."

/-- The shared HTTP package, whose request and response values the contracts use. -/
require «http» from "../../../.."

/-- The LeanIn HTTP adapter, carried into the closure for the package's route checks. -/
require «transport-leanin» from "../../../transport-leanin"

/-- LeanIn, pinned to the same v0.34.1 release tag as the outer package. -/
require leanin from git "https://github.com/scidonia/leanin"@"v0.34.1"

/-- The shared TLS session, pinned to the same v0.9.0 release tag as the outer package. Contract
modules that name `Tls.Server` types carry this pin directly. -/
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"v0.9.0"

/-- The C1 mailbox contract: a package consumer offers gated, queued, withheld and repeated jobs
to the bounded mailbox and observes the named construction refusals. It is not a default target
and links the same native libraries as the outer package's route checks. -/
lean_exe «http-server-leanin-c1-mailbox-contract» where
  root := `C1MailboxContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The C2 dispatch-inline contract: loopback keep-alive exchanges through the dispatched route's
inline selection record the serving lane per request, compare the client-observed sequence with
`serve`, pull the live request body cursor, and observe per-connection identity stability on two
carriers. It is not a default target and links the same native libraries. -/
lean_exe «http-server-leanin-c2-dispatch-inline-contract» where
  root := `C2DispatchInlineContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The C3 mailbox-dispatch contract: loopback exchanges through the dispatched route's mailbox
selection observe a gated handler off the connection's lane, capacity-1 withholding at the route,
keep-alive reuse, and a failing handler's connection-local containment. It is not a default
target and links the same native libraries. -/
lean_exe «http-server-leanin-c3-mailbox-dispatch-contract» where
  root := `C3MailboxDispatchContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The C4 admission contract: loopback exchanges through the dispatched route's accept-boundary
admission bound observe a refused connection's empty read-to-end and zero handler starts under
`admission? = some 1`, a later connection admitted after the first session ends with the refusal
in between consuming nothing, and two concurrent gated handlers admitted under the default
`admission? = none`. It is not a default target and links the same native libraries. -/
lean_exe «http-server-leanin-c4-admission-contract» where
  root := `C4AdmissionContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

lean_exe «http-server-leanin-d1-drain-contract» where
  root := `D1DispatchDrainContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The server and upgrade-channel pinned receive contract: loopback exchanges through the public
`serve`, `serveUpgrade`, `serveDispatchedWithReport` and `serveDispatched` routes and their
`UpgradeChannel` operations observe the typed head and body read outcomes, the route-carried
stop and deadline bounds on the public handler and channel surfaces, and the typed
`UpgradeChannel.recvWith?` outcomes. It is not a default target and links the same native
libraries. -/
lean_exe «http-server-leanin-server-pinned-recv-contract» where
  root := `ServerPinnedRecvContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H2 route pinned receive contract: loopback raw HTTP/2 exchanges through the public
`serveH2` route observe the route reader's per-call stop and deadline bounds through
`H2Options.readControls`, the typed `H2Failure` connection details delivered to the required
`onFailure` callback, and the default controls serving the handshake and one request on the wire.
It is not a default target and links the same native libraries. -/
lean_exe «http-server-leanin-h2-pinned-recv-contract» where
  root := `H2PinnedRecvContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

lean_exe «http-server-leanin-mailbox-lanehandoff-contract» where
  root := `MailboxLaneHandoffContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The route-matrix API contract: a downstream consumer loads the `HttpServerLeanin` module
environment and checks the canonical route matrix names, handler/control types, legacy aliases and
unchanged public names, reporting each assertion and failing when a canonical name is absent or a
type/telescope relation differs. It is not a default target and links the same native libraries. -/
lean_exe «http-server-leanin-route-matrix-api-contract» where
  root := `RouteMatrixApiContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
