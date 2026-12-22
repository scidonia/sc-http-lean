import Lake
open Lake DSL

/-!
The repository conformance suite: one executable that drives the pure HTTP engine and policy,
and the `std` and `leanin` public routes and the one-stream HTTP/2 exchange, against the
tracked loopback fixture peers.

The suite is a package of its own because the root `http` package has no dependency on the
adapter packages, and the adapters' native externs (`sc-tls`'s OpenSSL bridge and LeanIn's
libuv shim) are linked only into executables. It requires the root package and each adapter by
path, so the suite always exercises the tree it lives in. The peer and the response fixtures
are repository files; the peer binary is compiled into a temporary directory at run time.
-/

package «http-suite» where
  version := v!"0.1.0"
  description :=
    "The HTTP conformance suite: engine, policy, the std and LeanIn public " ++
    "routes, and the one-stream HTTP/2 exchange."
  license := "Apache-2.0"
  fixedToolchain := true

/-- The pure package whose engine, wire codecs and policies the suite drives directly. -/
require http from "../.."

/-- The `Std.Async` adapter, exercised over a loopback socket. -/
require «transport-std» from "../../packages/transport-std"

/-- The LeanIn adapter, exercised over its TCP carrier with an injected harness clock. -/
require «transport-leanin» from "../../packages/transport-leanin"

/-- The RFC 6455 client over the LeanIn carrier. -/
require «websocket-leanin» from "../../packages/websocket-leanin"

/-- The RFC 6455 client over the `std` carrier, and its shared check cases. -/
require «websocket-std» from "../../packages/websocket-std"

/-- The LeanIn HTTP/1.1 server routes, exercised over loopback with a harness clock. -/
require «http-server-leanin» from "../../packages/http-server-leanin"

/-- LeanIn is the concurrency runtime the adapter packages carry their exchange over, pinned to
the `v0.29.2` release tag. This package declares it directly so its manifest resolves the
inherited `leanin-core` package from its own LeanIn checkout in a clean tree. -/
require leanin from git "https://github.com/scidonia/leanin"@"v0.29.2"

/-- The suite's own source modules. A `lean_exe` compiles only its root module, so the modules
the root imports are registered here as a library; without this the executable cannot resolve
`SuiteReport` or the case modules. `Main` stays the executable's root and is not a library root. -/
@[default_target]
lean_lib «http-suite-modules» where
  srcDir := "."
  roots := #[`SuiteReport, `Peer, `EngineCases, `StdCases, `LeaninCases,
    `H2Cases, `PoolPeer, `PoolCases, `WebSocketCases, `TracePair]

/-- The suite executable. `-luv` is LeanIn's libuv shim; `-lssl -lcrypto` are the OpenSSL
libraries the shared TLS bridge wraps. The suite compiles and starts its C fixture peer itself,
so no check source is built as a separate target. -/
@[default_target]
lean_exe «http-suite» where
  root := `Main
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
lean_exe «http-session-check» where
  root := `SessionCheck
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
/-- The focused `POOL5-leanin` conformance-row contract: spawns the built `http-suite`
executable from `tests/suite`, parses its per-case rows, and asserts that the process exits 0
and that exactly one row binds the case name `POOL5-leanin` to `PASS`. -/
lean_exe «http-pool5-contract» where
  root := `Pool5Contract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The focused M1 shape-oracle contract: the dispatcher lane-park pairing control, the divergent
rejection, the non-triviality witness rejection, and the pairing theorem's axiom report. -/
lean_exe «http-tracepair-contract» where
  root := `TracePairContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The focused connect-side resolution-race real-execution trace contract: the recording resolver
and public connect entry produce live traces for the deadline-expiry and lookup-win rows, paired
by the M1 shape oracle against the frozen base-execution reference traces, with a constructed
divergent control rejected. -/
lean_exe «http-racetrace-contract» where
  root := `RaceTraceContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The focused send-side admission real-execution trace contract: the gated source callbacks
and public exchange entry produce a live send-side crossing trace, paired by the M1 shape oracle
against the frozen base-execution reference trace, with a constructed divergent control
rejected. -/
lean_exe «http-sendtrace-contract» where
  root := `SendTraceContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The focused shared-pool real-execution trace contract: the injected resolver program's
callbacks and the public `sharedPooledPool` entry produce live value-returning and raw-error
crossing traces, paired by the M1 shape oracle against the frozen base-execution reference
traces, with a constructed divergent control rejected. -/
lean_exe «http-pooltrace-contract» where
  root := `PoolTraceContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The focused WebSocket error-mapping real-execution trace contract: one scripted-carrier
session produces a live successful-receive and mapped-transport-failure crossing trace, paired
by the M1 shape oracle against the frozen base-execution reference trace, with a constructed
divergent control rejected. -/
lean_exe «http-wstrace-contract» where
  root := `WsTraceContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
/-- The focused H1 machine-seam real-execution trace contract: the scheduled-branch rows and
the buffered-route IO-throw capture produce live crossing traces at the injectable clock,
client, handler and source boundaries, paired by the M1 shape oracle against the frozen
base-execution reference traces, with a constructed divergent control rejected. -/
lean_exe «http-h1trace-contract» where
  root := `H1TraceContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The focused HTTP/2 route real-execution trace contract: the interleaved concurrent streams,
the fragmented DATA gated pull under `.mailbox`, the `.inline` handler delivery, and the
stream-local pre-response failure produce live crossing traces at the client, handler, body-cursor
and failure-callback boundaries, paired by the M1 shape oracle against the frozen base-execution
reference traces, with a constructed divergent control rejected. -/
lean_exe «http-h2trace-contract» where
  root := `H2TraceContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The focused HTTP/2 check: every H2 case, the one-shot and multiplexer loopback rows included,
plus the verified TLS route cases, without the rest of the suite. -/
lean_exe «http-h2-check» where
  root := `H2Check
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The focused pooled-streaming check: the pooled stream cases and the W3 no-reuse control only. -/
lean_exe «http-pool-stream-check» where
  root := `PoolStreamCheck
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The focused Exchange spawn-shell real-execution trace contract: the gated send admission, the
source refusal, the before-body caller stop with its late resolution, and the caller stop during
an in-flight sending step produce live crossing traces at the source callbacks, caller-stop
controls and public exchange outcomes, paired by the M1 shape oracle against the frozen
base-execution reference traces, with a constructed divergent control rejected. -/
lean_exe «http-spawnshelltrace-contract» where
  root := `SpawnShellTraceContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The focused HTTP/2 response-pump real-execution trace contract: the gated lookahead pull, the
reset during a gated pull with a sibling response barrier, the source failure on the
connection-level path, and the head-only policy produce live crossing traces at the wire, source
callback, handler and failure-callback boundaries, paired by the M1 shape oracle against the
frozen base-execution reference traces, with a constructed divergent control rejected. -/
lean_exe «http-pumptrace-contract» where
  root := `PumpTraceContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The focused server-shell real-execution trace contract: the contained serveH1SinglePinnedBuffered failure
with continued service, the serveH1SinglePinnedBuffered callback error as the route error, the cancelled running
mailbox handler and the contained mailbox handler failure produce live crossing traces at the
public wire, handler, callback, route and report boundaries, paired by the M1 shape oracle against
the frozen base-execution reference traces, with a constructed divergent control rejected. -/
lean_exe «http-servershell-trace-contract» where
  root := `ServerShellTraceContract
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
