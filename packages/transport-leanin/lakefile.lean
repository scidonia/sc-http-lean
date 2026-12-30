import Lake
open Lake DSL

/-!
The `transport-leanin` package: the HTTP/1.1 adapter over LeanIn's TCP and Unix-domain carriers
and the shared `sc-tls-lean` session.

`TransportLeanin` is the library and a default target. It carries one exchange over the TCP client
`Config.clientKind` selects — the owner-affine `LeanIn.Net.Tcp.PinnedClient` by default, whose
handle belongs to the carrier loop that connected it, or the ordinary `LeanIn.Net.Tcp.Client` —
while `Http.Engine` decides every wire outcome, and the `https` path drives a `Tls.Session` over
the same carrier seam. The formal
seam between the carrier's observations and the engine's inputs lives in
`TransportLeanin/Refinement.lean`, which imports only the pure HTTP package.

The peer-driven check is a non-default target: its root module is `check/Main.lean`, and a plain
`lake build` must not require a check driver to exist. Build it by name once its source is
present. LeanIn builds its `netuv` extern archive and `sc_tls` builds its `openssl` bridge
archive; Lake links a dependency's archives into an executable, so the executable names only the
system libraries those archives wrap.
-/

package «transport-leanin» where
  version := v!"0.18.1"
  description := "The HTTP/1.1 adapter over LeanIn's carrier and the shared TLS session."
  keywords := #["http", "transport", "leanin", "tls"]
  license := "Apache-2.0"
  fixedToolchain := true

/-- The shared HTTP package, whose values, wire codecs and exchange engine this adapter pumps. -/
require http from "../.."

/-- LeanIn is the concurrency runtime this adapter carries its exchange over, pinned to the `v0.37.0`
release tag. The carrier failure mapping keeps a cancellation and a deadline distinct in the detail
it reports, though both surface as `TransportLeanin.Error.connectFailed`. -/
require leanin from git "https://github.com/scidonia/leanin"@"v0.37.0"

/-- The shared TLS session, pinned to its release tag. It performs no transport I/O; this package
keeps the socket and feeds the session. -/
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"v0.9.0"

/-- The adapter library. The root module is `TransportLeanin`, and the submodule glob adds every
module under `TransportLeanin/`, the refinement module included. The check and peer sources stay
out of this target. `precompileModules := true` builds and loads the module precompilation
archive, because LeanIn 0.15 module files carry `@[extern]` opaques whose native implementation
lives in LeanIn's `netuv` and `pinned_cell` extern archives, which a plain olean build cannot
resolve. -/
@[default_target]
lean_lib TransportLeanin where
  globs := #[.one `TransportLeanin, .submodules `TransportLeanin]
  precompileModules := true

/-- The check driver: one exchange per case against the package-local loopback peer. Its root
module arrives with the check source, so it is not a default target and a plain build does not
require it. `-luv` is the libuv LeanIn's socket shim wraps; `-lssl -lcrypto` are the OpenSSL the
TLS session's bridge wraps. -/
lean_exe «transport-leanin-check» where
  root := `Main
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned HTTP/2 carrier behavior contract: one bodyless request over the owner-lane relays
against the package-local loopback peer in mode `mux-single`. Its root module arrives with the
check source, and the executable links the same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-h2-carrier-contract» where
  root := `H2CarrierContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned HTTP/2 pool session behavior contract: one bodyless request through
`h2Pool` → `Pool.toTransport` → `Session.openStream` over the owner-lane relays against the
package-local loopback peer in mode `mux-single`. Its root module arrives with the check source,
and the executable links the same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-h2-session-contract» where
  root := `H2SessionContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned HTTP/2 two-stream behavior contract: two bodyless GETs opened before either is
awaited through `h2Pool` → `Pool.toTransport` → `Session.openStream`, each handle reporting its
own stream identifier (1 and 3) and its own bound response over the owner-lane relays against the
nghttp2 loopback peer in mode `multi-stream`. Its root module arrives with the check source, and
the executable links the same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-h2-two-streams-contract» where
  root := `H2TwoStreamsContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
/-- The pinned HTTP/2 failure-scoping behavior contract: two concurrent bodyless streams over
`h2Pool` → `Pool.toTransport` → `Session.openStream`, the first row observing a peer RST_STREAM
code 7 as a typed transport failure on its own stream while the sibling completes, the second
observing a peer GOAWAY code 11 / last-stream 1 on both active handles. Its root module arrives
with the check source, and the executable links the same system libraries as
`transport-leanin-check`. -/
lean_exe «transport-leanin-h2-failure-scoping-contract» where
  root := `H2FailureScopingContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned HTTP/2 send-side credit-row behavior contract: a 70,000-octet bodySource upload
and a bodyless control over `h2Pool` → `Pool.toTransport` → `Session.openStream` under a zero
initial stream window, and two gated uploads sharing the connection credit, both answered only
after the peer validates every DATA frame against its credit rows. Its root module arrives with
the check source, and the executable links the same system libraries as
`transport-leanin-check`. -/
lean_exe «transport-leanin-h2-credit-row-contract» where
  root := `H2CreditRowContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned HTTP/2 outbound dispatcher behavior contract: owner-thread connect over a
bodyless GET yields the parsed 200/`ok` major-2 response on the handle `Outbound.Session.openStream`
returns and closes with `none`; an off-owner connect returns a typed error naming the carrier-loop
owner-thread precondition; and the two-stream-interleaved peer binds an owner-opened stream to its
own 200/`first-body` response while a non-owner OS thread opens and awaits the other stream to its
own 201/`second` response. Its root module arrives with the check source, and the executable links
the same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-h2-outbound-session-contract» where
  root := `H2OutboundSessionContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned HTTP/2 outbound lane-release behavior contract: the gated-consumer row keeps a
stream's application work parked behind a one-shot gate while the sibling completes and then lets
the gated consumer await its own handle; the owner-await row awaits one stream on the owner
thread and then waits on a non-owner sibling's completion promise without driving the lane, each
handle bound to its own parsed response, against the package-local lane-release loopback peer
(plaintext h2c, compiled separately with `-pthread` and no TLS library). Its root module arrives
with the check source; the executable links only the libuv archive LeanIn's carrier wraps. -/
lean_exe «transport-leanin-h2-outbound-lane-release-contract» where
  root := `H2OutboundLaneReleaseContract
  srcDir := "check"
  moreLinkArgs := #["-luv"]

/-- The pinned HTTP/2 outbound connection-loss behavior contract: against the package-local loss
loopback peer (plaintext h2c, compiled separately with `-pthread` and no TLS library) in modes
`loss-goaway`, `loss-eof`, `loss-abrupt`, and `loss-stall`, both active handles report the typed
`StreamFailure.connectionLost` constructor carrying the episode's cause detail, close reports the
episode's typed `Error.receiveFailed` note once and again on a second close, and a non-owner close
while the owner awaits a stalled stream fails the handle from the `.done` arm and returns `none`.
Its root module arrives with the check source; the executable links only the libuv archive
LeanIn's carrier wraps. -/
lean_exe «transport-leanin-h2-outbound-loss-contract» where
  root := `H2OutboundLossContract
  srcDir := "check"
  moreLinkArgs := #["-luv"]

/-- The pinned HTTP/2 outbound reset-scoping behavior contract: against the package-local loss
loopback peer (plaintext h2c, compiled separately with `-pthread` and no TLS library) in mode
`reset-scoping`, the first-arrived stream's handle reports the typed
`StreamFailure.transport`/`Error.receiveFailed` refusal rendered for `ProtocolError.reset 2`,
the sibling stream on the same session completes with its own 200/`ok` parsed response, and
`Session.close` returns `none`. Its root module arrives with the check source; the executable
links only the libuv archive LeanIn's carrier wraps. -/
lean_exe «transport-leanin-h2-outbound-reset-scoping-contract» where
  root := `H2OutboundResetScopingContract
  srcDir := "check"
  moreLinkArgs := #["-luv"]

/-- The pinned HTTP/2 outbound stream-signals behavior contract: against the package-local signal
loopback peer (plaintext h2c, compiled separately with `-pthread` and no TLS library) in modes
`signal-deadline` and `signal-cancel`, the signaled stream's handle reports the typed
`StreamFailure.deadline` or `StreamFailure.cancelled` outcome, the sibling stream on the same
session completes with its own 200/`ok` parsed response, the peer validates on the wire that
exactly the signaled stream receives one RST_STREAM carrying the CANCEL code (8) and exits 0, and
`Session.close` returns `none`. Its root module arrives with the check source; the executable
links only the libuv archive LeanIn's carrier wraps. -/
lean_exe «transport-leanin-h2-outbound-stream-signals-contract» where
  root := `H2OutboundStreamSignalsContract
  srcDir := "check"
  moreLinkArgs := #["-luv"]

/-- The pinned HTTP/2 outbound duplex-body behavior contract: against the package-local duplex
loopback peer (plaintext h2c, compiled separately with `-pthread` and no TLS library) in mode
`duplex-interleave`, a gated streamed request body keeps pulling while `DuplexHandle.read?`
delivers response DATA pieces `early` then `late` from the peer's interleaved exchange, the
handle completes with its assembled 200/`earlylate` response, the sibling completes its own
200/`ok` response, and the peer validates on the wire that request DATA arrived after response
DATA on the duplex stream and exits 0. Its root module arrives with the check source; the
executable links only the libuv archive LeanIn's carrier wraps. -/
lean_exe «transport-leanin-h2-outbound-duplex-contract» where
  root := `H2OutboundDuplexContract
  srcDir := "check"
  moreLinkArgs := #["-luv"]

/-- The pinned HTTP/2 outbound credit-bounded behavior contract: a streamed 70,000-octet upload
and a bodyless sibling under a zero initial stream window validated frame by frame by the shared
loopback peer in mode `zero-window-upload`, the same buffered upload as a guard, a streamed source
failure observed as `StreamFailure.refused` with its pull-stop discipline, and a post-close
bodySource refusal that pulls nothing. Its root module arrives with the check source, and the
executable links the same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-h2-outbound-credit-contract» where
  root := `H2OutboundCreditContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned HTTP/2 outbound profile-routing behavior contract: against the package-local
profile loopback peer (plaintext h2c, compiled separately with `-pthread` and no TLS library) in
mode `profile-routing`, two subscription streams opened before either is awaited deliver each
pushed response DATA payload to its own subscription's callback in wire order with no
cross-subscription contamination, both off the owner thread, each `await` reporting its own
assembled response while the peer validates the stream wiring on the wire. Its root module
arrives with the check source; the executable links only the libuv archive LeanIn's carrier
wraps. -/
lean_exe «transport-leanin-h2-outbound-profile-routing-contract» where
  root := `H2OutboundProfileRoutingContract
  srcDir := "check"
  moreLinkArgs := #["-luv"]

/-- The pinned HTTP/2 outbound profile fan-out behavior contract: against the package-local
profile loopback peer (plaintext h2c, compiled separately with `-pthread` and no TLS library) in
mode `profile-fanout`, one subscription's consumer parked inside its delivery callback does not
serialize at the connection lane: a sibling subscription's worker receives all its pushed messages
and its `await` completes while the parked consumer holds, and after release the parked
subscription receives its queued messages in wire order. Its root module arrives with the check
source; the executable links only the libuv archive LeanIn's carrier wraps. -/
lean_exe «transport-leanin-h2-outbound-profile-fanout-contract» where
  root := `H2OutboundProfileFanoutContract
  srcDir := "check"
  moreLinkArgs := #["-luv"]

/-- The pinned HTTP/2 outbound profile close behavior contract: against the package-local profile
loopback peer (plaintext h2c, compiled separately with `-pthread` and no TLS library) and the
reused loss and signal peers, a subscription's orderly `complete` close ends a streamed request
through the core's END_STREAM lifecycle while a bodyless or buffered subscription returns `.ok ()`
without a wire write, a second `complete` is benign, and peer reset, connection loss and caller
cancel retire subscriptions through the existing typed `StreamFailure` constructors while siblings
complete. Its root module arrives with the check source; the executable links only the libuv
archive LeanIn's carrier wraps. -/
lean_exe «transport-leanin-h2-outbound-profile-close-contract» where
  root := `H2OutboundProfileCloseContract
  srcDir := "check"
  moreLinkArgs := #["-luv"]

/-- The pinned connect-budget and resolver-order behavior contract: a controlled resolver over the
harness clock parks past a configured connect budget and the pinned HTTP/2 and ordinary HTTP/1.1
connects fail with the typed connect-deadline refusal at the budget instant, and a controlled
resolver serving a refused loopback address followed by the package-local loopback peer proves the
default h1 pinned route fails on the refusal alone and succeeds through the peer in resolver order.
Its root module arrives with the check source, and the executable links the same system libraries
as `transport-leanin-check`. -/
lean_exe «transport-leanin-connect-budget-contract» where
  root := `contracts.ConnectBudgetContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned connect-side resolution-race behavior contract: a parked resolver over the public
`TransportLeanin.connect` entry fails with the typed connect-deadline refusal without a socket, a
resolver delivering one loopback listener address completes the connect with a live pinned
connection, and the cancelled resolution child's cancellation and settlement are observed before
the typed deadline failure returns. Its root module arrives with the check source, and the
executable links the same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-connect-race-contract» where
  root := `ConnectResolutionRaceContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned send-side admission behavior contract: a gated source callback is entered before
its piece reaches the peer, a gated callback withholds further writes while the while-sending
route delivers the response head and leaves no queued byte beyond the prefix, and a source step
refusal surfaces at the public entry as the typed send failure. Its root module arrives with the
check source, and the executable links the same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-send-admission-contract» where
  root := `SendAdmissionContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned shared-pool raw-`IO.Error` rethrow behavior contract: through the public
`sharedPooledPool` entry, a caller-supplied resolver program throws a raw `IO.Error` and the
caller observes that exact error rethrown unchanged on its own channel. Its root module
arrives with the check source, and the executable links the same system libraries as
`transport-leanin-check`. -/
lean_exe «transport-leanin-pool-wait-contract» where
  root := `PoolWaitContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
/-- The pinned outbound HTTP/2 redirect-following behavior contract: against the package-local
redirect loopback peer (plaintext h2c, compiled separately with `-pthread` and no TLS library),
whose modes cover redirect chains and non-followable responses, cross-authority and origin rules
with resolver records, credential stripping and replay request records, and early-response shapes,
the `Outbound.connectRedirecting` route follows same-authority chains on one accepted connection,
returns capped or non-followable responses as-is, reports an unrepresentable `Location` carrying
the raw peer value, and records structural trace events bound to the next attempt's request URL.
Its root module arrives with the check source; the executable links only the libuv archive LeanIn's
carrier wraps. -/
lean_exe «transport-leanin-connect-redirect-contract» where
  root := `contracts.ConnectRedirectContract
  srcDir := "check"
  moreLinkArgs := #["-luv"]

/-- The pinned Unix-domain carrier behavior contract: a fixed-authority `Http.Session.Transport`
over a filesystem-path Unix socket, covering validation and canonical Host, fixed-length and
chunked exchanges, redirect and retry policy, bounded body refusal, owner-lane precondition, and
cancellation/deadline close semantics. Its root module arrives with the check source, and the
executable links the same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-unix-carrier-contract» where
  root := `UnixCarrierContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned client facade behavior contract: the loopback rows exercise the public
`TransportLeanin.Client` error/config vocabulary, the worker-bound standalone client and its
owner-bound stream handles, the HTTP/1.1 pool's queueing, growth, reuse, refusal and close
outcomes against a check-owned in-process loopback peer on `127.0.0.1`. Its root module arrives
with the check source, and the executable links the same system libraries as
`transport-leanin-check`. -/
lean_exe «transport-leanin-client-facade-contract» where
  root := `ClientFacadeContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned client telemetry behavior contract: loopback rows exercising the inert-by-default
client telemetry seam on `Standalone` and multi-worker `Client` over HTTP/1.1 and HTTP/2:
protocol hints, header preparation and injection per hop and attempt, retries, redirects, request
and response payload accounting, and terminal lifecycle outcomes. Its root module arrives with
the check source, and the executable links the same system libraries as
`transport-leanin-check`. -/
lean_exe «transport-leanin-client-telemetry-contract» where
  root := `ClientTelemetryContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned client HTTP/2 duplex receive-cancellation behavior contract: one public
`Standalone` connection carrying concurrent `.duplex` POST streams whose gated request
`BodySource` offers one non-empty piece per peer response burst, the caller consuming
`StreamHandle.next?`/`await` on the owner lane, and a same-run intact-burst bodyless control on a
fresh connection against the check-owned in-process loopback peer on `127.0.0.1`. Its root
module arrives with the check source, and the executable links the same system libraries as
`transport-leanin-check`. -/
lean_exe «transport-leanin-client-h2-duplex-receive-contract» where
  root := `ClientH2DuplexReceiveContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned non-retaining HTTP/1.1 client streaming behavior contract: the public
`TransportLeanin.Client` `Standalone`/`Client`/`OriginPool` routes drive `.streaming` responses
with `retainBody := false` and the default `{}` control against the check-owned in-process
loopback HTTP/1.1 peer on `127.0.0.1`, covering event order, empty-body await semantics,
`maxBodyBytes`, carrier reuse and close-on-abandon, multi-worker `OriginPool` sharing and typed
refusals. Its root module arrives with the check source, and the executable links the same
system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-client-non-retaining-stream-contract» where
  root := `ClientNonRetainingStreamContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned non-retaining HTTP/2 client streaming behavior contract: public
`TransportLeanin.Client` `Standalone`/`Client` routes drive HTTP/2 `.streaming` responses with
`retainBody := false` and the default `{}` retaining control against the check-owned in-process
loopback h2c peer on `127.0.0.1`, covering event order, empty piece/trailer omission, bounded
RSS, await semantics, cumulative `maxBodyBytes` refusal and reset scoping, connection reuse,
concurrent large-body/range-shaped streams with a paused consumer, and non-`.streaming`
refusals. Its root module arrives with the check source, and the executable links the same
system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-client-http2-non-retaining-contract» where
  root := `ClientHttp2NonRetainingContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned verified-TLS HTTP/2 client behavior contract: public `Standalone`, `Client` and
`OriginPool` rows against the strict OpenSSL loopback peer on `127.0.0.1`, the pure
`Negotiation` plan values, the ALPN/certificate/geometry refusals, multiplex reuse, reset and
GOAWAY scoping, zero-window upload credit, cancel/deadline scoping, truncation, and the
preserved HTTP/1.1 and cleartext h2c routes. Its root module arrives with the check source, and
the executable links the same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-tls-h2-client-contract» where
  root := `TlsH2ClientContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
/-- The pinned HTTP/2 retaining response-frame-budget behavior contract: the public
`TransportLeanin.Client` `Standalone`/`Client` routes drive an over-budget 16 MiB retaining
response and assert the typed budget refusal at streaming `next?`, streaming and await-only
`await`, and buffered `run`, connection/stream scoping with a replacement connection, an 8 MiB
retaining success control, and a 16 MiB non-retaining success control against the check-owned
in-process loopback h2c peer on `127.0.0.1`. Its root module arrives with the check source, and
the executable links the same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-client-h2-retaining-budget-contract» where
  root := `ClientH2RetainingBudgetContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned HTTP/2 retaining body-bound behavior contract: the public
`TransportLeanin.Client` `Standalone`/`Client` `.streaming` routes drive incremental
`maxBodyBytes` refusal on the default retaining path, exact-bound success, padding/empty DATA,
coalescing, the 1,024-frame budget control, non-retaining control, reset/GOAWAY/cancel/deadline
scoping and an HTTP/1.1 preservation control against the check-owned in-process loopback peers
on `127.0.0.1`. Its root module arrives with the check source, and the executable links the same
system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-client-h2-retaining-body-bound-contract» where
  root := `ClientH2RetainingBodyBoundContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned HTTP/2 coalescing behavior contract: public `TransportLeanin.Client`
`Standalone`/`Client` `.streaming` streams with `coalesceChunkSize` set drive the check-owned
in-process loopback h2c peer on `127.0.0.1`, with a compact loopback HTTP/1.1 peer preserving
HTTP/1.1 behavior. Its root module arrives with the check source, and the executable links the
same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-client-h2-coalesce-contract» where
  root := `ClientH2CoalesceContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned HTTP/2 client receive-window behavior contract: public `TransportLeanin.Client`
configuration, validation and pool-key participation, the configured connection preface
(`INITIAL_WINDOW_SIZE` and stream-0 `WINDOW_UPDATE`), batched credit return, and many-stream
flow-control progress against the check-owned loopback peer on `127.0.0.1`. Its root module
arrives with the check source, and the executable links the same system libraries as
`transport-leanin-check`. -/
lean_exe «transport-leanin-client-h2-receive-window-contract» where
  root := `ClientH2ReceiveWindowContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned TLS server-name override behavior contract for the direct `https` routes: a
runtime-generated CA and DNS-name leaf over a loopback TLS peer, a recording resolver that serves
only `127.0.0.1`, and the public `openStream`, `openExchange`, `connect`, `Negotiation`, mTLS, and
refusal outcomes. Its root module arrives with the check source, and the executable links the
same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-tls-server-name-contract» where
  root := `TlsServerNameContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned TLS server-name override behavior contract for the public client facade: the
`Standalone`, `Client` and `OriginPool` routes over a loopback TLS peer for the five protocol/ALPN
modes, typed hostname, CA and invalid-override refusals, mTLS and default `none`, pure `PoolKey`
equality, and per-connection/SNI isolation and sharing. Its root module arrives with the check
source, and the executable links the same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-tls-server-name-client-contract» where
  root := `TlsServerNameClientContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The focused async shared-Executor embedding behavior contract: loopback TLS peers with
runtime-generated certificates on `127.0.0.1`, one shared multi-carrier executor, and the public
`TransportLeanin.Client`/`Standalone`/`StreamHandle` placement and owner-lane helpers. Its root
module arrives with the check source, and the executable links the same system libraries as
`transport-leanin-check`. -/
lean_exe «transport-leanin-async-embed-contract» where
  root := `AsyncEmbedContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned typed HTTP/2 protocol-cause behavior contract: public
`TransportLeanin.Client.Error` `streamProtocol`/`unprocessedFor?` values and public
`Standalone`/`StreamHandle` `unprocessed?`/`await` outcomes over the tracked loopback h2c peer
modes `two-stream-reset` and `two-stream-goaway`, with a retry budget of one attempt and
harness-clock controls. Its root module arrives with the check source, and the executable links
the same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-client-h2-protocol-error-contract» where
  root := `ClientH2ProtocolErrorContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The pinned HTTPS HTTP/2 streaming behavior contract: public
`TransportLeanin.Client` `Standalone`/`StreamHandle` `.streaming` requests with a gated
`Request.bodySource` and `options := { retainBody := false }` against the check-owned loopback
OpenSSL TLS peer selecting ALPN `h2`, with runtime-generated certificates outside the repository,
covering early bidirectional response, non-retaining credit timing and reuse, headers-only
responses, cancel/deadline scoping with a parked caller-owned body reader, and an interleaved
burst / TLS KeyUpdate probe. Its root module arrives with the check source, and the executable
links the same system libraries as `transport-leanin-check`. -/
lean_exe «transport-leanin-https-h2-streaming-contract» where
  root := `HttpsH2StreamingContract
  srcDir := "check"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
