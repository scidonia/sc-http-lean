import Lake
open Lake DSL

/-!
The micro-benchmark package for the pure wire codecs: the HTTP/1.1 request-head parser, the
HTTP/2 frame codec, the HPACK encoder and decoder, and the HTTP/3 frame and QPACK codecs. Each
executable drives one fixed in-memory workload on a native binary and prints two separately
timed passes.

The pure-codec executables need only the root `http` package and link no adapter native
library; the serving-route executable drives the LeanIn adapter packages directly.
-/

package «bench» where
  version := v!"0.1.0"
  license := "Apache-2.0"
  fixedToolchain := true

/-- The pure package whose wire codecs the benchmarks drive directly. -/
require http from ".."

/-- The LeanIn HTTP/1.1 adapter whose shared pool the caller-owned `serveH1SinglePinnedBuffered` route requires. -/
require «transport-leanin» from "../packages/transport-leanin"

/-- The serving routes the server executable drives. -/
require «http-server-leanin» from "../packages/http-server-leanin"

/-- The RFC 6455 client the WebSocket benchmark drives over the upgrade route. -/
require «websocket-leanin» from "../packages/websocket-leanin"

/-- LeanIn is the concurrency runtime the adapter packages carry their exchange over, pinned to
the `v0.34.1` release tag. This package declares it directly so its manifest resolves the
inherited `leanin-core` package from its own LeanIn checkout in a clean tree. -/
require leanin from git "https://github.com/scidonia/leanin"@"v0.34.1"

/-- The shared timing harness. A `lean_exe` compiles only its root module, so the modules the
roots import are registered here as a library; the executable roots stay out of the library. -/
@[default_target]
lean_lib «bench-modules» where
  srcDir := "."
  roots := #[`Bench]

/-- HTTP/1.1 request-head parsing. -/
@[default_target]
lean_exe «bench-h1-head-parse» where
  root := `H1HeadParse
  srcDir := "."

/-- HTTP/2 frame header and frame decoding. -/
@[default_target]
lean_exe «bench-h2-frame-decode» where
  root := `H2FrameDecode
  srcDir := "."

/-- HPACK header-list encoding. -/
@[default_target]
lean_exe «bench-hpack-encode» where
  root := `HpackEncode
  srcDir := "."

/-- HPACK header-block decoding. -/
@[default_target]
lean_exe «bench-hpack-decode» where
  root := `HpackDecode
  srcDir := "."

/-- HTTP/3 frame header and frame decoding. -/
@[default_target]
lean_exe «bench-h3-frame-decode» where
  root := `H3FrameDecode
  srcDir := "."

/-- QPACK field-section decoding with static/literal and dynamic-insert workloads. -/
@[default_target]
lean_exe «bench-h3-qpack-decode» where
  root := `H3QpackDecode
  srcDir := "."

/-- QPACK field-section encoding with the static-table/literal-only encoder. -/
@[default_target]
lean_exe «bench-h3-qpack-encode» where
  root := `H3QpackEncode
  srcDir := "."

/-- The serving-route server executable: one mode per `{h1, h2} × {serveH1CarrierGroupPinnedStreaming, serveH1SinglePinnedBuffered,
serveH1CarrierGroupPinnedDispatch (1 and N workers)}` arm on loopback. It links the same native libraries as every
`http-server-leanin` check executable. -/
@[default_target]
lean_exe «bench-serving» where
  root := `ServeBench
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
/-- The server-side TLS serving-route server executable: one mode per `{h1,h2} × {cleartext,tls}`
arm on loopback, driving the public `serveH1CarrierGroupPinnedStreaming`,
`serveH2CarrierGroupPinnedStreamingInline`, `serveTlsH1CarrierGroupPinnedStreaming` and
`serveTlsH2CarrierGroupPinnedStreaming` routes. It links the same native libraries as every
`http-server-leanin` check executable. -/
lean_exe «bench-serve-tls» where
  root := `ServeTlsBench
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
/-- The server-side TLS serving benchmark client executable: one sequential client task on one
configured `TransportLeanin.Client` connection issuing bodyless `GET /` requests against a
`bench-serve-tls` process and validating each status, version and 200-byte body. -/
lean_exe «bench-tls-serving-client» where
  root := `TlsServeClientBench
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
/-- The outbound HTTP/2 dispatcher executable: streams/sec and per-stream latency over one pinned
connection to a `bench-serving --mode h2-carrier-group-pinned-streaming` peer, with a baseline arm and a
worker-0-contention arm alternating twice per run. It links the same native libraries as the
`transport-leanin` outbound session check executable. -/
@[default_target]
lean_exe «bench-dispatcher» where
  root := `DispatcherBench
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
/-- The WebSocket echo and throughput executable: upgrade, sequential message, concurrent
multi-connection binary echo, Socket+BufReader, and raw TCP ceiling arms against
`bench-serving --mode h1-carrier-group-pinned-streaming-upgrade` and the loopback raw echo peer. The concurrent arms take
`--connections`, `--in-flight`, and `--workers` options, each defaulting to `4`. -/
@[default_target]
lean_exe «bench-websocket» where
  root := `WebSocketBench
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
/-- The per-stream serving-cost decomposition executable: six component rows over the fixed
bodyless GET / workload plus cycle, throughput, and remainder rows against a
`bench-serving --mode h2-carrier-group-pinned-streaming` peer. It links the same native libraries as `bench-serving`. -/
@[default_target]
lean_exe «bench-h2-decomp» where
  root := `H2Decompose
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
/-- The HTTP/1.1 serving-cost decomposition executable: four component rows (`parse-head`,
`handler`, `response-encode`, `socket-write`) over the fixed bodyless `GET /` workload plus a warm
persistent keep-alive cycle and per-pass remainder rows against a
`bench-serving --mode h1-single-pinned-buffered` peer. It links the same native libraries as `bench-serving`. -/
@[default_target]
lean_exe «bench-h1-decomp» where
  root := `H1Decompose
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
/-- The bench-side stage analysis executable: parses the route's single-line stage dump and the raw
`h2load` output, reports per-stage p50/p99 and per-request crossing counts, and folds them into
the decomposition-v2 rows with their provenance labels. -/
@[default_target]
lean_exe «bench-h2-stage» where
  root := `H2StageAnalyze
  srcDir := "."
/-- The socket-write path micro-driver: times the same encoded fixed-response write stream to a
real draining loopback peer and to a draining peer on the host's non-loopback interface address. -/
@[default_target]
lean_exe «bench-socket-write» where
  root := `SocketWriteBench
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The H1-compatibility serving executable: drives `HttpServerLeanin.H1.serveConn` on the
caller-owned carrier loop with a fixed 200-byte keep-alive response, on loopback. -/
@[default_target]
lean_exe «bench-h1-compat» where
  root := `H1CompatBench
  srcDir := "."
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The bench-local proxy streaming consumer fixture module: the application pass-through
composition over the public streaming-sink routes and streaming client handles, plus the
four-cell benchmark driver entrypoint shared by the native executable and the driver template. -/
lean_lib «bench-proxy-fixture» where
  srcDir := "proxy"
  roots := #[`ProxyFixtureBench]

/-- The four-cell streaming proxy fixture benchmark executable: runs against the Node loopback
SSE upstream over `h1`/`h2` downstream and `h1`/`h2` upstream cells. It links the same native
libraries as the other serving targets. -/
lean_exe «bench-proxy-streaming» where
  root := `ProxyStreamingMain
  srcDir := "proxy"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
