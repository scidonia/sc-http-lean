# transport-curl

> **Deprecated.** This package is frozen: it receives no further updates and is scheduled for
> removal. Its only remaining capability is HTTP/2 through curl; native HTTP/2 is tracked in
> scidonia/sc-http-lean#19 and is needed for gRPC. New code uses `transport-std` or
> `transport-leanin`. If a change to the shared engine or wire layer breaks this package, it is
> removed rather than repaired.

The curl process engine for the HTTP client: one exchange is one `curl` process whose response
head and body arrive through files. It is the fallback for HTTP/2 and for peers a native adapter
cannot serve.

The library adapts that process to the shared values. `TransportCurl.exchange` takes an
`Http.Request` and returns a complete `Http.Response`; `TransportCurl.Error` is this engine's
typed failure; `TransportCurl.command?` renders the argv for inspection without starting a
process.

## Whole responses only

`exchange` waits for its curl process to exit and then returns one complete `Http.Response`.
That is this adapter's process lifecycle and API, not a limit of curl. This command does not
request `--no-buffer`, so curl may buffer writes to the `-o` file; regardless, the engine starts
curl with stdout discarded and does not open the body file until `child.wait` returns.
The `-D` dump is parsed for the final non-informational head only, so trailing fields after
the body are not surfaced either.

Native transports expose body and trailer increments from a live handle, though their APIs differ.
`transport-leanin` returns an `Http.StreamResponse` and pulls `Http.StreamPiece` values (`data`
and `trailers`); `transport-std` emits `Event.head`, `Event.body`, `Event.trailers`, and
`Event.complete`. This package exposes neither event surface. Matching them requires a distinct
streaming entry point with a different process lifecycle — reading body bytes while curl runs,
returning them incrementally, and defining cancellation and cleanup for a live process — rather
than a change to the whole-response exchange. Use a native adapter when streaming or cancellation
is required.

## API

| Entry point | Purpose |
| --- | --- |
| `exchange : Config → Request → IO (Except Error Response)` | Carry one request through one curl process and return the whole response, or the typed failure. |
| `command? : Config → Request → Paths → Except Error Command` | Render the full argv (`Command.executable` and `Command.args`) for inspection; writes nothing and starts nothing. |
| `classifyExit : Nat → String → Error` | Map curl's exit status and its stderr to the typed failure. |
| `validate : Request → Except Error Unit` | The pre-process refusals: URL, HEAD body, headers, chunked request body. |

`Config` carries the preferred `Protocol`, the deadline and connection timeout in milliseconds,
whether TLS verification is skipped, and the curl executable. `Error` distinguishes an
`invalidRequest`, a `connectionFailed`, an `exchangeFailed`, a `deadlineExceeded`, a
`protocolError`, and a `cleanupFailed`.

## Behaviour kept

- `--proto =https,http`, so a redirect or scheme rewrite cannot become a `file:` read, and
  `--tlsv1.2` as the TLS floor.
- `-sS -D <head>`, with `-o <body>` except for HEAD, which uses `-I`; protocol flags
  `--http1.1`, `--http2`, or `--http2-prior-knowledge`; `-k` when verification is skipped.
- `--max-time` and `--connect-timeout` in millisecond-to-second spelling (`1500` → `1.500`).
- The request body staged and sent with `--data-binary @<path>`.
- Caller `Content-Length`, `Transfer-Encoding`, `Expect`, and `Connection` fields suppressed; an
  empty `Expect:` always appended, and an empty `Content-Type:` appended only when a staged body
  would otherwise receive curl's own form content type.
- curl exit 28 is the deadline; 6 and 7 are connection failures; 35 and the SSL family
  (`51, 53, 54, 58, 59, 60, 64, 66, 77, 80, 82, 83, 90, 91`) are TLS exchange failures; every
  other non-zero code is an exchange failure carrying the last 400 characters of curl's stderr.
  The exit status is read before the header dump.
- curl's `-D` dump is parsed with `Http.Wire`; informational heads before the final response are
  skipped, and the final head's body framing is validated before the body is returned. The parser
  stops at that head, so trailing fields are not returned as a `StreamPiece.trailers` event.

Every temporary file the engine stages is removed after the exchange. A leftover file is
reported rather than hidden: after a failed exchange the failure is returned unchanged and the
path is printed to stderr; after a successful exchange the leftover path becomes
`cleanupFailed`.

## Build and check

Run every command through the repository flake; the shell provides the toolchain, `cc`, and
`curl`. From the repository root:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/transport-curl && lake build'
```

The check executable is a default target, so `lake build` compiles it; running it drives the
package-local loopback peer, so build the peer first with the dev shell's C compiler:

```bash
nix develop "path:$PWD" -c \
  cc -O2 -std=c11 -Wall -Wextra \
  -o packages/transport-curl/peer/transport-curl-peer \
  packages/transport-curl/peer/peer.c
```

Then, from the repository root:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-curl &&
  lake build &&
  lake exe transport-curl-check'
```

The peer binds `127.0.0.1` on an ephemeral port, prints `PORT <n>`, and serves one connection:
in `normal` mode it answers with `Content-Length` (echoing a request body, so binary request and
response bytes are exercised), and in `deadline` mode it stalls past the check's configured
deadline. The check starts and stops the peer itself, prints one line per case, and exits
non-zero on any mismatch. Override the peer path with the first argument or
`TRANSPORT_CURL_PEER`:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-curl &&
  lake exe transport-curl-check /absolute/path/to/transport-curl-peer'
```

The package's checks stay here; the repository conformance suite does not collect them.
