# websocket-std

An RFC 6455 client over the `TransportStd` HTTP carrier. The package owns the connection: it
resolves, connects, performs the HTTP upgrade, and hands the still-open carrier to the frame layer.
It opens no socket and drives no TLS session of its own. An upgraded carrier remains owned by this
client; it is never pooled.

## Canonical session core

The client's frame, admission, close, and reassembly decisions live in the pure
`Http.WebSocket.Session` module under the root `http` package, shared with `websocket-leanin`.
That module has no I/O, carrier, or runtime types, and the `Http` import closure remains free of
`LeanIn`, `TransportLeanin`, and `Std.Async`. It owns the session state and transitions: pending
input, header validation, frame and reassembly steps, ping and deferred-pong ordering, read and
write admission, close admission and commit, peer-close observation and echo-once bookkeeping,
ended and closed flags, the neutral `Failure` mapping, and the socket-view read splitting.

`WebSocketStd.Client` holds a `Http.WebSocket.Session.State` plus its own promise cells and uses
the `Policy.exclusive` preset: one exclusive application writer with control writes queued
behind it, an absolute close-budget instant, no deferred-pong slot, a per-read deadline, and no
retained peer-close info. The adapter retains the private dispatcher, carrier I/O, deadlines and
teardown timing, mutex guarding, promise resolution, error construction, and the opaque client
handle; public behavior is unchanged. The session module's `CarrierOp` and outcome types name the
carrier read, write, release, and turn operations as pure data; the adapter calls the session
transitions directly rather than executing an operation interpreter.

Two pure contracts under `check/` pin this core: `SessionCoreContract.lean` exercises the
neutral transitions under both policies, and `SessionPolicyParityContract.lean` compares
`Policy.ordered` and `Policy.exclusive` on identical inputs to pin their shared outcomes and
their documented policy differences. From the repository root they run together with:

```bash
nix develop "path:$PWD" -c bash -c 'lake build Http && lake env lean --run packages/websocket-std/check/SessionCoreContract.lean && lake env lean --run packages/websocket-std/check/SessionPolicyParityContract.lean'
```

## Connecting

`WebSocketStd.connect config url` accepts a `ws://` or `wss://` URL. Success returns a
`WebSocketStd.Client`; failure returns a `WebSocketStd.ConnectFailure` carrying the phase that
failed and the original error as its cause. `ws` maps to the transport's `http` and `wss` to its
verified `https`, so the caller supplies only a URL and a configuration — never a stream or socket.

The upgrade request is written by `TransportStd.Connection.start`. The client accepts only a
validated `101`: HTTP/1.1, one `Upgrade: websocket` field, one `Connection` field carrying the
`Upgrade` token, and one `Sec-WebSocket-Accept` matching the request's key, with any selected
subprotocol echoed exactly. `TransportStd.Exchange.takeover?` then transfers the carrier, and the
bytes already read after the response head become the client's first input, so no frame byte read
during the upgrade is lost.

`WebSocketStd.Client`, `TransportStd.Connection`, and `TransportStd.Takeover` are capabilities
over private carrier state: `WebSocketStd.connect` issues the client, `Connection.start` uses the
carrier's handle, and `Exchange.takeover?` issues the takeover, and every library-issued handle
dispatches its operations through the library's private handler. A caller-authored value of one of
these types is not a library-issued object. A caller-authored value owns no raw
socket/connection/takeover of its own, so it cannot bypass admission or close; if it delegates, it
acts only through the library-issued handle's gated operations, not around them, and its own
results are its own. The write-admission and close guarantees therefore cover every operation that
reaches a carrier through a library-issued handle. The public operations keep their existing
signatures, and `Takeover.prefetched` remains the same pure observation.

A failed connect reports exactly one of three phases:

- `.setup` — URL and upgrade-request validation before any carrier work, and the carrier's name
  resolution and TCP connect. A setup deadline or cancellation observed before the carrier reaches
  the TLS phase is also `.setup`.
- `.tlsHandshake` — TLS session creation and handshake failures for `wss`, including certificate
  and hostname verification refusals, a truncated or otherwise failed handshake, an ALPN refusal,
  and a deadline or cancellation observed during the handshake.
- `.httpUpgrade` — every failure after the transport connection succeeds, including writing the
  upgrade request, reading and validating the response, and taking over the carrier.

`cause` is the unchanged `WebSocketStd.Error` for that failure: the same variant, the same message,
and the same rendering that other operations use. The failure renders as the phase name, `": "`,
and that cause rendering — for example `httpUpgrade: protocol: ...`. Inspect `failure.phase` to
branch on the stage and `failure.cause` for the typed details, including the `.transport` wrapper
and the `isTransport`, `isProtocol`, `isDeadlineExpired`, and `isCancelled` predicates.

TLS is the carrier's. For `wss`, the shared `sc_tls` session verifies the peer against the platform
trust store plus an optional caller CA file (`Config.transport.tlsCaFile`), always with hostname
verification; verification cannot be disabled here. `Config.transport.tlsServerName : Option String := none`
is the optional TLS server-name override for SNI and peer-certificate verification: when `some name`, TLS verification uses that valid DNS name while the URL authority still names the
resolution/connect address and the Upgrade `Host` header (`Host: <url-host>:<port>`); `none`
verifies the URL host as before. The override is never DNS-resolved: `Config.transport.resolver`
resolves only the URL authority, and the resolver/hosts workaround that mapped a certificate DNS
name to loopback is superseded. A valid name is a non-empty ASCII DNS hostname of dot-separated
labels of 1 to 63 letters, digits, or hyphens, each starting and ending with a letter or digit, at
most 253 bytes total, with no leading or trailing dot or empty label; IPv4 dotted-decimal matches,
while an IPv6 literal, whitespace or control/NUL characters, non-ASCII text, `_`, `:`, `/`, an
edge hyphen, an empty string, and overlong labels or names are invalid. An invalid `wss` override
is refused before any resolver lookup or socket as phase `.setup` with cause
`.transport (.tls .setup)`; a wrong override, or no override against a certificate that does not
name the URL host, is phase `.tlsHandshake` with cause `.transport (.tls .hostnameMismatch)`, an
untrusted or unreadable CA is phase `.tlsHandshake` with
cause `.transport (.tls .untrustedCa)` or `.caFile`, and mTLS client identity is unaffected. The
shared `sc_tls` pin is unchanged at `v0.9.0`. Such a TLS failure is phase `.tlsHandshake`, and
its `cause` is a `WebSocketStd.Error.transport` carrying the transport's own TLS cause (an
untrusted chain, a hostname mismatch, a truncated stream). An HTTP/WebSocket upgrade refusal — a
failed status, a malformed field, a bad accept value, or a response that does not switch protocols
— is phase `.httpUpgrade` with an `Error.protocol` cause; a carrier failure while writing the
request or reading the response keeps its `Error.transport` cause in that same phase. The carrier's
`transport.deadline` bounds the connect and the upgrade exchange; it does not survive the takeover.

## Using a client

```lean
import WebSocketStd

open WebSocketStd

def connectExample : IO Unit := do
  let config : Config := {
    transport := { tlsCaFile := some "/etc/ssl/certs/example-ca.pem" }
    subprotocol := some "chat"
    readDeadline := some (Std.Time.Millisecond.Offset.ofNat 30000)
    closeTimeout := some (Std.Time.Millisecond.Offset.ofNat 5000) }
  match ← connect config "wss://example.com/chat" with
  | .error failure =>
      IO.eprintln s!"connect failed during {failure.phase}: {failure.cause}"
  | .ok client => do
      match ← sendText client "hello" with
      | .error error => IO.eprintln s!"send failed: {error}"
      | .ok () => pure ()
      match ← receive? client with
      | .ok (some (.text value)) => IO.println s!"text: {value}"
      | .ok (some (.binary value)) => IO.println s!"binary: {value.size} bytes"
      | .ok (some (.close code reason)) =>
          IO.println s!"peer closed: {code} {reason}"
      | .ok none => IO.println "carrier ended cleanly"
      | .error error => IO.eprintln s!"receive failed: {error}"
      match ← close client with
      | .error error => IO.eprintln s!"close failed: {error}"
      | .ok () => pure ()
```

`sendText` writes one masked text frame and `sendBinary` one masked binary frame. An application
send is admitted only while the client has not committed a close and no other application send is
in flight; otherwise it returns `Error.busy` before encoding the frame or touching the carrier, and
the client's state and carrier are left unchanged. A client whose frame layer has ended without
either of those active admissions instead returns the typed closed transport failure
`.transport (.receiveFailed "the websocket client is closed")`. A send is allowed while an ordinary
receive is in flight. `receive?` returns one application message or close observation:

- `.text value` — a complete text message, validated as UTF-8 over the whole joined payload.
- `.binary value` — a complete binary message, reassembled byte for byte.
- `.close code reason` — the peer's Close frame. `receive?` answers it, echoes a Close, and
  releases the carrier; subsequent calls report `.ok none`.
- `.ok none` — the carrier ended cleanly before any Close frame.
- `.error` — a typed failure. The client is ended and the carrier is released once, and the
  failure is reported once. If a native write still holds the carrier, the release is refused and
  deferred rather than freeing the carrier under the writer, so the carrier's socket and TLS
  session stay retained until that writer returns. A later `close` retries that pre-teardown
  writer-busy refusal once the writer completes; a teardown that had already been reserved is
  instead sticky and is reported, not retried.

Fragmented messages are sequenced and reassembled in order, with a continuation only after an
initial text or binary frame. A ping is answered with a pong and a pong is consumed, in both the
receive and close paths. `Config.maxMessageBytes` (default 1 MiB) bounds the reassembled message and
`Config.maxMessageFragments` (default 65536) bounds its fragment count; both are judged from each
frame's header before its payload is awaited, and an exceeded bound is `Error.messageLimit` or
`Error.fragmentLimit`. A frame that breaks the message sequence is `Error.protocol`. One receive
may be in flight at a time; a second is `Error.busy` and leaves the carrier to the first. An
application send is admitted only while no other application send is in flight and the close
handshake has not committed, and `close` commits only when no application read or write is active.
Each refusal is `Error.busy` with nothing encoded, written, or reserved. A receive or send refused
because another such operation is in progress can be retried once it finishes; a send refused
because `close` has committed cannot proceed on that client.

## Deadlines and closing

`Config.readDeadline` bounds each carrier read after the takeover, measured from the moment that
read starts. It is not an exchange-wide budget, so time between reads does not count. An expired
read is surfaced as `Error.transport TransportStd.Error.deadlineExpired`.

`Config.closeTimeout` defaults to 5 seconds and is a single total budget for the close operation,
measured once when `close` starts. The Close frame write, every pong, every read waiting for the
peer's answering Close, and the final TLS `close_notify`/socket write-half shutdown all draw on
that same absolute budget without restarting it. A read is bounded by the shorter of the remaining
budget and `readDeadline`; a write and the final teardown wait are bounded by the remaining budget.
`none` waits with no total bound.

`close` commits the handshake in the same atomic admission decision as the application sends before
it writes its first Close frame. It commits only when no application read or write is active and no
other close has committed; otherwise it returns `Error.busy` without writing, reserving, releasing,
or ending anything, so the caller can retry once the active operation finishes. Once committed, an
application send returns `Error.busy` before encoding or touching the carrier, while the Close frame
and any pong the handshake writes remain allowed. A close handshake begun on a live client reports
success only after the peer's answering Close has been observed and the carrier release completed.
Once the frame layer has already ended, `close` skips the live handshake and requires no peer
Close: it returns success if the carrier is already released (a clean end-of-stream), or when this
call's own release attempt completes cleanly under its fresh budget. A receive failure may leave
the release for a later `close` once a live writer returns; otherwise the typed deferred,
deadline, or stored result is reported. It does not re-enter the handshake. A release refused
because a native writer still holds the carrier is retryable once that writer returns;
a teardown that was reserved and then failed is sticky, and a later `close` reports its
stored typed note rather than running the teardown again.

The bounded close and pong writes go through `TransportStd.Takeover.writeWith?`, whose deadline
bounds the caller's wait and returns `TransportStd.Error.deadlineExpired` as a value. A native write
cannot be interrupted: a write that outlasts its bound may continue in the background and retains
the carrier's socket and TLS session until it finishes. `Takeover.close` refuses to tear down the
carrier while that writer is still running; the client does not release the carrier under it. A
deadline result therefore does not mean the carrier is released or safe to write over again.
If the total deadline expires during final teardown, `close` returns a typed
`Error.transport TransportStd.Error.deadlineExpired` while the teardown task continues uncancelled.
The carrier and TLS session may therefore remain retained briefly after the deadline result; they
are not freed under the live teardown.

`Std.Async` exposes no close operation for a client socket (issue #14), so the client cannot eagerly
close its underlying socket when a deadline expires or an operation fails. Releasing the carrier is
a TLS `close_notify` and a socket write-half shutdown where those apply; the handle itself is left
to runtime finalization, not reclaimed by a call. The same limitation is why a refused upgrade
response whose exchange cannot be drained retires its reservation only through transport
finalization, and why a caller that abandons a client without closing it does not eagerly release
the socket.

## Failures

`connect` reports a `ConnectFailure`: its `phase` is the stage that failed (see Connecting) and its
`cause` is the `WebSocketStd.Error` described here. Every operation after a successful connect — an
application send, `receive?`, and `close` — reports that `Error` directly, so the variants below
are what a cause and those results both use.

`WebSocketStd.Error` keeps the transport's class visible: `.transport` wraps `TransportStd.Error`
(TLS, resolve, connect, send, receive, deadline, cancellation), `.protocol` is an RFC 6455 or
upgrade violation, `.messageLimit` and `.fragmentLimit` are the configured bounds, `.busy` is the
local admission refusal for a conflicting receive, application send, or committed close, and
`.cleanupFailed` carries the failure that ended the operation together with the transport failure
from releasing the carrier, keeping both causes. Predicates such as `isProtocol`, `isTransport`,
`isDeadlineExpired`, and `isCancelled` read through that compound.

## Build and check

The TLS server-name override contract `websocket-std-tls-server-name-contract`
(`check/TlsServerNameWssContract.lean`, root module `TlsServerNameWssContract`,
`srcDir := "check"`; loopback peer `check/TlsServerNameWssPeer.c`) is a native executable target
linking `-lssl -lcrypto`; build and run it by name from the package directory. It requires
`WEBSOCKET_STD_TLS_SERVER_NAME_PEER` and `WEBSOCKET_STD_TLS_SERVER_NAME_CERTS`; the certificate
material is generated at run time with `openssl` in a temporary directory outside the repository
(a CA, an untrusted CA, a server leaf with `SAN DNS:service.example.test,DNS:alt.example.test,DNS:localhost`,
and a client CA and identity for mTLS), and the peer binds only `127.0.0.1`. Its seven rows are
`wss-override-upgrade-and-echo`, `wss-no-override-hostname-mismatch`,
`wss-wrong-override-hostname-mismatch`, `wss-untrusted-ca-refusal`, `wss-invalid-override-setup`,
`wss-mtls-preserved` and `wss-default-none-preserved`; they assert typed `ConnectFailure` phases
and causes, the Upgrade `Host: 127.0.0.1:<port>` header, echo round-trip, peer-observed SNI and
client subject, and zero accepted sockets for invalid overrides. Each row prints `PASS <id>` or
`FAIL <id>: detail` and the executable exits nonzero on failure:

```bash
nix develop "path:$PWD" -c timeout --kill-after=1s 180s bash -c '
  set -e
  cd packages/websocket-std
  artifacts=$(mktemp -d /tmp/websocket-std-tls-server-name.XXXXXX)
  trap "rm -rf \"$artifacts\"" EXIT
  mkdir -p "$artifacts/certificates"; certs="$artifacts/certificates"
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/ca.key" -out "$certs/ca.crt" -days 2 -subj "/CN=websocket-std tls server-name CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/untrusted-ca.key" -out "$certs/untrusted-ca.crt" -days 2 -subj "/CN=websocket-std tls server-name untrusted CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client-ca.key" -out "$certs/client-ca.crt" -days 2 -subj "/CN=websocket-std tls server-name client CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
  openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/server.key" -out "$certs/server.csr" -subj "/CN=service.example.test"
  printf "subjectAltName=DNS:service.example.test,DNS:alt.example.test,DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n" > "$certs/server.ext"
  openssl x509 -req -in "$certs/server.csr" -CA "$certs/ca.crt" -CAkey "$certs/ca.key" -CAcreateserial -out "$certs/server.crt" -days 2 -sha256 -extfile "$certs/server.ext"
  openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client.key" -out "$certs/client.csr" -subj "/CN=websocket-std tls server-name client/O=Scidonia Check"
  printf "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n" > "$certs/client.ext"
  openssl x509 -req -in "$certs/client.csr" -CA "$certs/client-ca.crt" -CAkey "$certs/client-ca.key" -CAcreateserial -out "$certs/client.crt" -days 2 -sha256 -extfile "$certs/client.ext"
  cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/tls-server-name-wss-peer" check/TlsServerNameWssPeer.c -lssl -lcrypto
  lake build websocket-std-tls-server-name-contract
  WEBSOCKET_STD_TLS_SERVER_NAME_PEER="$artifacts/tls-server-name-wss-peer" WEBSOCKET_STD_TLS_SERVER_NAME_CERTS="$artifacts/certificates" lake exe websocket-std-tls-server-name-contract
'
```
