# `h2` fixture assets

Test-only material for the loopback HTTP/2 exchange cases under `tests/suite`:

- `ca.crt` is the dedicated certificate authority those cases add through `Config.tlsCaFile`.
- `server.crt` is the `localhost` server certificate `h2-peer.c` presents.
- `server.key` is the matching private key.
- `h2-peer.c` is the peer source; the cases compile it into a temporary directory, and it binds
  only to `127.0.0.1` on an ephemeral port. Its modes script one-shot exchange responses and the
  multiplexer cases: `two-stream-interleaved` interleaves two response streams on one accepted
  connection, `two-stream-cancel` and `two-stream-deadline` wait for the client's RST_STREAM
  before completing the surviving stream, `mux-single` serves one multiplexed request, and
  `settings-omit-max-frame` verifies that a later SETTINGS without MAX_FRAME_SIZE preserves the
  earlier negotiated limit.

  Three modes exercise flow control over a single loopback connection. Unless the mode's SETTINGS
  says otherwise, the peer starts with the protocol-default 65,535-octet connection and stream
  windows. They make no promise about the client's DATA segmentation, stream arrival order,
  fairness, or completion order; each mode checks only the credit, frame-size, and body rules its
  source scripts.

  - `zero-window-upload` advertises `SETTINGS_INITIAL_WINDOW_SIZE: 0`, so a submitted upload
    starts with no stream credit. The peer rejects DATA and holds that credit at zero until it has
    seen both the client's PING acknowledgement and a second bodyless request, then grants stream
    credit in 20,000-octet `WINDOW_UPDATE` steps, adding the next step only when the current one
    is consumed. The shared connection send window starts at the protocol-default 65,535 octets.
  - `mux-receive-window` sends a 70,000-octet response on one stream, filling the default
    65,535-octet connection and stream receive windows in four DATA frames (the first padded),
    then sends the final 4,465 octets only after the client has returned enough stream and
    connection credit before its PING acknowledgement. The application body is 69,992 octets.
  - `mux-interleaved-upload` reads a 70,000-octet body on stream 1 and a distinct 4,096-octet
    body on stream 3. It validates every DATA frame against the then-available shared connection
    credit, that stream's credit, and the 16,384-octet frame limit, and answers both streams only
    after their bodies end. It replenishes shared connection credit after the default 65,535
    octets are spent, in 1,024-octet steps, and replenishes each stream only when its own credit
    is spent.

These files exist only for those tests. Do not reuse the CA, certificate, or private key for any
other test, service, or production endpoint; the committed key authenticates nothing beyond this
loopback handshake.
