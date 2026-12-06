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

These files exist only for those tests. Do not reuse the CA, certificate, or private key for any
other test, service, or production endpoint; the committed key authenticates nothing beyond this
loopback handshake.
