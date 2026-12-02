# Test fixtures

Self-signed material used only by the loopback peer in `check/`: `ca.crt`, `server.crt`,
`server.key`, `untrusted.crt`.

`server.key` is public test data, not a credential — its certificate is never trusted outside the
checks, and nothing here is valid for any host. Do not reuse it anywhere else.
