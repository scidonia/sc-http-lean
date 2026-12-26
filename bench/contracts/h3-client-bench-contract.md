# HTTP/3 end-to-end client benchmark contract (H3B2, H3B3)

Scenario headings are the shape-contract register; the shell assertions live in
`bench/contracts/h3-client-bench-shape.sh`. The executable and runner are driven at
their process boundary over a tiny bounded loopback run; no measured latency,
throughput, CPU, RSS, or load value is asserted.

### H3B2 - executable and row grammar over a tiny bounded run

- **Actor:** a caller running the HTTP/3 client benchmark runner, which spawns the native
  `transport-quic-bench` peer and client over loopback.
- **Boundary:** the process boundary only: runner stdout, client stdout, peer process
  stdout summary, exit status, and raw output files under `--out`. No Lean private state
  is read, no source inspection happens inside the process, and no measured value is
  asserted.
- **Outcome:** a tiny bounded run exits 0 and emits the fixed-order meta block, exactly the
  declared scenario and arm rows in declared order with the documented key order and numeric
  formats, then the peer summary row. Deterministic count relations and per-scenario
  connection and handshake bindings hold, `execution=native`, and `pin_status` is derived
  from the lakefile pin and agrees between meta and rows. Same-run positive and negative
  parser controls prove the key-order, format, relation, and pin detectors before real
  output is inspected.

### H3B3 - runner CLI, refusal, artifact, and cleanup process contract

- **Actor:** a caller running `bench/scripts/run-h3-client-bench.sh` from the repository
  root inside the dev shell (or with `nix` available), including its help and invalid-CLI
  paths and a tiny bounded run.
- **Boundary:** script CLI arguments, stdout, stderr, exit status, files under `--out`,
  the default `--out` path, temporary work directory contents and removal, repository
  certificate absence, and leftover peer process visibility. No Lean private state and no
  measured value is read.
- **Outcome:** `--help` and `-h` exit 0 before any build or peer and create nothing;
  invalid options, unknown or empty scenario lists, invalid CPU lists, and malformed
  numeric options exit nonzero with a diagnostic before any build, peer, temporary
  directory, or `--out` directory. A tiny bounded run exits 0, emits the meta, row, and
  peer schema, writes exactly the documented raw files under an explicit `--out`, removes
  its temporary credentials and work directory, leaves no tracked certificate, and leaves
  no peer process. A default-path subset run writes the default output directory without
  touching pre-existing results and honours canonical subset select order. Same-run
  positive and negative controls prove the detectors before real inspection.
