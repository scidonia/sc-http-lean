#!/usr/bin/env bash
# shellcheck disable=SC2329
# Client scaling harness with Node cluster and hyper runtime-thread parity anchors.
#
# Actor: a caller running this script from the repository root inside one dev-shell
# invocation. It validates the declared arms/protocols/workloads/options before any
# build or process start, builds anchor-hyper once (and the Lean adapter packages once
# when a LeanIn/TransportStd row is selected) unless --no-build, starts a fresh
# loopback anchor-hyper server peer per direct row, and runs one client row per
# selected arm/protocol/workload/round.
#
# Boundary: each peer's announced PORT, stdout/stderr and exit status; each client's
# stdout/stderr and exit status; delegated run-client-investigation.sh timing output
# (cinv-meta/cinv-timing rows and raw files under its --out); delegated
# run-client-perf.sh output (cperf-meta/cperf rows and raw files) for LeanIn/Std
# backpressure; node-cluster-client.mjs cscale/cscale-child rows; raw files under
# --out; this script's stdout/stderr and exit status; /proc/net/tcp, /proc/net/tcp6,
# /proc/<pid>/fd and /proc/loadavg observations. No client, server or runtime private
# state is named and no data-path relay is inserted.
#
# Backends and construction:
#   * LeanIn timing rows (lean-client-n1/n2/n4/n8, lean-standalone, lean-originpool;
#     workloads bodyless/small/upload/streaming/duplex/subscription/handshake) run the
#     owned driver template `bench/scripts/client-scaling-leanin-driver.lean` directly
#     against the per-row anchor-hyper peer. lean-client-n* distributes offered
#     concurrency across pinned worker lanes with workerCountFor(concurrency, workers, w)
#     concurrent timed loops per lane (standalone/originpool keep offered-concurrency
#     drive); native rows build a persistent scratch executable under untracked
#     `bench/results/client-scaling/native-build/leanin/` with Main.lean byte-copied
#     from the template, a generated lakefile/manifest (carrying the pinned adapter
#     manifest's inherited `«leanin-core»` entry when that pin declares it), copied
#     lean-toolchain and materialized .lake/packages/{leanin,sc_tls} verified against
#     manifest pins (including leanin-core when declared), and a
#     64-hex provenance fingerprint at .lake/cscale-provenance; matching provenance and
#     an executable binary reuse the cache without running lake build. Interpreted rows
#     run the template via `lake env lean --run` and need no native cache. --no-build
#     direct native rows require matching provenance, an executable binary and valid
#     materialized dependencies, and otherwise refuse before --out creation/peer start.
#     Raw outputs are .row (normalized cinv-timing), .client.out (driver stdout with one
#     cinv-client row), .client.err, .peer.out, .peer.err and .connections.samples, with
#     no .source.*, .children.row, .pidfile or <out>/source/<row-base>/ directory.
#     Worker threads of one LeanIn process share one process; per-worker connection
#     distribution is declared by construction (H1 workers*effective maxConnections, H2
#     one connection per worker; standalone/originpool one shared entry per worker) and
#     externally observed only at process/server total.
#   * std-standalone timing rows delegate to
#     `bench/scripts/run-client-investigation.sh timing [--native]` through its public
#     CLI and normalize the emitted cinv-timing row (source_harness=
#     run-client-investigation, delegated raw files with .source.out/.source.err and
#     source/<row-base>/).
#   * LeanIn/Std backpressure rows delegate to
#     `bench/scripts/run-client-perf.sh --workloads backpressure` with its fixed
#     bounded construction (H1 max_connections=1 concurrency=8; H2 max_connections=
#     default m=8 concurrency=1; pending_limit=64). LeanIn H2 validates a 98304-byte
#     (96 KiB) response prefix and cancels, below the production 1024-frame response
#     cap; those rows carry backpressure_prefix_bytes=98304 backpressure_cancel=true
#     and are not a full 256 KiB LeanIn H2 pass. Options conflicting with the fixed
#     delegated construction and --no-build on delegated backpressure rows are
#     refused before work.
#   * Node rows: node-h1/node-h2 run the single-process bench/anchor-node/client.mjs
#     directly; node-{h1,h2}-cluster-c1/c2/c4/c8 run the owned multi-process wrapper
#     bench/scripts/node-cluster-client.mjs, which forks existing
#     bench/anchor-node/client.mjs children and emits aggregate cscale plus per-child
#     cscale-child rows. Cluster offered concurrency is split floor/remainder across
#     the processes and must be at least processes; per-child connections default to
#     effective maxConnections for h1 and 1 for h2, total declared connections are the
#     sum over children.
#   * Loadgen ceiling rows (loadgen-anchor-h1/loadgen-anchor-h2) start the same
#     anchor-hyper server peer and run h2load against it over loopback: H1
#     `--h1 -c 1 -m 1 -D <seconds>`, H2 `-p h2c -m 8 -c 1 -D <seconds>`; they are
#     load-generator/anchor-server ceiling references, not client-vs-anchor rows.
#   * Hyper rows invoke bench/anchor-hyper --role client directly with runtime single
#     (workers=1) or multi --tokio-workers N. hyper-{h1,h2}-single-c2/c4/c8 scale the
#     explicit --connections pool at single runtime thread; hyper-{h1,h2}-multi-t1/
#     t2/t4/t8 set --tokio-workers N with connections matched to N by default;
#     --connections overrides the declaration for any hyper arm.
#   * Backpressure on node and hyper arms runs the anchor directly and validates the
#     full 256 KiB response (no LeanIn HTTP/2 frame-cap limit in those anchors).
#   * Workloads: bodyless small upload streaming duplex subscription handshake
#     backpressure. handshake peers serve bodyless; --handshake cold|reuse applies
#     only to workload handshake (default cold). duplex/subscription require h2.
#     std-standalone plans HTTP/1.1 only and supports bodyless/small/upload/handshake/
#     backpressure; h2, streaming, duplex and subscription are refused. h1 duplex and
#     subscription are refused for all arms. LeanIn duplex is refused on
#     lean-client-n4/n8 under the known HTTP/2 duplex receive-cancellation race
#     (#211); stable LeanIn duplex arms are lean-standalone, lean-client-n1,
#     lean-client-n2 and lean-originpool.
#
# Output schema:
#   cscale-meta lines in fixed key order first, then per scheduled row:
#     cscale round arm client execution protocol workload runtime workers
#       declared_workers processes clients connections max_connections m
#       concurrency pending_limit handshake warmup_s measure_s wall_s completed
#       failed busy req_s p50_ns p99_ns p50_agg p99_agg client_cpu_s server_cpu_s
#       cpu_construction load_before load_after peer_port pinning
#       declared_construction observed_connections_samples
#       observed_connections_min observed_connections_median
#       observed_connections_max observation_source observation_window duplex_211
#       backpressure_construction source_harness source_row
#       total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s
#       client_process_model client_role server_construction server_cpu_construction
#       match_class matched_against diagnostic_reason
#     [backpressure_prefix_bytes=98304 backpressure_cancel=true]  (LeanIn H2
#       delegated backpressure rows only, last after the tail keys)
#     cscale-child round arm slot pid status connections max_connections m
#       concurrency handshake warmup_s measure_s wall_s completed failed busy req_s
#       p50_ns p99_ns observed_connections_samples observed_connections_min
#       observed_connections_median observed_connections_max start_offset_ms
#       (one per Node cluster child, immediately after its aggregate cscale row)
#   Raw files under --out for each row base
#     round<r>-s<seq>-<arm>-<proto>-<workload>-mc<mc>-m<m>-c<conc>-<handshake>:
#     anchor rows: .row (cperf-client) .client.out .client.err .peer.out .peer.err
#       .connections.samples (no .source.*)
#     direct LeanIn timing rows: .row (cinv-timing) .client.out .client.err .peer.out
#       .peer.err .connections.samples (no .source.*, no .children.row, no .pidfile,
#       no source/ under <out>/source/)
#     delegated rows (std-standalone timing and C1 backpressure): .row
#       (cinv-timing/cperf) .source.out .source.err .peer.out .peer.err
#       .connections.samples plus source/ under <out>/source/
#     Node cluster rows: .row (wrapper cscale) .children.row .source.out .source.err
#       .peer.out .peer.err .pidfile (no .connections.samples)
#   metadata.txt under --out carries the cscale-meta lines plus raw topology,
#   affinity, cgroup quota, memory, loadavg, uname and toolchain sections.
#
# Options:
#   --matrix <default|matched>     matrix profile (default default)
#   --arm ARM | --arms LIST        arm or comma-separated arms (default all 35;
#                                  matched profile restricts to the 24 matched arms)
#   --protocol <h1|h2> | --protocols LIST  protocol filter for protocol-flexible arms
#   --workload WL | --workloads LIST       workload or comma-separated workloads
#                                  (default bodyless)
#   --handshake <cold|reuse>       handshake workload mode (default cold)
#   --workers N                    must match the arm's declared workers
#   --processes N                  must match the arm's declared processes
#   --tokio-workers N              must match a hyper multi arm's declared threads
#   --connections N                connection declaration for node/hyper rows;
#                                  for LeanIn/Std rows connections are derived and
#                                  a mismatching value is refused
#   --max-connections <default|n>  maxConnections (Single value or comma list sweep)
#   --m N                          concurrency per connection (h1 fixed 1, h2 default 8)
#   --clients N                    LeanIn client count (originpool 2, others 1)
#   --concurrency <n[,n...]>       offered concurrency (default 1; Node cluster
#                                  default processes and >= processes; LeanIn/Std
#                                  backpressure fixed 8 for h1 / 1 for h2)
#   --pending-limit N              LeanIn/Std pending limit (default max(64, concurrency));
#                                  anchor rows report pending_limit=concurrency
#   --warmup-seconds S             warmup seconds (default 2)
#   --measure-seconds S            measured window seconds (default 5)
#   --rounds N                     rounds, alternating forward/reverse (default 1)
#   --server-cpus LIST             taskset CPU list for peers
#   --client-cpus LIST             taskset CPU list for clients
#   --out DIR                      raw output directory (default bench/results/client-scaling)
#   --no-build                     skip anchor/package/direct native cache builds
#                                  (direct native LeanIn rows require an existing cache
#                                  with matching provenance, executable binary and
#                                  materialized dependencies; delegated std native rows
#                                  require the C2 native cache/provenance)
#   --native | --execution <native|interpreted>
#                                  LeanIn direct and delegated std timing execution
#                                  mode (default native; anchors are always prebuilt
#                                  binaries)
#   --observe-interval-ms N        connection sample interval ms (default 50)
#   -h, --help                     print this usage and exit 0
#
# Exit status: 0 on complete success; 1 on validation refusal, build failure or row
# failure; every refusal is a typed diagnostic on stderr before any work. Values are
# local development-loop observations, recorded and never asserted.
set -u

unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_COMMON_DIR

declared_arms=(lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  lean-standalone lean-originpool std-standalone
  node-h1 node-h2
  node-h1-cluster-c1 node-h1-cluster-c2 node-h1-cluster-c4 node-h1-cluster-c8
  node-h2-cluster-c1 node-h2-cluster-c2 node-h2-cluster-c4 node-h2-cluster-c8
  hyper-h1-single hyper-h1-single-c2 hyper-h1-single-c4 hyper-h1-single-c8
  hyper-h1-multi-t1 hyper-h1-multi-t2 hyper-h1-multi-t4 hyper-h1-multi-t8
  hyper-h2-single hyper-h2-single-c2 hyper-h2-single-c4 hyper-h2-single-c8
  hyper-h2-multi-t1 hyper-h2-multi-t2 hyper-h2-multi-t4 hyper-h2-multi-t8
  loadgen-anchor-h1 loadgen-anchor-h2)
declared_workloads=(bodyless small upload streaming duplex subscription handshake backpressure)
matched_arms=(lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  node-h1 node-h2
  node-h1-cluster-c2 node-h1-cluster-c4 node-h1-cluster-c8
  node-h2-cluster-c2 node-h2-cluster-c4 node-h2-cluster-c8
  hyper-h1-single hyper-h1-multi-t1 hyper-h1-multi-t2 hyper-h1-multi-t4 hyper-h1-multi-t8
  hyper-h2-single hyper-h2-multi-t1 hyper-h2-multi-t2 hyper-h2-multi-t4 hyper-h2-multi-t8
  loadgen-anchor-h1 loadgen-anchor-h2)

meta_keys=(timestamp host kernel arch nproc nproc_all nproc_usable cpu_model cpu_governor
  lscpu_architecture lscpu_cpu_online lscpu_threads_per_core lscpu_cores_per_socket
  lscpu_sockets lscpu_numa_nodes cpu_online cpus_allowed_list OMP_NUM_THREADS
  LEAN_NUM_THREADS RAYON_NUM_THREADS TOKIO_WORKER_THREADS cpu_quota
  usable_cpu_disclosure ram_total_mb ram_available_mb node_version cargo_version
  rustc_version hyper_version tokio_version lean_version lean_commit git_head
  leanin_pin sc_tls_pin pinning server_cpus client_cpus load_before load_after
  warmup_seconds measure_seconds rounds arms workloads protocols execution
  observation_interval_ms out_dir connection_observation duplex_211
  backpressure_construction cpu_quota_source matrix_profile matched_construction caveat)

cscale_keys=(round arm client execution protocol workload runtime workers
  declared_workers processes clients connections max_connections m concurrency
  pending_limit handshake warmup_s measure_s wall_s completed failed busy req_s
  p50_ns p99_ns p50_agg p99_agg client_cpu_s server_cpu_s cpu_construction
  load_before load_after peer_port pinning declared_construction
  observed_connections_samples observed_connections_min
  observed_connections_median observed_connections_max observation_source
  observation_window duplex_211 backpressure_construction source_harness
  source_row total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s
  client_process_model client_role server_construction server_cpu_construction
  match_class matched_against diagnostic_reason)

wrapper_cscale_keys=("${cscale_keys[@]:0:${#cscale_keys[@]}-11}")
child_keys=(round arm slot pid status connections max_connections m concurrency
  handshake warmup_s measure_s wall_s completed failed busy req_s p50_ns p99_ns
  observed_connections_samples observed_connections_min
  observed_connections_median observed_connections_max start_offset_ms)

row_keys=(client mode execution protocol workload arm runtime workers declared_workers
  connections max_connections m concurrency pending_limit handshake warmup_s measure_s
  requests wall_s completed failed busy req_s p50_ns p99_ns window_cpu_s
  pre_window_cpu_s total_cpu_s h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns
  h2_pull_total_ns run_p50_ns run_total_ns source_open_calls source_next_calls
  source_open_ns source_next_ns total_wall_s max_ns sampler_kind sampler_buckets
  task_count lane_loops)

leanin_dynlibs=(
  --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so
)

usage() {
  cat <<'EOF'
usage: bash bench/scripts/run-client-scaling.sh [OPTIONS]

Client scaling harness with LeanIn/TransportStd per-worker rows, Node single and
multi-process cluster anchors, and hyper single/multi runtime thread-parity arms.

Declared arms (35):
  lean-client-n1 lean-client-n2 lean-client-n4 lean-client-n8
  lean-standalone lean-originpool std-standalone
  node-h1 node-h2
  node-h1-cluster-c1 node-h1-cluster-c2 node-h1-cluster-c4 node-h1-cluster-c8
  node-h2-cluster-c1 node-h2-cluster-c2 node-h2-cluster-c4 node-h2-cluster-c8
  hyper-h1-single hyper-h1-single-c2 hyper-h1-single-c4 hyper-h1-single-c8
  hyper-h1-multi-t1 hyper-h1-multi-t2 hyper-h1-multi-t4 hyper-h1-multi-t8
  hyper-h2-single hyper-h2-single-c2 hyper-h2-single-c4 hyper-h2-single-c8
  hyper-h2-multi-t1 hyper-h2-multi-t2 hyper-h2-multi-t4 hyper-h2-multi-t8
  loadgen-anchor-h1 loadgen-anchor-h2

Declared workloads:
  bodyless small upload streaming duplex subscription handshake backpressure
  - duplex/subscription require protocol h2; --handshake cold|reuse applies only to
    workload handshake (default cold; peer serves bodyless).
  - std-standalone is HTTP/1.1 only and supports bodyless/small/upload/handshake/
    backpressure; h2, streaming, duplex and subscription are refused.
  - LeanIn duplex is refused on lean-client-n4/n8 under the known #211 HTTP/2
    duplex receive-cancellation race; stable arms are lean-standalone,
    lean-client-n1, lean-client-n2 and lean-originpool.
  - LeanIn/Std backpressure delegates to run-client-perf.sh's fixed bounded
    construction (h1 max_connections=1 concurrency=8; h2 max_connections=default
    m=8 concurrency=1; pending_limit=64). LeanIn h2 validates a 96 KiB prefix and
    cancels below the production 1024-frame response cap and is not a full 256 KiB
    pass; h2 rows carry backpressure_prefix_bytes=98304 backpressure_cancel=true.
  - Node/hyper anchors run backpressure against the full 256 KiB response.

Construction:
  declared_construction labels:
    leanin-h1-workers-x-effective-max-connections leanin-h2-one-connection-per-worker
    leanin-standalone-h1-pool leanin-standalone-h2-single
    leanin-originpool-h1-two-clients-shared-pool
    leanin-originpool-h2-two-clients-shared-single std-standalone-single-h1
    node-single-h1-effective-max-connections node-single-h2-connections
    node-cluster-h1-sum-of-child-connections
    node-cluster-h2-sum-of-child-connections
    hyper-h1-explicit-connection-pool hyper-h2-explicit-connection-pool
  observation_source: proc-net-tcp or node-cluster-client-proc;
  observation_window: client-run, peer-active or child-run;
  client_process_model: single-process-carrier-threads, single-process-client-facade,
    single-process-event-loop, multi-process-event-loops,
    single-process-current-thread-runtime, single-process-multi-thread-tokio-runtime or
    h2load-process;
  client_role: client-vs-anchor or loadgen-anchor-server-ceiling;
  server_cpu_construction: peer-proc-tree-invocation;
  match_class: matched-reference, diagnostic-only or ceiling-reference;
  cpu_construction: client-window-self (direct LeanIn, delegated std timing and perf
    non-backpressure, and single-process anchor/backpressure client window CPU),
    client-window-child-sum (Node cluster child window sum),
    loadgen-window-proc-tree (h2load measured-invocation proc-tree CPU) or
    std-invocation-proc-tree (delegated std backpressure external proc-tree CPU);
  wall_s is the measured window; client_cpu_s equals window_cpu_s on every row;
  duplex_211: not-applicable, stable-arm or anchor-unaffected;
  backpressure_construction: none, delegated-c1 or anchor-full-256KiB;
  source_harness: client-scaling-leanin-driver, run-client-investigation,
    run-client-perf, anchor-node-client, anchor-hyper-client,
    node-cluster-client or h2load.
  lean-client-nK: workers=K; h1 connections=K*effective max_connections, h2 one
    connection per worker; offered concurrency is distributed across pinned worker
    lanes with workerCountFor(concurrency, workers, w) concurrent timed loops per lane
    (standalone/originpool keep offered-concurrency drive);
    lean-standalone/lean-originpool: shared per-worker entry (h1 pool effective
    max_connections, h2 one connection; originpool clients=2).
  std-standalone: one h1 connection, max_connections=1.
  Direct LeanIn timing: lean-client-n1/n2/n4/n8, lean-standalone and lean-originpool
    run bench/scripts/client-scaling-leanin-driver.lean directly against the per-row
    peer (source_harness=client-scaling-leanin-driver). native builds/reuses a scratch
    executable under bench/results/client-scaling/native-build/leanin/ with Main.lean
    copied from the template, generated lakefile.lean/lake-manifest.json (carrying the
    pinned adapter manifest's inherited `«leanin-core»` entry when that pin declares it),
    copied lean-toolchain, materialized .lake/packages/{leanin,sc_tls} verified against
    the manifest pins (including leanin-core when declared) and a 64-hex provenance
    fingerprint at .lake/cscale-provenance;
    interpreted runs the template via lake env lean --run and needs no native cache.
    --no-build direct native rows require matching provenance, executable binary
    .lake/build/bin/cscale_leanin_driver and valid materialized dependencies, or
    refuse before --out creation/peer start. std-standalone timing rows remain
    delegated to run-client-investigation.sh (source_harness=run-client-investigation).
  node-h1/node-h2: one process; h1 connections=effective max_connections, h2 1.
  node-*-cluster-cN: N child processes; --concurrency is split floor/remainder across
    children and defaults to N (must be >= N); per-child connections default h1
    effective max_connections, h2 1; aggregate connections=sum child connections.
  hyper-*-single: runtime=single workers=1; -single-cK default connections=K;
    -multi-tK: runtime=multi --tokio-workers K, workers=K, default connections=K;
    --connections overrides the hyper declaration (must not exceed explicit
    --max-connections).

Options:
  --matrix <default|matched>      matrix profile (default default); matched defaults to
                                  bodyless, concurrency 8, both Lean protocols, and
                                  the 24 matched reference/ceiling arms
  --arm ARM | --arms LIST         arm or comma-separated arm subset (default all)
  --protocol <h1|h2> | --protocols LIST
                                  protocol filter (lean default h1; node/hyper arms
                                  are protocol-specific and a conflict is refused)
  --workload WL | --workloads LIST
                                  workload or comma-separated subset (default bodyless)
  --handshake <cold|reuse>        mode for workload handshake (default cold)
  --workers N                     must match the arm's declared workers
  --processes N                   must match the arm's declared processes
  --tokio-workers N               must match a hyper multi arm's declared threads
  --connections N                 connection declaration for node/hyper rows; for
                                  LeanIn/Std rows a mismatching value is refused
  --max-connections <default|n>   maxConnections; comma-separated sweep accepted
  --m N                           per-connection concurrency (h1 fixed 1, h2 default 8)
  --clients N                     LeanIn clients (originpool 2, others 1)
  --concurrency <n[,n...]>        offered concurrency; comma-separated sweep accepted
                                  (default 1; node cluster default processes, >= processes;
                                  LeanIn/Std delegated backpressure fixed 8 h1 / 1 h2)
  --pending-limit N               LeanIn/Std pending limit (default max(64, concurrency));
                                  anchor rows report pending_limit=concurrency
  --warmup-seconds S              warmup seconds (default 2)
  --measure-seconds S             measured window seconds (default 5)
  --rounds N                      rounds, alternating forward/reverse (default 1)
  --server-cpus LIST              taskset CPU list for peers
  --client-cpus LIST              taskset CPU list for clients
  --out DIR                       raw output directory (default bench/results/client-scaling)
  --no-build                      skip anchor/package/direct native cache builds
                                  (direct native LeanIn rows require existing matching
                                  provenance, executable binary and materialized
                                  dependencies; delegated std native rows need the C2
                                  native cache/provenance; refused for delegated
                                  backpressure rows)
  --native | --execution <native|interpreted>
                                  LeanIn direct and delegated std timing execution
                                  mode (default native; anchor rows are prebuilt binaries)
  --observe-interval-ms N         connection sample interval ms (default 50)
  -h, --help                      print this usage and exit 0

Stdout schema:
  cscale-meta <key>=<value> lines in fixed key order:
    timestamp host kernel arch nproc nproc_all nproc_usable cpu_model cpu_governor
    lscpu_architecture lscpu_cpu_online lscpu_threads_per_core
    lscpu_cores_per_socket lscpu_sockets lscpu_numa_nodes cpu_online
    cpus_allowed_list OMP_NUM_THREADS LEAN_NUM_THREADS RAYON_NUM_THREADS
    TOKIO_WORKER_THREADS cpu_quota usable_cpu_disclosure ram_total_mb
    ram_available_mb node_version cargo_version rustc_version hyper_version
    tokio_version lean_version lean_commit git_head leanin_pin sc_tls_pin pinning
    server_cpus client_cpus load_before load_after warmup_seconds measure_seconds
    rounds arms workloads protocols execution observation_interval_ms out_dir
    connection_observation duplex_211 backpressure_construction cpu_quota_source
    matrix_profile matched_construction caveat
  then one cscale row per scheduled row in fixed key order:
    round arm client execution protocol workload runtime workers declared_workers
    processes clients connections max_connections m concurrency pending_limit
    handshake warmup_s measure_s wall_s completed failed busy req_s p50_ns p99_ns
    p50_agg p99_agg client_cpu_s server_cpu_s cpu_construction load_before
    load_after peer_port pinning declared_construction
    observed_connections_samples observed_connections_min
    observed_connections_median observed_connections_max observation_source
    observation_window duplex_211 backpressure_construction source_harness
    source_row total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s
    client_process_model client_role server_construction server_cpu_construction
    match_class matched_against diagnostic_reason
    plus backpressure_prefix_bytes=98304 backpressure_cancel=true after
    diagnostic_reason for LeanIn h2 delegated backpressure rows only.
  and immediately after a Node cluster aggregate cscale row, one cscale-child row per
  child in slot order 1..N with keys:
    round arm slot pid status connections max_connections m concurrency handshake
    warmup_s measure_s wall_s completed failed busy req_s p50_ns p99_ns
    observed_connections_samples observed_connections_min
    observed_connections_median observed_connections_max start_offset_ms
  Node cluster aggregate p50_ns/p99_ns are the completed-weighted mean of child
  percentiles (p50_agg=completed_weighted_mean, p99_agg=completed_weighted_mean),
  req_s is the sum of child req_s, wall_s is the maximum child wall_s, and children
  start independently without a barrier (start_offset_ms records spawn offsets).

Raw outputs under --out per row base
  round<r>-s<seq>-<arm>-<proto>-<workload>-mc<mc>-m<m>-c<conc>-<handshake>:
  - anchor rows: .row (cperf-client) .client.out .client.err .peer.out .peer.err
    .connections.samples (no .source.*); node/hyper/loadgen rows also consume a per-job
    ANCHOR_METRICS_DIR sidecar directory under the temporary work directory.
  - direct LeanIn timing rows: .row (normalized cinv-timing) .client.out (driver
    stdout with exactly one cinv-client row) .client.err .peer.out .peer.err
    .connections.samples (no .source.*, no .children.row, no .pidfile, no source/
    directory under <out>/source/).
  - delegated rows (std-standalone timing and C1 backpressure): .row
    (cinv-timing/cperf) .source.out .source.err .peer.out .peer.err
    .connections.samples plus a source directory under <out>/source/.
  - Node cluster rows: .row (wrapper cscale) .children.row .source.out .source.err
    .peer.out .peer.err .pidfile (no .connections.samples).
  metadata.txt carries the cscale-meta lines plus raw topology/affinity/cgroup/
  memory/loadavg/uname/toolchain sections.

Connection and CPU observations:
  Declared construction is carried by workers/declared_workers/processes/clients/
  connections/max_connections/m/concurrency and declared_construction. Externally
  observed counts come from /proc/net/tcp and /proc/net/tcp6 established loopback
  client-side connections (state 01, remote port=peer_port) sampled every
  --observe-interval-ms during the client run (or peer-active span for delegated rows)
  with upper median; Node cluster rows sample total and per-child /proc/<pid>/fd
  socket inodes in the wrapper. LeanIn worker threads share one process, so
  per-worker distribution is declared and observed only at process/server total; no
  data-path relay is used. wall_s is the measured window on every row; client_cpu_s
  equals window_cpu_s (CPU inside the measured window) on every row, with
  pre_window_cpu_s, total_cpu_s and total_wall_s exposed. Node and hyper anchors emit
  these through the opt-in ANCHOR_METRICS_DIR sidecar; the Node cluster row sums
  child window CPU and takes the maximum child total wall. server_cpu_s is the peer
  process-tree invocation CPU. Load uses the first field of /proc/loadavg. Values are
  local development-loop observations under the active affinity and cgroup CPU quota,
  not canonical reference-instance rows; re-measure when host, topology, quota,
  toolchain or construction changes.
EOF
}

fail() {
  printf 'FAIL run-client-scaling: %s\n' "$*" >&2
  exit 1
}

in_list() {
  local needle="$1" list="$2"
  [[ ",$list," == *",$needle,"* ]]
}

validate_name_list() {
  local label="$1" list="$2"
  shift 2
  [ -n "$list" ] || fail "$label list must not be empty"
  local -a parts=()
  IFS=',' read -r -a parts <<<"$list"
  local item candidate ok
  for item in "${parts[@]}"; do
    [ -n "$item" ] || fail "$label list contains an empty entry: $list"
    ok=0
    for candidate in "$@"; do
      if [ "$item" = "$candidate" ]; then ok=1; fi
    done
    [ "$ok" -eq 1 ] || fail "unknown $label entry: $item"
  done
}

validate_positive_int() {
  local flag="$1" value="$2"
  [[ $value =~ ^[0-9]{1,12}$ ]] || fail "$flag expects a positive integer, got: $value"
  [ "$((10#$value))" -ge 1 ] || fail "$flag must be at least 1, got: $value"
}

validate_nonnegative_int() {
  local flag="$1" value="$2"
  [[ $value =~ ^[0-9]{1,12}$ ]] || fail "$flag expects a nonnegative integer, got: $value"
}

validate_seconds() {
  local flag="$1" value="$2" positive="$3"
  [[ $value =~ ^[0-9]+([.][0-9]{1,3})?$ ]] || fail "$flag expects seconds, got: $value"
  if [ "$positive" = yes ]; then
    awk -v v="$value" 'BEGIN { exit !(v + 0 > 0) }' || fail "$flag must be positive, got: $value"
  fi
}

validate_cpu_list() {
  local flag="$1" value="$2"
  [[ $value =~ ^[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*$ ]] ||
    fail "$flag expects a CPU list such as 0-3 or 0,2, got: $value"
}

validate_pinning_pattern() {
  local value="$1"
  [ "$value" = "none" ] && return 0
  [[ $value == server=*";client="* ]] || return 1
  local rest="${value#server=}"
  local server_part="${rest%%;client=*}"
  local client_part="${rest#*;client=}"
  local allowed='^(none|[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*)$'
  [[ $server_part =~ $allowed ]] || return 1
  [[ $client_part =~ $allowed ]] || return 1
  return 0
}

three_decimal() {
  awk -v v="$1" 'BEGIN { printf "%.3f", v + 0 }'
}

now_uptime_seconds() {
  local value
  value="$(awk '{print $1}' /proc/uptime 2>/dev/null)"
  [[ $value =~ ^[0-9]+([.][0-9]+)?$ ]] || return 1
  printf '%s' "$value"
}

clean_meta() {
  local value="$1"
  value="${value//$'\n'/ }"
  value="${value//$'\r'/ }"
  value="$(printf '%s' "$value" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')"
  if [ -z "$value" ]; then value="unknown"; fi
  printf '%s' "$value"
}

loadavg_one() {
  local value
  value="$(awk '{print $1}' /proc/loadavg 2>/dev/null)"
  [[ $value =~ ^[0-9]+([.][0-9]+)?$ ]] || return 1
  printf '%s' "$value"
}

wait_for_exit_ticks() {
  local pid="$1" ticks="$2" i=0
  while [ "$i" -lt "$ticks" ]; do
    kill -0 "$pid" 2>/dev/null || return 0
    sleep 0.05
    i=$((i + 1))
  done
  return 1
}

proc_tree_ticks() {
  local root="$1"
  cat /proc/[0-9]*/stat 2>/dev/null | awk -v root="$root" '
    {
      line = $0
      pid = $1
      sub(/^.*\) /, "", line)
      n = split(line, f, " ")
      if (n < 13) next
      ppid[pid] = f[2] + 0
      ticks[pid] = (f[12] + f[13]) + 0
      seen[pid] = 1
    }
    END {
      total = 0
      roots = root + 0
      for (p in seen) {
        cur = p + 0
        hops = 0
        while (cur > 0 && hops < 64) {
          if (cur == roots) { total += ticks[p]; break }
          if (!(cur in ppid)) break
          cur = ppid[cur]
          hops++
        }
      }
      printf "%d\n", total
    }
  '
}

# ---------------------------------------------------------------------------
# Native LeanIn scratch cache helpers
# ---------------------------------------------------------------------------

manifest_field() {
  local file="$1" pkg="$2" field="$3"
  awk -v want="$pkg" -v field="$field" '
    BEGIN { RS = "}" }
    $0 ~ "\"name\": \"" want "\"" {
      if (match($0, "\"" field "\": \"[^\"]*\"")) {
        value = substr($0, RSTART, RLENGTH)
        sub("^\"" field "\": \"", "", value)
        sub(/"$/, "", value)
        print value
        exit
      }
    }
  ' "$file" 2>/dev/null
}

native_write_if_changed() {
  local target="$1" tmp
  tmp="$(mktemp "$leanin_native_dir/.lake/cscale-write.XXXXXX")" ||
    fail "could not create a temporary native write file under $leanin_native_dir/.lake"
  cat >"$tmp" || {
    rm -f "$tmp"
    fail "could not buffer $target"
  }
  if ! cmp -s "$tmp" "$target" 2>/dev/null; then
    cp "$tmp" "$target" || {
      rm -f "$tmp"
      fail "could not write $target"
    }
  fi
  rm -f "$tmp"
}

git_head_rev() {
  local dir="$1"
  env -u GIT_DIR -u GIT_WORK_TREE -u GIT_INDEX_FILE -u GIT_OBJECT_DIRECTORY \
    -u GIT_ALTERNATE_OBJECT_DIRECTORIES -u GIT_COMMON_DIR \
    git -C "$dir" rev-parse HEAD 2>/dev/null || true
}

git_dirty_tracked() {
  local dir="$1" status_output
  if ! status_output="$(env -u GIT_DIR -u GIT_WORK_TREE -u GIT_INDEX_FILE \
    -u GIT_OBJECT_DIRECTORY -u GIT_ALTERNATE_OBJECT_DIRECTORIES -u GIT_COMMON_DIR \
    git -C "$dir" status --porcelain --untracked-files=no 2>/dev/null)"; then
    return 2
  fi
  if [ -n "$status_output" ]; then
    return 1
  fi
  return 0
}

ensure_materialized_dep() {
  local label="$1" src="$2" dst="$3" want_rev="$4" required_subpath="${5:-}"
  [ -d "$src" ] ||
    fail "missing materialized dependency $label at $src for native build (expected manifest rev $want_rev)"
  local git_ok=0
  if command -v git >/dev/null 2>&1; then git_ok=1; fi
  if [ "$git_ok" -eq 1 ]; then
    local src_head
    src_head="$(git_head_rev "$src")"
    [[ $src_head =~ ^[0-9a-f]{40}$ ]] ||
      fail "materialized dependency $label at $src has no readable git HEAD (expected manifest rev $want_rev)"
    if [ "$src_head" != "$want_rev" ]; then
      fail "materialized dependency $label at $src HEAD $src_head does not match manifest rev $want_rev"
    fi
    local src_status
    git_dirty_tracked "$src"
    src_status=$?
    if [ "$src_status" -eq 2 ]; then
      fail "could not inspect tracked-file status of materialized dependency $label at $src (expected clean at manifest rev $want_rev)"
    fi
    if [ "$src_status" -ne 0 ]; then
      fail "materialized dependency $label at $src has modified tracked files (expected clean at manifest rev $want_rev)"
    fi
  fi
  if [ -n "$required_subpath" ] && [ ! -f "$src/$required_subpath" ]; then
    fail "materialized dependency $label at $src is missing $required_subpath (expected package files at manifest rev $want_rev)"
  fi
  if [ -d "$dst" ] && [ "$git_ok" -eq 1 ]; then
    local cached_head cached_status
    cached_head="$(git_head_rev "$dst")"
    if [ "$cached_head" != "$want_rev" ]; then
      rm -rf "$dst" ||
        fail "could not remove stale cached dependency $label at $dst (cached HEAD ${cached_head:-unreadable}, expected $want_rev)"
    else
      git_dirty_tracked "$dst"
      cached_status=$?
      if [ "$cached_status" -ne 0 ]; then
        rm -rf "$dst" ||
          fail "could not remove dirty cached dependency $label at $dst (expected clean tracked files at $want_rev)"
      fi
    fi
  fi
  if [ ! -d "$dst" ]; then
    mkdir -p "$(dirname "$dst")" || fail "could not create native scratch packages directory"
    cp -a "$src" "$dst" ||
      fail "could not copy materialized dependency $label from $src into native scratch package"
  fi
  if [ "$git_ok" -eq 1 ]; then
    local final_head final_status
    final_head="$(git_head_rev "$dst")"
    if [ "$final_head" != "$want_rev" ]; then
      fail "cached dependency $label at $dst HEAD ${final_head:-unreadable} does not match manifest rev $want_rev after refresh"
    fi
    git_dirty_tracked "$dst"
    final_status=$?
    if [ "$final_status" -eq 2 ]; then
      fail "could not inspect tracked-file status of cached dependency $label at $dst after refresh"
    fi
    if [ "$final_status" -ne 0 ]; then
      fail "cached dependency $label at $dst has modified tracked files after refresh (expected clean at manifest rev $want_rev)"
    fi
  fi
  if [ -n "$required_subpath" ] && [ ! -f "$dst/$required_subpath" ]; then
    fail "cached dependency $label at $dst is missing $required_subpath (expected package files at manifest rev $want_rev)"
  fi
}

verify_materialized_dep() {
  local label="$1" dst="$2" want_rev="$3" required_subpath="${4:-}"
  if [ ! -d "$dst" ]; then
    fail "missing materialized dependency $label at $dst for --no-build (expected manifest rev $want_rev; rerun without --no-build)"
  fi
  if command -v git >/dev/null 2>&1; then
    local head
    head="$(git_head_rev "$dst")"
    if [ "$head" != "$want_rev" ]; then
      fail "materialized dependency $label at $dst HEAD ${head:-unreadable} does not match manifest rev $want_rev (rerun without --no-build)"
    fi
    local status
    git_dirty_tracked "$dst"
    status=$?
    if [ "$status" -eq 2 ]; then
      fail "could not inspect tracked-file status of materialized dependency $label at $dst (expected clean at manifest rev $want_rev)"
    fi
    if [ "$status" -ne 0 ]; then
      fail "materialized dependency $label at $dst has modified tracked files (expected clean at manifest rev $want_rev; rerun without --no-build)"
    fi
  fi
  if [ -n "$required_subpath" ] && [ ! -f "$dst/$required_subpath" ]; then
    fail "materialized dependency $label at $dst is missing $required_subpath for --no-build (expected package files at manifest rev $want_rev; rerun without --no-build)"
  fi
}

leanin_native_provenance_fingerprint() {
  local pkg_dir="packages/transport-leanin"
  local transport_dir="$pkg_dir/TransportLeanin"
  local pkg_manifest="$pkg_dir/lake-manifest.json"
  local template="bench/scripts/client-scaling-leanin-driver.lean"
  local sc_tls_rev sc_tls_irev leanin_rev leanin_irev
  sc_tls_rev="$(manifest_field "$pkg_manifest" sc_tls rev)"
  sc_tls_irev="$(manifest_field "$pkg_manifest" sc_tls inputRev)"
  leanin_rev="$(manifest_field "$pkg_manifest" leanin rev)"
  leanin_irev="$(manifest_field "$pkg_manifest" leanin inputRev)"
  [ -n "$sc_tls_rev" ] && [ -n "$sc_tls_irev" ] &&
    [ -n "$leanin_rev" ] && [ -n "$leanin_irev" ] ||
    fail "could not read native provenance dependency pins from $pkg_manifest"
  [ -d "$transport_dir" ] || fail "native provenance input missing: $transport_dir"
  [ -f "$pkg_dir/lakefile.lean" ] || fail "native provenance input missing: $pkg_dir/lakefile.lean"
  [ -f "$pkg_manifest" ] || fail "native provenance input missing: $pkg_manifest"
  [ -d Http ] || fail "native provenance input missing: Http"
  [ -f lakefile.lean ] || fail "native provenance input missing: lakefile.lean"
  [ -f lake-manifest.json ] || fail "native provenance input missing: lake-manifest.json"
  [ -f lean-toolchain ] || fail "native provenance input missing: lean-toolchain"
  [ -f "$leanin_native_dir/Main.lean" ] || fail "native provenance input missing: $leanin_native_dir/Main.lean"
  [ -f "$leanin_native_dir/lakefile.lean" ] || fail "native provenance input missing: $leanin_native_dir/lakefile.lean"
  [ -f "$leanin_native_dir/lake-manifest.json" ] || fail "native provenance input missing: $leanin_native_dir/lake-manifest.json"
  [ -f "$leanin_native_dir/lean-toolchain" ] || fail "native provenance input missing: $leanin_native_dir/lean-toolchain"
  cmp -s "$template" "$leanin_native_dir/Main.lean" ||
    fail "native scratch Main.lean does not match $template"
  {
    printf 'schema=cscale-native-provenance-v1\n'
    printf 'build_recipe=cscale-native-lake-build-v1\n'
    printf 'kind=leanin\n'
    printf 'adapter=transport-leanin\n'
    printf 'template_sha256=%s\n' "$(sha256sum "$template" | awk '{print $1}')"
    printf 'main_sha256=%s\n' "$(sha256sum "$leanin_native_dir/Main.lean" | awk '{print $1}')"
    printf 'lean_toolchain_sha256=%s\n' "$(sha256sum lean-toolchain | awk '{print $1}')"
    printf 'root_lakefile_sha256=%s\n' "$(sha256sum lakefile.lean | awk '{print $1}')"
    printf 'root_manifest_sha256=%s\n' "$(sha256sum lake-manifest.json | awk '{print $1}')"
    printf 'root_lean_toolchain_sha256=%s\n' "$(sha256sum lean-toolchain | awk '{print $1}')"
    printf 'scratch_lean_toolchain_sha256=%s\n' "$(sha256sum "$leanin_native_dir/lean-toolchain" | awk '{print $1}')"
    printf 'scratch_lakefile_sha256=%s\n' "$(sha256sum "$leanin_native_dir/lakefile.lean" | awk '{print $1}')"
    printf 'scratch_manifest_sha256=%s\n' "$(sha256sum "$leanin_native_dir/lake-manifest.json" | awk '{print $1}')"
    printf 'pin:sc_tls:rev=%s\n' "$sc_tls_rev"
    printf 'pin:sc_tls:inputRev=%s\n' "$sc_tls_irev"
    printf 'pin:leanin:rev=%s\n' "$leanin_rev"
    printf 'pin:leanin:inputRev=%s\n' "$leanin_irev"
    {
      find "$transport_dir" -type f -name '*.lean' -print
      printf '%s\n' "$pkg_dir/lakefile.lean" "$pkg_manifest"
      if [ -f Http.lean ]; then printf '%s\n' Http.lean; fi
      find Http -type f -name '*.lean' -print
    } | LC_ALL=C sort -u | while IFS= read -r path; do
      sha256sum "$path"
    done
  } | sha256sum | awk '{print $1}'
}

prepare_leanin_native_driver() {
  leanin_native_dir="$leanin_native_build_root"
  leanin_native_bin="$leanin_native_dir/.lake/build/bin/cscale_leanin_driver"
  mkdir -p "$leanin_native_dir/.lake" ||
    fail "could not create native scratch directory $leanin_native_dir"

  if ! cmp -s lean-toolchain "$leanin_native_dir/lean-toolchain" 2>/dev/null; then
    cp lean-toolchain "$leanin_native_dir/lean-toolchain" ||
      fail "could not copy lean-toolchain into native scratch package"
  fi

  local template="bench/scripts/client-scaling-leanin-driver.lean"
  if ! cmp -s "$template" "$leanin_native_dir/Main.lean" 2>/dev/null; then
    cp "$template" "$leanin_native_dir/Main.lean" ||
      fail "could not copy $template into native scratch package"
  fi

  local pkg_manifest="packages/transport-leanin/lake-manifest.json"
  local adapter_path="../../../../../packages/transport-leanin"
  local sc_tls_rev sc_tls_irev leanin_rev leanin_irev
  local leanin_core_dir="" leanin_core_config="" leanin_core_required=""
  local leanin_core_rel="" leanin_core_entry=""
  sc_tls_rev="$(manifest_field "$pkg_manifest" sc_tls rev)"
  sc_tls_irev="$(manifest_field "$pkg_manifest" sc_tls inputRev)"
  leanin_rev="$(manifest_field "$pkg_manifest" leanin rev)"
  leanin_irev="$(manifest_field "$pkg_manifest" leanin inputRev)"
  [ -n "$sc_tls_rev" ] && [ -n "$sc_tls_irev" ] &&
    [ -n "$leanin_rev" ] && [ -n "$leanin_irev" ] ||
    fail "could not read leanin/sc_tls pin revisions from $pkg_manifest"
  leanin_core_dir="$(manifest_field "$pkg_manifest" '«leanin-core»' dir)"
  if [ -n "$leanin_core_dir" ]; then
    leanin_core_config="$(manifest_field "$pkg_manifest" '«leanin-core»' configFile)"
    if [ -z "$leanin_core_config" ]; then
      leanin_core_config="lakefile.lean"
    fi
    if [[ "$leanin_core_dir" == .lake/packages/leanin/* ]]; then
      leanin_core_rel="${leanin_core_dir#.lake/packages/leanin/}"
    fi
    if [ -n "$leanin_core_rel" ]; then
      leanin_core_required="$leanin_core_rel/lakefile.lean"
    else
      leanin_core_required="leanin-core/lakefile.lean"
    fi
    leanin_core_entry=",
  {\"type\": \"path\",
   \"scope\": \"\",
   \"name\": \"«leanin-core»\",
   \"manifestFile\": \"lake-manifest.json\",
   \"inherited\": true,
   \"dir\": \"$leanin_core_dir\",
   \"copy\": false,
   \"configFile\": \"$leanin_core_config\"}"
  fi

  native_write_if_changed "$leanin_native_dir/lakefile.lean" <<'EOF'
import Lake
open Lake DSL

package cscale_native_leanin where
  fixedToolchain := true

require «transport-leanin» from "../../../../../packages/transport-leanin"

lean_exe cscale_leanin_driver where
  root := `Main
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
EOF
  native_write_if_changed "$leanin_native_dir/lake-manifest.json" <<EOF
{"version": "1.3.0",
 "packagesDir": ".lake/packages",
 "packages":
 [{"type": "path",
   "scope": "",
   "name": "«transport-leanin»",
   "manifestFile": "lake-manifest.json",
   "inherited": false,
   "dir": "$adapter_path",
   "copy": false,
   "configFile": "lakefile.lean"},
  {"type": "path",
   "scope": "",
   "name": "http",
   "manifestFile": "lake-manifest.json",
   "inherited": true,
   "dir": "../../../../../",
   "copy": false,
   "configFile": "lakefile.lean"},
  {"url": "https://github.com/scidonia/sc-tls-lean.git",
   "type": "git",
   "subDir": null,
   "scope": "",
   "rev": "$sc_tls_rev",
   "name": "sc_tls",
   "manifestFile": "lake-manifest.json",
   "inputRev": "$sc_tls_irev",
   "inherited": true,
   "configFile": "lakefile.lean"},
  {"url": "https://github.com/scidonia/leanin",
   "type": "git",
   "subDir": null,
   "scope": "",
   "rev": "$leanin_rev",
   "name": "leanin",
   "manifestFile": "lake-manifest.json",
   "inputRev": "$leanin_irev",
   "inherited": true,
   "configFile": "lakefile.lean"}$leanin_core_entry],
 "name": "cscale_native_leanin",
 "lakeDir": ".lake",
 "fixedToolchain": true}
EOF

  if [ "$no_build" -eq 0 ]; then
    ensure_materialized_dep leanin "packages/transport-leanin/.lake/packages/leanin" \
      "$leanin_native_dir/.lake/packages/leanin" "$leanin_rev" "$leanin_core_required"
    ensure_materialized_dep sc_tls "packages/transport-leanin/.lake/packages/sc_tls" \
      "$leanin_native_dir/.lake/packages/sc_tls" "$sc_tls_rev"
  fi

  local current_provenance provenance_file stored_provenance provenance_tmp
  current_provenance="$(leanin_native_provenance_fingerprint)" ||
    fail "could not compute native provenance fingerprint for leanin"
  [[ $current_provenance =~ ^[0-9a-f]{64}$ ]] ||
    fail "native provenance fingerprint is not 64 lowercase hex digits: '$current_provenance'"
  provenance_file="$leanin_native_dir/.lake/cscale-provenance"
  if [ "$no_build" -eq 0 ]; then
    stored_provenance=""
    if [ -f "$provenance_file" ]; then
      stored_provenance="$(tr -d '[:space:]' <"$provenance_file" 2>/dev/null || true)"
    fi
    if [ "$stored_provenance" = "$current_provenance" ] && [ -x "$leanin_native_bin" ]; then
      return 0
    fi
    (cd "$leanin_native_dir" && timeout 600s lake build cscale_leanin_driver) >&2 ||
      fail "failed to build native LeanIn scaling driver under $leanin_native_dir"
    [ -x "$leanin_native_bin" ] ||
      fail "native driver binary missing at $leanin_native_bin after build"
    provenance_tmp="$(mktemp "$leanin_native_dir/.lake/cscale-provenance.XXXXXX")" ||
      fail "could not create temporary native provenance file"
    printf '%s\n' "$current_provenance" >"$provenance_tmp" || {
      rm -f "$provenance_tmp"
      fail "could not write native provenance file for leanin"
    }
    mv "$provenance_tmp" "$provenance_file" || {
      rm -f "$provenance_tmp"
      fail "could not persist native provenance file for leanin"
    }
  else
    stored_provenance=""
    if [ -f "$provenance_file" ]; then
      stored_provenance="$(tr -d '[:space:]' <"$provenance_file" 2>/dev/null || true)"
    fi
    if [ "$stored_provenance" != "$current_provenance" ]; then
      fail "native driver provenance does not match current template/toolchain/adapter/dependency inputs; rerun without --no-build"
    fi
    verify_materialized_dep leanin "$leanin_native_dir/.lake/packages/leanin" "$leanin_rev" \
      "$leanin_core_required"
    verify_materialized_dep sc_tls "$leanin_native_dir/.lake/packages/sc_tls" "$sc_tls_rev"
    [ -x "$leanin_native_bin" ] ||
      fail "native driver binary missing at $leanin_native_bin (build without --no-build or remove $leanin_native_dir for a clean rebuild)"
  fi
}

# ---------------------------------------------------------------------------
# Global state and cleanup
# ---------------------------------------------------------------------------

arms_arg="lean-client-n1,lean-client-n2,lean-client-n4,lean-client-n8,lean-standalone,lean-originpool,std-standalone,node-h1,node-h2,node-h1-cluster-c1,node-h1-cluster-c2,node-h1-cluster-c4,node-h1-cluster-c8,node-h2-cluster-c1,node-h2-cluster-c2,node-h2-cluster-c4,node-h2-cluster-c8,hyper-h1-single,hyper-h1-single-c2,hyper-h1-single-c4,hyper-h1-single-c8,hyper-h1-multi-t1,hyper-h1-multi-t2,hyper-h1-multi-t4,hyper-h1-multi-t8,hyper-h2-single,hyper-h2-single-c2,hyper-h2-single-c4,hyper-h2-single-c8,hyper-h2-multi-t1,hyper-h2-multi-t2,hyper-h2-multi-t4,hyper-h2-multi-t8,loadgen-anchor-h1,loadgen-anchor-h2"
arms_set=0
matrix_mode="default"
workloads_arg="bodyless"
protocols_arg=""
protocol_set=0
handshake_arg=""
handshake_set=0
workers_opt=""
workers_set=0
processes_opt=""
processes_set=0
tokio_opt=""
tokio_set=0
connections_opt=""
connections_set=0
maxconn_arg="default"
maxconn_set=0
m_opt=""
m_set=0
clients_opt=""
clients_set=0
concurrency_arg="unset"
concurrency_set=0
pending_opt=""
pending_set=0
warmup_seconds="2"
measure_seconds="5"
rounds="1"
server_cpus=""
client_cpus=""
out_dir="bench/results/client-scaling"
no_build=0
execution="native"
observe_interval_ms="50"
help_requested=0
leanin_native_build_root="bench/results/client-scaling/native-build/leanin"
leanin_native_dir=""
leanin_native_bin=""

work_dir=""
out_dir_abs=""
rows_tmp=""
anchor_bin="bench/anchor-hyper/target/release/anchor-hyper"
clk_tck=100
run_timestamp=""
expected_warmup3=""
expected_measure3=""
observe_sleep=""
pin_val="none"
run_load_before=""
run_load_after=""

server_pid=""
server_fd_open=0
client_pid=""
client_fd_open=0
delegated_pid=""
active_pidfile=""
sampler_pid=""
sampler_stop=""
sampler_file=""
peer_port=""
peer_server_runtime=""
peer_server_workers=""
peer_server_declared=""
peer_server_construction=""
ROW_BP_SUFFIX=0
declare -A ROW=()
declare -A CH=()
declare -A KV=()

cleanup() {
  set +e
  if [ -n "${sampler_stop:-}" ]; then
    touch "$sampler_stop" 2>/dev/null || true
  fi
  if [ -n "${sampler_pid:-}" ]; then
    kill "$sampler_pid" 2>/dev/null || true
    wait "$sampler_pid" 2>/dev/null || true
    sampler_pid=""
  fi
  if [ "$client_fd_open" -eq 1 ]; then
    exec 4>&-
    client_fd_open=0
  fi
  if [ "$server_fd_open" -eq 1 ]; then
    exec 3>&-
    server_fd_open=0
  fi
  if [ -n "${delegated_pid:-}" ]; then
    if kill -0 "$delegated_pid" 2>/dev/null; then kill "$delegated_pid" 2>/dev/null || true; fi
    wait "$delegated_pid" 2>/dev/null || true
    delegated_pid=""
  fi
  if [ -n "${client_pid:-}" ]; then
    if kill -0 "$client_pid" 2>/dev/null; then kill "$client_pid" 2>/dev/null || true; fi
    wait "$client_pid" 2>/dev/null || true
    client_pid=""
  fi
  if [ -n "${active_pidfile:-}" ] && [ -f "$active_pidfile" ]; then
    while read -r slot cpid; do
      if [[ ${cpid:-} =~ ^[1-9][0-9]*$ ]] && kill -0 "$cpid" 2>/dev/null; then
        kill "$cpid" 2>/dev/null || true
      fi
    done <"$active_pidfile"
    active_pidfile=""
  fi
  if [ -n "${server_pid:-}" ]; then
    if kill -0 "$server_pid" 2>/dev/null; then kill "$server_pid" 2>/dev/null || true; fi
    wait "$server_pid" 2>/dev/null || true
    server_pid=""
  fi
  sampler_stop=""
  sampler_file=""
  if [ -n "${work_dir:-}" ] && [ -d "$work_dir" ]; then
    rm -rf "$work_dir"
    work_dir=""
  fi
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

# ---------------------------------------------------------------------------
# Argument parsing
# ---------------------------------------------------------------------------

if [ "$#" -gt 0 ]; then
  normalized=()
  for arg in "$@"; do
    if [[ $arg == --*=* ]]; then
      normalized+=("${arg%%=*}" "${arg#*=}")
    else
      normalized+=("$arg")
    fi
  done
  set -- "${normalized[@]}"
fi

while [ "$#" -gt 0 ]; do
  case "$1" in
  -h | --help)
    help_requested=1
    shift
    ;;
  --arm | --arms | --protocol | --protocols | --workload | --workloads | --handshake | \
    --workers | --processes | --tokio-workers | --connections | --max-connections | --m | \
    --clients | --concurrency | --pending-limit | --warmup-seconds | --measure-seconds | \
    --rounds | --server-cpus | --client-cpus | --out | --execution | --observe-interval-ms | \
    --matrix)
    [ "$#" -ge 2 ] || fail "$1 expects a value"
    value="$2"
    case "$1" in
    --arm | --arms)
      arms_arg="$value"
      arms_set=1
      ;;
    --protocol | --protocols)
      protocols_arg="$value"
      protocol_set=1
      ;;
    --workload | --workloads) workloads_arg="$value" ;;
    --handshake)
      handshake_arg="$value"
      handshake_set=1
      ;;
    --workers)
      workers_opt="$value"
      workers_set=1
      ;;
    --processes)
      processes_opt="$value"
      processes_set=1
      ;;
    --tokio-workers)
      tokio_opt="$value"
      tokio_set=1
      ;;
    --connections)
      connections_opt="$value"
      connections_set=1
      ;;
    --max-connections)
      maxconn_arg="$value"
      maxconn_set=1
      ;;
    --m)
      m_opt="$value"
      m_set=1
      ;;
    --clients)
      clients_opt="$value"
      clients_set=1
      ;;
    --concurrency)
      concurrency_arg="$value"
      concurrency_set=1
      ;;
    --pending-limit)
      pending_opt="$value"
      pending_set=1
      ;;
    --warmup-seconds) warmup_seconds="$value" ;;
    --measure-seconds) measure_seconds="$value" ;;
    --rounds) rounds="$value" ;;
    --server-cpus) server_cpus="$value" ;;
    --client-cpus) client_cpus="$value" ;;
    --out) out_dir="$value" ;;
    --execution) execution="$value" ;;
    --observe-interval-ms) observe_interval_ms="$value" ;;
    --matrix) matrix_mode="$value" ;;
    esac
    shift 2
    ;;
  --no-build)
    no_build=1
    shift
    ;;
  --native)
    execution="native"
    shift
    ;;
  *)
    fail "unknown argument: $1"
    ;;
  esac
done

if [ "$help_requested" -eq 1 ]; then
  usage
  exit 0
fi

# ---------------------------------------------------------------------------
# Validate scalar options and selectors
# ---------------------------------------------------------------------------

case "$matrix_mode" in default | matched) ;; *) fail "--matrix expects default or matched, got: $matrix_mode" ;; esac
if [ "$matrix_mode" = "matched" ]; then
  if [ "$arms_set" -eq 1 ]; then
    validate_name_list "matched arm" "$arms_arg" "${matched_arms[@]}"
  else
    arms_arg="$(IFS=,; printf '%s' "${matched_arms[*]}")"
  fi
fi
validate_name_list "arm" "$arms_arg" "${declared_arms[@]}"
validate_name_list "workload" "$workloads_arg" "${declared_workloads[@]}"
if [ "$matrix_mode" = "matched" ]; then
  IFS=',' read -r -a matched_wl_tokens <<<"$workloads_arg"
  for token in "${matched_wl_tokens[@]}"; do
    [ "$token" = "bodyless" ] ||
      fail "matched matrix profile requires --workloads bodyless, got: $workloads_arg"
  done
fi
[ -n "$out_dir" ] || fail "--out must not be empty"
if [[ $out_dir =~ [[:space:]] ]]; then
  fail "--out must not contain whitespace: $out_dir"
fi
case "$execution" in native | interpreted) ;; *) fail "--execution expects native or interpreted, got: $execution" ;; esac
if [ "$handshake_set" -eq 1 ]; then
  case "$handshake_arg" in cold | reuse) ;; *) fail "--handshake expects cold or reuse, got: $handshake_arg" ;; esac
fi
if [ "$maxconn_set" -eq 1 ]; then
  [ -n "$maxconn_arg" ] || fail "--max-connections must not be empty"
fi
maxconn_list=()
if [ "$maxconn_set" -eq 1 ]; then
  IFS=',' read -r -a maxconn_tokens <<<"$maxconn_arg"
  for token in "${maxconn_tokens[@]}"; do
    [ -n "$token" ] || fail "--max-connections list contains an empty entry: $maxconn_arg"
    if [ "$token" = "default" ]; then
      maxconn_list+=("default")
    else
      validate_positive_int "--max-connections" "$token"
      maxconn_list+=("$((10#$token))")
    fi
  done
else
  maxconn_list=("default")
fi
concurrency_list=()
if [ "$concurrency_set" -eq 1 ]; then
  [ -n "$concurrency_arg" ] || fail "--concurrency must not be empty"
  IFS=',' read -r -a conc_tokens <<<"$concurrency_arg"
  for token in "${conc_tokens[@]}"; do
    [ -n "$token" ] || fail "--concurrency list contains an empty entry: $concurrency_arg"
    validate_positive_int "--concurrency" "$token"
    concurrency_list+=("$((10#$token))")
  done
elif [ "$matrix_mode" = "matched" ]; then
  concurrency_list=("8")
else
  concurrency_list=("unset")
fi
if [ "$workers_set" -eq 1 ]; then
  validate_positive_int "--workers" "$workers_opt"
  workers_opt=$((10#$workers_opt))
fi
if [ "$processes_set" -eq 1 ]; then
  validate_positive_int "--processes" "$processes_opt"
  processes_opt=$((10#$processes_opt))
fi
if [ "$tokio_set" -eq 1 ]; then
  validate_positive_int "--tokio-workers" "$tokio_opt"
  tokio_opt=$((10#$tokio_opt))
fi
if [ "$connections_set" -eq 1 ]; then
  validate_positive_int "--connections" "$connections_opt"
  connections_opt=$((10#$connections_opt))
fi
if [ "$m_set" -eq 1 ]; then
  validate_positive_int "--m" "$m_opt"
  m_opt=$((10#$m_opt))
fi
if [ "$clients_set" -eq 1 ]; then
  validate_positive_int "--clients" "$clients_opt"
  clients_opt=$((10#$clients_opt))
fi
if [ "$pending_set" -eq 1 ]; then
  validate_positive_int "--pending-limit" "$pending_opt"
  pending_opt=$((10#$pending_opt))
fi
validate_positive_int "--rounds" "$rounds"
rounds=$((10#$rounds))
validate_seconds "--warmup-seconds" "$warmup_seconds" no
validate_seconds "--measure-seconds" "$measure_seconds" yes
validate_positive_int "--observe-interval-ms" "$observe_interval_ms"
observe_interval_ms=$((10#$observe_interval_ms))
[ -n "$server_cpus" ] && validate_cpu_list "--server-cpus" "$server_cpus"
[ -n "$client_cpus" ] && validate_cpu_list "--client-cpus" "$client_cpus"
if [ -n "$server_cpus" ] || [ -n "$client_cpus" ]; then
  pin_val="server=${server_cpus:-none};client=${client_cpus:-none}"
else
  pin_val="none"
fi

protocol_list=()
if [ "$protocol_set" -eq 1 ]; then
  validate_name_list "protocol" "$protocols_arg" h1 h2
  IFS=',' read -r -a protocol_list <<<"$protocols_arg"
fi

selected_arms=()
for candidate in "${declared_arms[@]}"; do
  if in_list "$candidate" "$arms_arg"; then selected_arms+=("$candidate"); fi
done
selected_workloads=()
for candidate in "${declared_workloads[@]}"; do
  if in_list "$candidate" "$workloads_arg"; then selected_workloads+=("$candidate"); fi
done
[ "${#selected_arms[@]}" -gt 0 ] || fail "no declared arms selected"
[ "${#selected_workloads[@]}" -gt 0 ] || fail "no declared workloads selected"

# ---------------------------------------------------------------------------
# Build the declared rows (all validation happens before any build or run)
# ---------------------------------------------------------------------------

jobs=()

add_job() {
  # arm|proto|workload|server_wl|client|execution|runtime|workers|declared_workers|
  # processes|clients|connections|unit_connections|max_connections|m|concurrency|
  # pending_limit|handshake|tokio_workers|backend
  jobs+=("$1|$2|$3|$4|$5|$6|$7|$8|$9|${10}|${11}|${12}|${13}|${14}|${15}|${16}|${17}|${18}|${19}|${20}")
}

for arm in "${selected_arms[@]}"; do
  client=""
  runtime=""
  workers=""
  processes=""
  inherent_proto=""
  clients_default=1
  hyper_conn_default=1
  backend_kind=""
  case "$arm" in
  lean-client-n1)
    client=leanin
    runtime=leanin
    workers=1
    processes=1
    backend_kind=lean
    ;;
  lean-client-n2)
    client=leanin
    runtime=leanin
    workers=2
    processes=1
    backend_kind=lean
    ;;
  lean-client-n4)
    client=leanin
    runtime=leanin
    workers=4
    processes=1
    backend_kind=lean
    ;;
  lean-client-n8)
    client=leanin
    runtime=leanin
    workers=8
    processes=1
    backend_kind=lean
    ;;
  lean-standalone)
    client=leanin
    runtime=leanin
    workers=1
    processes=1
    backend_kind=lean
    ;;
  lean-originpool)
    client=leanin
    runtime=leanin
    workers=1
    processes=1
    clients_default=2
    backend_kind=lean
    ;;
  std-standalone)
    client=std
    runtime=std
    workers=1
    processes=1
    inherent_proto=h1
    backend_kind=lean
    ;;
  node-h1)
    client=node
    runtime=single
    workers=1
    processes=1
    inherent_proto=h1
    backend_kind=node-single
    ;;
  node-h2)
    client=node
    runtime=single
    workers=1
    processes=1
    inherent_proto=h2
    backend_kind=node-single
    ;;
  node-h1-cluster-c1 | node-h2-cluster-c1)
    client=node
    runtime=multi-process
    workers=1
    processes=1
    backend_kind=node-cluster
    if [ "$arm" = node-h1-cluster-c1 ]; then inherent_proto=h1; else inherent_proto=h2; fi
    ;;
  node-h1-cluster-c2 | node-h2-cluster-c2)
    client=node
    runtime=multi-process
    workers=2
    processes=2
    backend_kind=node-cluster
    if [ "$arm" = node-h1-cluster-c2 ]; then inherent_proto=h1; else inherent_proto=h2; fi
    ;;
  node-h1-cluster-c4 | node-h2-cluster-c4)
    client=node
    runtime=multi-process
    workers=4
    processes=4
    backend_kind=node-cluster
    if [ "$arm" = node-h1-cluster-c4 ]; then inherent_proto=h1; else inherent_proto=h2; fi
    ;;
  node-h1-cluster-c8 | node-h2-cluster-c8)
    client=node
    runtime=multi-process
    workers=8
    processes=8
    backend_kind=node-cluster
    if [ "$arm" = node-h1-cluster-c8 ]; then inherent_proto=h1; else inherent_proto=h2; fi
    ;;
  hyper-h1-single)
    client=hyper
    runtime=single
    workers=1
    processes=1
    inherent_proto=h1
    hyper_conn_default=1
    backend_kind=hyper
    ;;
  hyper-h1-single-c2)
    client=hyper
    runtime=single
    workers=1
    processes=1
    inherent_proto=h1
    hyper_conn_default=2
    backend_kind=hyper
    ;;
  hyper-h1-single-c4)
    client=hyper
    runtime=single
    workers=1
    processes=1
    inherent_proto=h1
    hyper_conn_default=4
    backend_kind=hyper
    ;;
  hyper-h1-single-c8)
    client=hyper
    runtime=single
    workers=1
    processes=1
    inherent_proto=h1
    hyper_conn_default=8
    backend_kind=hyper
    ;;
  hyper-h1-multi-t1)
    client=hyper
    runtime=multi
    workers=1
    processes=1
    inherent_proto=h1
    hyper_conn_default=1
    backend_kind=hyper
    ;;
  hyper-h1-multi-t2)
    client=hyper
    runtime=multi
    workers=2
    processes=1
    inherent_proto=h1
    hyper_conn_default=2
    backend_kind=hyper
    ;;
  hyper-h1-multi-t4)
    client=hyper
    runtime=multi
    workers=4
    processes=1
    inherent_proto=h1
    hyper_conn_default=4
    backend_kind=hyper
    ;;
  hyper-h1-multi-t8)
    client=hyper
    runtime=multi
    workers=8
    processes=1
    inherent_proto=h1
    hyper_conn_default=8
    backend_kind=hyper
    ;;
  hyper-h2-single)
    client=hyper
    runtime=single
    workers=1
    processes=1
    inherent_proto=h2
    hyper_conn_default=1
    backend_kind=hyper
    ;;
  hyper-h2-single-c2)
    client=hyper
    runtime=single
    workers=1
    processes=1
    inherent_proto=h2
    hyper_conn_default=2
    backend_kind=hyper
    ;;
  hyper-h2-single-c4)
    client=hyper
    runtime=single
    workers=1
    processes=1
    inherent_proto=h2
    hyper_conn_default=4
    backend_kind=hyper
    ;;
  hyper-h2-single-c8)
    client=hyper
    runtime=single
    workers=1
    processes=1
    inherent_proto=h2
    hyper_conn_default=8
    backend_kind=hyper
    ;;
  hyper-h2-multi-t1)
    client=hyper
    runtime=multi
    workers=1
    processes=1
    inherent_proto=h2
    hyper_conn_default=1
    backend_kind=hyper
    ;;
  hyper-h2-multi-t2)
    client=hyper
    runtime=multi
    workers=2
    processes=1
    inherent_proto=h2
    hyper_conn_default=2
    backend_kind=hyper
    ;;
  hyper-h2-multi-t4)
    client=hyper
    runtime=multi
    workers=4
    processes=1
    inherent_proto=h2
    hyper_conn_default=4
    backend_kind=hyper
    ;;
  hyper-h2-multi-t8)
    client=hyper
    runtime=multi
    workers=8
    processes=1
    inherent_proto=h2
    hyper_conn_default=8
    backend_kind=hyper
    ;;
  loadgen-anchor-h1)
    client=h2load
    runtime=h2load
    workers=1
    processes=1
    inherent_proto=h1
    hyper_conn_default=1
    backend_kind=loadgen
    ;;
  loadgen-anchor-h2)
    client=h2load
    runtime=h2load
    workers=1
    processes=1
    inherent_proto=h2
    hyper_conn_default=1
    backend_kind=loadgen
    ;;
  *) fail "internal: unhandled arm $arm" ;;
  esac

  if [ "$workers_set" -eq 1 ] && [ "$workers_opt" -ne "$workers" ]; then
    fail "--workers $workers_opt does not match arm $arm (declared workers $workers)"
  fi
  if [ "$processes_set" -eq 1 ] && [ "$processes_opt" -ne "$processes" ]; then
    fail "--processes $processes_opt does not match arm $arm (declared processes $processes)"
  fi
  if [ "$tokio_set" -eq 1 ]; then
    if [ "$client" != "hyper" ] || [ "$runtime" != "multi" ]; then
      fail "--tokio-workers applies only to hyper multi arms; arm $arm does not accept it"
    fi
    if [ "$tokio_opt" -ne "$workers" ]; then
      fail "--tokio-workers $tokio_opt does not match arm $arm (declared tokio workers $workers)"
    fi
  fi
  if [ "$clients_set" -eq 1 ]; then
    if [ "$client" = "leanin" ] || [ "$client" = "std" ]; then
      if [ "$clients_opt" -ne "$clients_default" ]; then
        fail "--clients $clients_opt does not match arm $arm (declared clients $clients_default)"
      fi
    else
      if [ "$clients_opt" -ne 1 ]; then
        fail "--clients is not applicable to arm $arm (anchors declare clients 1)"
      fi
    fi
  fi

  arm_protocols=()
  if [ -n "$inherent_proto" ]; then
    if [ "$protocol_set" -eq 1 ]; then
      if in_list "$inherent_proto" "$protocols_arg"; then
        arm_protocols=("$inherent_proto")
      else
        fail "arm $arm requires protocol $inherent_proto, got --protocols $protocols_arg"
      fi
    else
      arm_protocols=("$inherent_proto")
    fi
  else
    if [ "$protocol_set" -eq 1 ]; then
      arm_protocols=("${protocol_list[@]}")
    elif [ "$matrix_mode" = "matched" ]; then
      arm_protocols=(h1 h2)
    else
      arm_protocols=(h1)
    fi
  fi

  for proto in "${arm_protocols[@]}"; do
    for workload in "${selected_workloads[@]}"; do
      if [ "$client" = "std" ]; then
        [ "$proto" = "h1" ] || fail "std-standalone plans HTTP/1.1 only; --protocol h1 required (got $proto)"
        case "$workload" in
        bodyless | small | upload | handshake | backpressure) ;;
        *) fail "std-standalone does not support --workload $workload (no streaming or source-body route)" ;;
        esac
      elif [ "$client" = "h2load" ]; then
        [ "$workload" = "bodyless" ] ||
          fail "loadgen arms support only --workload bodyless, got $workload"
        [ "$handshake_set" -eq 0 ] ||
          fail "--handshake is not applicable to loadgen arms"
      else
        if [ "$workload" = "duplex" ] || [ "$workload" = "subscription" ]; then
          [ "$proto" = "h2" ] || fail "--workload $workload requires --protocol h2, got $proto"
        fi
      fi
      if [ "$workload" = "duplex" ]; then
        case "$arm" in
        lean-client-n4 | lean-client-n8)
          fail "--workload duplex on arm $arm is excluded by the known HTTP/2 duplex receive-cancellation race (#211); stable arms are lean-standalone, lean-client-n1, lean-client-n2 and lean-originpool"
          ;;
        esac
      fi
      if [ "$workload" = "handshake" ]; then
        if [ "$handshake_set" -eq 1 ]; then hs="$handshake_arg"; else hs="cold"; fi
        case "$hs" in cold | reuse) ;; *) fail "--handshake expects cold or reuse, got $hs" ;; esac
      else
        if [ "$handshake_set" -eq 1 ]; then
          fail "--handshake $handshake_arg applies only to --workload handshake"
        fi
        hs="none"
      fi
      server_wl="$workload"
      if [ "$workload" = "handshake" ]; then server_wl="bodyless"; fi
      if [ "$client" = "leanin" ] || [ "$client" = "std" ]; then
        if [ "$workload" = "backpressure" ]; then
          backend="c1bp"
          row_exec="interpreted"
        else
          if [ "$client" = "leanin" ]; then backend="leanin"; else backend="cinv"; fi
          row_exec="$execution"
        fi
      elif [ "$client" = "node" ]; then
        backend="$backend_kind"
        row_exec="anchor"
      elif [ "$client" = "h2load" ]; then
        backend="loadgen"
        row_exec="anchor"
      else
        backend="hyper"
        row_exec="anchor"
      fi

      mc_values=("${maxconn_list[@]}")
      conc_values=("${concurrency_list[@]}")
      if [ "$backend" = "c1bp" ]; then
        fixed_mc="default"
        if [ "$proto" = "h1" ]; then fixed_mc="1"; fi
        fixed_conc=1
        if [ "$proto" = "h1" ]; then fixed_conc=8; fi
        if [ "$maxconn_set" -eq 0 ]; then mc_values=("$fixed_mc"); fi
        if [ "$concurrency_set" -eq 0 ]; then conc_values=("$fixed_conc"); fi
      fi

      for mc_item in "${mc_values[@]}"; do
        for conc_item in "${conc_values[@]}"; do
          if [ "$m_set" -eq 1 ]; then m_val="$m_opt"; else
            if [ "$proto" = "h1" ]; then m_val=1; else m_val=8; fi
          fi
          if [ "$proto" = "h1" ] && [ "$m_val" -ne 1 ]; then
            fail "--m for h1 must be 1, got $m_val"
          fi

          if [ "$backend" = "c1bp" ]; then
            fixed_mc="default"
            if [ "$proto" = "h1" ]; then fixed_mc="1"; fi
            if [ "$maxconn_set" -eq 1 ] && [ "$mc_item" != "$fixed_mc" ]; then
              fail "delegated C1 backpressure construction requires --max-connections $fixed_mc for protocol $proto, got $mc_item"
            fi
            mc_val="$fixed_mc"
          elif [ "$backend" = "loadgen" ]; then
            [ "$mc_item" = "default" ] ||
              fail "loadgen construction fixes --max-connections default for protocol $proto, got $mc_item"
            mc_val="default"
          else
            mc_val="$mc_item"
            if [ "$client" = "std" ]; then
              case "$mc_val" in default | 1) ;; *) fail "std-standalone is fixed at --max-connections 1, got $mc_val" ;; esac
              mc_val=1
            fi
          fi

          if [ "$backend" = "c1bp" ]; then
            fixed_conc=1
            if [ "$proto" = "h1" ]; then fixed_conc=8; fi
            if [ "$concurrency_set" -eq 1 ] && [ "$conc_item" != "$fixed_conc" ]; then
              fail "delegated C1 backpressure construction fixes --concurrency $fixed_conc for protocol $proto, got $conc_item"
            fi
            conc_val="$fixed_conc"
          elif [ "$backend" = "loadgen" ]; then
            fixed_conc=1
            if [ "$proto" = "h2" ]; then fixed_conc=8; fi
            if [ "$concurrency_set" -eq 1 ] && [ "$conc_item" != "$fixed_conc" ]; then
              fail "loadgen construction fixes --concurrency $fixed_conc for protocol $proto, got $conc_item"
            fi
            conc_val="$fixed_conc"
          elif [ "$backend" = "node-cluster" ]; then
            if [ "$concurrency_set" -eq 0 ] && [ "$matrix_mode" != "matched" ]; then
              conc_val="$processes"
            else
              conc_val="$conc_item"
              [ "$conc_val" -ge "$processes" ] ||
                fail "--concurrency $conc_val is below processes $processes for arm $arm"
            fi
          else
            if [ "$concurrency_set" -eq 0 ] && [ "$matrix_mode" != "matched" ]; then
              conc_val=1
            else
              conc_val="$conc_item"
            fi
          fi

          if [ "$backend" = "c1bp" ]; then
            if [ "$m_set" -eq 1 ]; then
              fixed_m=1
              if [ "$proto" = "h2" ]; then fixed_m=8; fi
              [ "$m_val" -eq "$fixed_m" ] ||
                fail "delegated C1 backpressure construction fixes --m $fixed_m for protocol $proto, got $m_val"
            fi
            if [ "$pending_set" -eq 1 ] && [ "$pending_opt" -ne 64 ]; then
              fail "delegated C1 backpressure construction fixes --pending-limit 64 for LeanIn/Std arms, got $pending_opt"
            fi
            pending_val=64
          elif [ "$backend" = "loadgen" ]; then
            fixed_m=1
            if [ "$proto" = "h2" ]; then fixed_m=8; fi
            if [ "$m_set" -eq 1 ] && [ "$m_val" -ne "$fixed_m" ]; then
              fail "loadgen construction fixes --m $fixed_m for protocol $proto, got $m_val"
            fi
            if [ "$pending_set" -eq 1 ] && [ "$pending_opt" -ne "$conc_val" ]; then
              fail "loadgen rows report pending_limit equal to concurrency; --pending-limit $pending_opt must equal $conc_val for protocol $proto"
            fi
            pending_val="$conc_val"
          elif [ "$client" = "leanin" ] || [ "$client" = "std" ]; then
            if [ "$pending_set" -eq 1 ]; then
              pending_val="$pending_opt"
            else
              pending_val=64
              if [ "$conc_val" -gt "$pending_val" ]; then pending_val="$conc_val"; fi
            fi
            [ "$pending_val" -ge "$conc_val" ] ||
              fail "--pending-limit $pending_val is below offered concurrency $conc_val"
          else
            if [ "$pending_set" -eq 1 ] && [ "$pending_opt" -ne "$conc_val" ]; then
              fail "anchor rows report pending_limit equal to concurrency; --pending-limit $pending_opt must equal --concurrency $conc_val for arm $arm"
            fi
            pending_val="$conc_val"
          fi

          clients_val="$clients_default"
          eff_mc=1
          if [ "$mc_val" != "default" ]; then eff_mc="$mc_val"; fi

          if [ "$client" = "std" ]; then
            connections_total=1
            unit_connections=1
          elif [ "$client" = "h2load" ]; then
            if [ "$connections_set" -eq 1 ] && [ "$connections_opt" -ne 1 ]; then
              fail "loadgen construction fixes --connections 1 for protocol $proto, got $connections_opt"
            fi
            connections_total=1
            unit_connections=1
          elif [ "$client" = "leanin" ]; then
            case "$arm" in
            lean-client-n*)
              if [ "$proto" = "h1" ]; then connections_total=$((workers * eff_mc)); else connections_total="$workers"; fi
              ;;
            *)
              if [ "$proto" = "h1" ]; then connections_total="$eff_mc"; else connections_total=1; fi
              ;;
            esac
            unit_connections="$connections_total"
            if [ "$connections_set" -eq 1 ] && [ "$connections_opt" -ne "$connections_total" ]; then
              fail "--connections is derived for arm $arm protocol $proto (expected $connections_total, got $connections_opt)"
            fi
          elif [ "$client" = "node" ]; then
            if [ "$connections_set" -eq 1 ]; then
              unit_connections="$connections_opt"
            else
              if [ "$proto" = "h1" ]; then unit_connections="$eff_mc"; else unit_connections=1; fi
            fi
            if [ "$mc_val" != "default" ] && [ "$unit_connections" -gt "$eff_mc" ]; then
              fail "--connections $unit_connections exceeds --max-connections $mc_val for arm $arm"
            fi
            if [ "$backend" = "node-cluster" ]; then
              connections_total=$((unit_connections * processes))
            else
              connections_total="$unit_connections"
            fi
          else
            if [ "$connections_set" -eq 1 ]; then
              unit_connections="$connections_opt"
            else
              unit_connections="$hyper_conn_default"
            fi
            if [ "$mc_val" != "default" ] && [ "$unit_connections" -gt "$eff_mc" ]; then
              fail "--connections $unit_connections exceeds --max-connections $mc_val for arm $arm"
            fi
            connections_total="$unit_connections"
          fi

          tokio_val=0
          if [ "$client" = "hyper" ] && [ "$runtime" = "multi" ]; then tokio_val="$workers"; fi
          add_job "$arm" "$proto" "$workload" "$server_wl" "$client" "$row_exec" \
            "$runtime" "$workers" "$workers" "$processes" "$clients_val" \
            "$connections_total" "$unit_connections" "$mc_val" "$m_val" \
            "$conc_val" "$pending_val" "$hs" "$tokio_val" "$backend"
        done
      done
    done
  done
done

[ "${#jobs[@]}" -gt 0 ] || fail "no applicable arm/protocol/workload rows resolved from the requested selection"

for spec in "${jobs[@]}"; do
  if [ "$(awk -F'|' '{print NF}' <<<"$spec")" -ne 20 ]; then
    fail "internal: malformed row specification"
  fi
done

arms_effective_csv="$(
  IFS=,
  printf '%s' "${selected_arms[*]}"
)"
workloads_effective_csv="$(
  IFS=,
  printf '%s' "${selected_workloads[*]}"
)"
protocols_effective_csv="$(printf '%s\n' "${jobs[@]}" | awk -F'|' '{print $2}' | sort -u | paste -sd, -)"

# ---------------------------------------------------------------------------
# Pre-work tool, file, library and refusal checks
# ---------------------------------------------------------------------------

for file in bench/lakefile.lean packages/transport-leanin/lakefile.lean \
  packages/transport-std/lakefile.lean bench/anchor-hyper/Cargo.toml \
  bench/anchor-node/client.mjs bench/scripts/node-cluster-client.mjs \
  bench/scripts/run-client-investigation.sh bench/scripts/run-client-perf.sh \
  bench/scripts/client-investigation-leanin-driver.lean \
  bench/scripts/client-investigation-std-driver.lean \
  bench/scripts/client-scaling-leanin-driver.lean \
  bench/scripts/client-perf-leanin-driver.lean \
  bench/scripts/client-perf-std-driver.lean; do
  [ -f "$file" ] || fail "required file missing: $file (run from the repository root)"
done

need_cinv=0
need_leanin_direct=0
need_leanin_native=0
need_c1bp=0
need_loadgen=0
for spec in "${jobs[@]}"; do
  IFS='|' read -r _ _ _ _ _ j_exec _ _ _ _ _ _ _ _ _ _ _ _ _ j_backend <<<"$spec"
  case "$j_backend" in
  cinv) need_cinv=1 ;;
  leanin)
    need_leanin_direct=1
    if [ "$j_exec" = "native" ]; then need_leanin_native=1; fi
    ;;
  c1bp) need_c1bp=1 ;;
  loadgen) need_loadgen=1 ;;
  esac
done
if [ "$no_build" -eq 1 ] && [ "$need_c1bp" -eq 1 ]; then
  fail "--no-build is not supported for delegated LeanIn/Std backpressure rows because run-client-perf.sh builds anchor-hyper and packages; omit --no-build or exclude those rows"
fi

for tool in bash env node lake lean git timeout mkfifo sed awk grep sort head tail tr cut paste \
  getconf nproc hostname date uname sleep mkdir rm cp mv cmp touch seq wc cat mktemp find sha256sum; do
  command -v "$tool" >/dev/null 2>&1 || fail "required tool not found: $tool"
done
if [ -n "$server_cpus" ] || [ -n "$client_cpus" ]; then
  command -v taskset >/dev/null 2>&1 || fail "taskset is required when --server-cpus or --client-cpus is set"
fi
if [ "$need_loadgen" -eq 1 ]; then
  command -v h2load >/dev/null 2>&1 || fail "h2load not found (required for loadgen-anchor-h1/loadgen-anchor-h2 ceiling arms; run inside the dev shell)"
fi
if [ "$no_build" -eq 0 ]; then
  command -v cargo >/dev/null 2>&1 || fail "cargo not found (required to build anchor-hyper unless --no-build)"
  command -v rustc >/dev/null 2>&1 || fail "rustc not found (required to build anchor-hyper unless --no-build)"
fi

if [ "$no_build" -eq 0 ]; then
  cargo build --release --offline --manifest-path bench/anchor-hyper/Cargo.toml >&2 ||
    fail "failed to build bench/anchor-hyper release binary (offline)"
fi
[ -x "$anchor_bin" ] ||
  fail "anchor-hyper binary missing at $anchor_bin (build without --no-build)"
if [ "$no_build" -eq 0 ] && { [ "$need_cinv" -eq 1 ] || [ "$need_c1bp" -eq 1 ] || [ "$need_leanin_direct" -eq 1 ]; }; then
  (cd packages/transport-leanin && lake build TransportLeanin) >&2 ||
    fail "failed to build TransportLeanin"
fi
if [ "$no_build" -eq 0 ] && { [ "$need_cinv" -eq 1 ] || [ "$need_c1bp" -eq 1 ]; }; then
  (cd packages/transport-std && lake build TransportStd) >&2 ||
    fail "failed to build TransportStd"
fi
if [ "$need_leanin_native" -eq 1 ]; then
  prepare_leanin_native_driver
fi

mkdir -p "$out_dir" || fail "failed to create --out directory: $out_dir"
out_dir_abs="$(cd "$out_dir" && pwd -P)" || fail "could not resolve --out directory: $out_dir"
work_dir="$(mktemp -d)" || fail "failed to create temporary directory"
rows_tmp="$work_dir/rows.out"
: >"$rows_tmp" || fail "could not create temporary row buffer"
clk_tck="$(getconf CLK_TCK)" || fail "getconf CLK_TCK failed"
[[ $clk_tck =~ ^[1-9][0-9]*$ ]] || fail "CLK_TCK is not a positive integer: $clk_tck"
expected_warmup3="$(three_decimal "$warmup_seconds")"
expected_measure3="$(three_decimal "$measure_seconds")"
observe_sleep="$(awk -v ms="$observe_interval_ms" 'BEGIN { printf "%.3f", ms / 1000 }')"
run_timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)" || fail "date -u failed"

# ---------------------------------------------------------------------------
# Sampling and process helpers
# ---------------------------------------------------------------------------

count_peer_connections() {
  local port="$1" hp
  hp="$(printf '%04X' "$port")"
  local -a files=()
  [ -r /proc/net/tcp ] && files+=(/proc/net/tcp)
  [ -r /proc/net/tcp6 ] && files+=(/proc/net/tcp6)
  [ "${#files[@]}" -gt 0 ] || return 0
  awk -v hp="$hp" '
    $4 == "01" {
      n = split($3, a, ":")
      if (toupper(a[n]) == hp) c++
    }
    END { print c + 0 }
  ' "${files[@]}" 2>/dev/null
}

start_sampler() {
  local port="$1"
  sampler_stop="$work_dir/sampler.stop.$$"
  sampler_file="$work_dir/sampler.samples.$$"
  rm -f "$sampler_stop" "$sampler_file"
  count_peer_connections "$port" >"$sampler_file" 2>/dev/null || printf '0\n' >"$sampler_file"
  (
    while :; do
      sleep "$observe_sleep"
      [ -e "$sampler_stop" ] && break
      count_peer_connections "$port" >>"$sampler_file" 2>/dev/null || printf '0\n' >>"$sampler_file"
    done
  ) &
  sampler_pid=$!
}

stop_sampler() {
  if [ -n "${sampler_stop:-}" ]; then
    touch "$sampler_stop" 2>/dev/null || true
  fi
  if [ -n "${sampler_pid:-}" ]; then
    wait "$sampler_pid" 2>/dev/null || true
    sampler_pid=""
  fi
}

sampler_summary() {
  local file="$1"
  if [ ! -s "$file" ]; then
    printf '1 0 0 0\n'
    return 0
  fi
  sort -n "$file" | awk '{ a[NR] = $1 + 0 } END {
    if (NR == 0) { print "1 0 0 0" }
    else { print NR, a[1], a[int(NR / 2) + 1], a[NR] }
  }'
}

start_peer() {
  local proto="$1" server_wl="$2" mval="$3" peer_out="$4" peer_err="$5"
  local fifo="$work_dir/peer.fifo"
  rm -f "$fifo"
  mkfifo "$fifo" || fail "mkfifo failed for peer"
  local -a cmd=()
  if [ -n "$server_cpus" ]; then cmd+=(taskset -c "$server_cpus"); fi
  cmd+=("$anchor_bin" --role server --proto "$proto" --workload "$server_wl")
  if [ "$proto" = "h2" ]; then cmd+=(--max-streams "$mval"); fi
  "${cmd[@]}" <"$fifo" >"$peer_out" 2>"$peer_err" &
  server_pid=$!
  exec 3>"$fifo"
  server_fd_open=1
  local i=0 p=""
  for ((i = 0; i < 2400; i++)); do
    p="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$peer_out" 2>/dev/null | head -n1)"
    if [ -n "$p" ]; then break; fi
    if ! kill -0 "$server_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ -z "$p" ]; then
    printf 'peer stderr: %s\n' "$(tail -n 5 "$peer_err" 2>/dev/null | tr '\n' ' ')" >&2
    fail "peer did not announce PORT within 120s"
  fi
  peer_port="$p"
  local server_meta_line="" srv_runtime="" srv_workers="" srv_declared=""
  for ((i = 0; i < 200; i++)); do
    server_meta_line="$(sed -n '/^serve-server /{p;q;}' "$peer_out" 2>/dev/null)"
    if [ -n "$server_meta_line" ]; then break; fi
    if ! kill -0 "$server_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ -z "$server_meta_line" ]; then
    fail "peer did not announce serve-server metadata for workload $server_wl"
  fi
  local -a stoks=()
  read -r -a stoks <<<"$server_meta_line"
  if [ "${#stoks[@]}" -eq 4 ] &&
    [[ ${stoks[0]} == serve-server ]] &&
    [[ ${stoks[1]} == runtime=* ]] &&
    [[ ${stoks[2]} == workers=* ]] &&
    [[ ${stoks[3]} == declared_workers=* ]]; then
    srv_runtime="${stoks[1]#runtime=}"
    srv_workers="${stoks[2]#workers=}"
    srv_declared="${stoks[3]#declared_workers=}"
  fi
  if ! [[ $srv_runtime == single || $srv_runtime == multi ]] ||
    ! [[ $srv_workers =~ ^[1-9][0-9]*$ ]] ||
    ! [[ $srv_declared =~ ^([1-9][0-9]*|auto)$ ]]; then
    fail "malformed peer serve-server line: $server_meta_line"
  fi
  local peer_max_streams=0
  if [ "$proto" = "h2" ]; then peer_max_streams="$mval"; fi
  peer_server_runtime="$srv_runtime"
  peer_server_workers="$srv_workers"
  peer_server_declared="$srv_declared"
  peer_server_construction="anchor-hyper;runtime=$srv_runtime;workers=$srv_workers;declared_workers=$srv_declared;workload=$server_wl;max_streams=$peer_max_streams"
}

stop_peer() {
  local rc=0
  if [ "$server_fd_open" -eq 1 ]; then
    exec 3>&-
    server_fd_open=0
  fi
  if [ -n "$server_pid" ]; then
    if wait_for_exit_ticks "$server_pid" 600; then
      wait "$server_pid" || rc=$?
    else
      kill "$server_pid" 2>/dev/null || true
      wait "$server_pid" 2>/dev/null || true
      rc=124
    fi
    server_pid=""
  fi
  return "$rc"
}

parse_kv_line() {
  local line="$1" label="$2"
  local -a toks=()
  read -r -a toks <<<"$line"
  local joined="${toks[*]}"
  if [ "$line" != "$joined" ]; then
    fail "$label: leading, trailing or repeated whitespace"
  fi
  KV=()
  local idx key token value
  for ((idx = 1; idx < ${#toks[@]}; idx++)); do
    token="${toks[$idx]}"
    [[ $token == *=* ]] || fail "$label: token without '=': $token"
    key="${token%%=*}"
    value="${token#*=}"
    [[ $key =~ ^[A-Za-z0-9_]+$ ]] || fail "$label: malformed key: $key"
    [ -n "$value" ] || fail "$label: empty value for $key"
    [ -z "${KV[$key]+x}" ] || fail "$label: duplicate key $key"
    KV[$key]="$value"
  done
}

kv_req() {
  local key="$1" label="$2"
  [ -n "${KV[$key]:-}" ] || fail "$label: missing key $key"
}

kv_uint() {
  local key="$1" label="$2"
  kv_req "$key" "$label"
  [[ ${KV[$key]} =~ ^[0-9]+$ ]] || fail "$label: $key is not an unsigned integer: ${KV[$key]}"
}

kv_3dec() {
  local key="$1" label="$2"
  kv_req "$key" "$label"
  [[ ${KV[$key]} =~ ^[0-9]+\.[0-9]{3}$ ]] || fail "$label: $key is not a three-decimal number: ${KV[$key]}"
}

kv_num() {
  local key="$1" label="$2"
  kv_req "$key" "$label"
  [[ ${KV[$key]} =~ ^[0-9]+([.][0-9]+)?$ ]] || fail "$label: $key is not a decimal number: ${KV[$key]}"
}

declared_construction_label() {
  local arm="$1" client="$2" proto="$3" runtime="$4"
  case "$client" in
  std) printf '%s' "std-standalone-single-h1" ;;
  leanin)
    case "$arm" in
    lean-client-n*)
      if [ "$proto" = "h1" ]; then printf '%s' "leanin-h1-workers-x-effective-max-connections"; else printf '%s' "leanin-h2-one-connection-per-worker"; fi
      ;;
    lean-standalone)
      if [ "$proto" = "h1" ]; then printf '%s' "leanin-standalone-h1-pool"; else printf '%s' "leanin-standalone-h2-single"; fi
      ;;
    lean-originpool)
      if [ "$proto" = "h1" ]; then printf '%s' "leanin-originpool-h1-two-clients-shared-pool"; else printf '%s' "leanin-originpool-h2-two-clients-shared-single"; fi
      ;;
    esac
    ;;
  node)
    case "$arm" in
    node-h1) printf '%s' "node-single-h1-effective-max-connections" ;;
    node-h2) printf '%s' "node-single-h2-connections" ;;
    node-h1-cluster-*) printf '%s' "node-cluster-h1-sum-of-child-connections" ;;
    node-h2-cluster-*) printf '%s' "node-cluster-h2-sum-of-child-connections" ;;
    esac
    ;;
  hyper)
    if [ "$proto" = "h1" ]; then printf '%s' "hyper-h1-explicit-connection-pool"; else printf '%s' "hyper-h2-explicit-connection-pool"; fi
    ;;
  esac
}

duplex_211_label() {
  local workload="$1" client="$2" arm="$3"
  if [ "$workload" != "duplex" ]; then
    printf '%s' "not-applicable"
    return
  fi
  case "$client" in
  leanin) printf '%s' "stable-arm" ;;
  *) printf '%s' "anchor-unaffected" ;;
  esac
}

backpressure_construction_label() {
  local workload="$1" client="$2"
  if [ "$workload" != "backpressure" ]; then
    printf '%s' "none"
    return
  fi
  case "$client" in
  leanin | std) printf '%s' "delegated-c1" ;;
  *) printf '%s' "anchor-full-256KiB" ;;
  esac
}

parse_metrics_file() {
  local file="$1" label="$2"
  [ -f "$file" ] || fail "$label: anchor metrics file missing: $file"
  declare -A metrics=()
  local line key value
  while IFS= read -r line || [ -n "$line" ]; do
    if ! [[ $line =~ ^([a-z_]+)=([0-9]+\.[0-9]{3})$ ]]; then
      fail "$label: malformed anchor metrics line in $file: '$line'"
    fi
    key="${BASH_REMATCH[1]}"
    value="${BASH_REMATCH[2]}"
    if [ -n "${metrics[$key]+x}" ]; then
      fail "$label: duplicate anchor metrics key in $file: $key"
    fi
    metrics[$key]="$value"
  done <"$file"
  for key in window_cpu_s pre_window_cpu_s total_cpu_s total_wall_s measure_wall_s; do
    [ -n "${metrics[$key]:-}" ] || fail "$label: anchor metrics missing $key in $file"
  done
  [ "${#metrics[@]}" -eq 5 ] || fail "$label: anchor metrics contains unexpected keys in $file"
  MC_WINDOW_CPU_S="${metrics[window_cpu_s]}"
  MC_PRE_WINDOW_CPU_S="${metrics[pre_window_cpu_s]}"
  MC_TOTAL_CPU_S="${metrics[total_cpu_s]}"
  MC_TOTAL_WALL_S="${metrics[total_wall_s]}"
  MC_MEASURE_WALL_S="${metrics[measure_wall_s]}"
}

read_single_metrics_dir() {
  local dir="$1" label="$2"
  local -a files=()
  local file
  if [ -n "$dir" ] && [ -d "$dir" ]; then
    while IFS= read -r file; do files+=("$file"); done < <(
      find "$dir" -maxdepth 1 -type f -name '*.metrics' 2>/dev/null | LC_ALL=C sort
    )
  fi
  [ "${#files[@]}" -eq 1 ] ||
    fail "$label: expected one anchor metrics file in ${dir:-<unset>}, got ${#files[@]}"
  parse_metrics_file "${files[0]}" "$label"
}

server_construction_field() {
  local token="$1" want="$2" part
  local IFS=';'
  for part in $token; do
    case "$part" in
    "$want="*)
      printf '%s' "${part#*=}"
      return 0
      ;;
    esac
  done
  return 1
}

server_construction_from_peer_file() {
  local file="$1" server_wl="$2" proto="$3" mval="$4" label="$5"
  local meta="" stoks=() srv_runtime="" srv_workers="" srv_declared=""
  [ -f "$file" ] || fail "$label: peer output file missing: $file"
  meta="$(sed -n '/^serve-server /{p;q;}' "$file" 2>/dev/null)"
  [ -n "$meta" ] || fail "$label: peer serve-server line missing in $file"
  read -r -a stoks <<<"$meta"
  if [ "${#stoks[@]}" -eq 4 ] &&
    [[ ${stoks[0]} == serve-server ]] &&
    [[ ${stoks[1]} == runtime=* ]] &&
    [[ ${stoks[2]} == workers=* ]] &&
    [[ ${stoks[3]} == declared_workers=* ]]; then
    srv_runtime="${stoks[1]#runtime=}"
    srv_workers="${stoks[2]#workers=}"
    srv_declared="${stoks[3]#declared_workers=}"
  fi
  if ! [[ $srv_runtime == single || $srv_runtime == multi ]] ||
    ! [[ $srv_workers =~ ^[1-9][0-9]*$ ]] ||
    ! [[ $srv_declared =~ ^([1-9][0-9]*|auto)$ ]]; then
    fail "$label: malformed peer serve-server line: $meta"
  fi
  local max_streams=0
  if [ "$proto" = "h2" ]; then max_streams="$mval"; fi
  printf '%s' "anchor-hyper;runtime=$srv_runtime;workers=$srv_workers;declared_workers=$srv_declared;workload=$server_wl;max_streams=$max_streams"
}

client_process_model_label() {
  local client="$1" runtime="$2"
  case "$client" in
  leanin) printf '%s' "single-process-carrier-threads" ;;
  std) printf '%s' "single-process-client-facade" ;;
  node)
    if [ "$runtime" = "multi-process" ]; then
      printf '%s' "multi-process-event-loops"
    else
      printf '%s' "single-process-event-loop"
    fi
    ;;
  hyper)
    if [ "$runtime" = "multi" ]; then
      printf '%s' "single-process-multi-thread-tokio-runtime"
    else
      printf '%s' "single-process-current-thread-runtime"
    fi
    ;;
  h2load) printf '%s' "h2load-process" ;;
  esac
}

classify_match_fields() {
  local arm="${ROW[arm]}" client="${ROW[client]}" workload="${ROW[workload]}"
  local protocol="${ROW[protocol]}" workers="${ROW[workers]}" \
    processes="${ROW[processes]}" connections="${ROW[connections]}" \
    maxconn="${ROW[max_connections]}" m="${ROW[m]}" concurrency="${ROW[concurrency]}" \
    handshake="${ROW[handshake]}" server_const="${ROW[server_construction]}"
  if [ "$client" = "h2load" ]; then
    ROW[match_class]="ceiling-reference"
    ROW[matched_against]="server=anchor-hyper;workload=bodyless;protocol=$protocol;connections=1;m=$m"
    ROW[diagnostic_reason]="loadgen-ceiling"
    return 0
  fi
  local reason="" candidate=0 arm_candidate
  for arm_candidate in "${matched_arms[@]}"; do
    if [ "$arm_candidate" = "$arm" ] && [ "$arm" != loadgen-anchor-h1 ] && [ "$arm" != loadgen-anchor-h2 ]; then
      candidate=1
    fi
  done
  local expected_m=1
  if [ "$protocol" = "h2" ]; then expected_m=8; fi
  if [ "$workload" = "handshake" ] && { [ "$handshake" = "cold" ] || [ "$handshake" = "reuse" ]; }; then
    reason="handshake-$handshake"
  elif [ "$workload" != "bodyless" ]; then
    reason="workload-not-bodyless"
  elif [ "$handshake" != "none" ]; then
    reason="handshake-$handshake"
  else
    case "$arm" in
    lean-standalone | lean-originpool | std-standalone) reason="non-distributed-client" ;;
    node-h1-cluster-c1 | node-h2-cluster-c1) reason="cluster-c1-duplicate-single" ;;
    hyper-h1-single-c2 | hyper-h1-single-c4 | hyper-h1-single-c8 | \
      hyper-h2-single-c2 | hyper-h2-single-c4 | hyper-h2-single-c8)
      reason="single-runtime-connections-sweep"
      ;;
    esac
    if [ -z "$reason" ]; then
      if [ "$connections" -ne "$workers" ]; then
        reason="connections-not-workers"
      elif [ "$concurrency" -ne 8 ]; then
        reason="concurrency-not-matched"
      elif [ "$m" -ne "$expected_m" ]; then
        reason="m-not-matched"
      elif [ "$maxconn" != "default" ]; then
        reason="max-connections-not-default"
      elif [ "$candidate" -ne 1 ]; then
        reason="arm-not-matched"
      else
        case "$arm" in
        node-h1-cluster-* | node-h2-cluster-*)
          if [ "$processes" -ne "$workers" ]; then reason="arm-not-matched"; fi
          ;;
        esac
      fi
    fi
  fi
  if [ -n "$reason" ]; then
    ROW[match_class]="diagnostic-only"
    ROW[matched_against]="none"
    ROW[diagnostic_reason]="$reason"
    return 0
  fi
  local srv_runtime srv_workers
  srv_runtime="$(server_construction_field "$server_const" runtime)" ||
    fail "row ${ROW[arm]}: server_construction missing runtime: $server_const"
  srv_workers="$(server_construction_field "$server_const" workers)" ||
    fail "row ${ROW[arm]}: server_construction missing workers: $server_const"
  ROW[match_class]="matched-reference"
  ROW[matched_against]="workers=$workers;connections=$connections;protocol=$protocol;m=$m;concurrency=8;workload=bodyless;server=anchor-hyper;server_runtime=$srv_runtime;server_workers=$srv_workers"
  ROW[diagnostic_reason]="none"
}

parse_h2load_summary() {
  printf '%s\n' "$1" | awk '
    BEGIN {
      req_s = ""; p50 = ""; p99 = ""; max_lat = ""
      succeeded = ""; failed = ""; errored = ""; timed_out = ""
      header = 0; median_col = 0; p99_col = 0; max_col = 0
    }
    $1 == "finished" && $2 == "in" {
      for (i = 2; i <= NF; i++) {
        if ($i == "req/s," || $i == "req/s") req_s = $(i - 1)
      }
    }
    $1 == "requests:" {
      for (i = 2; i <= NF; i++) {
        if ($i == "succeeded,") succeeded = $(i - 1)
        else if ($i == "failed,") failed = $(i - 1)
        else if ($i == "errored,") errored = $(i - 1)
        else if ($i == "timeout") timed_out = $(i - 1)
      }
    }
    !header {
      m = 0; p = 0; x = 0
      for (i = 1; i <= NF; i++) {
        if ($i == "median") m = i
        if ($i == "p99") p = i
        if ($i == "max") x = i
      }
      if (m > 0 && p > 0 && x > 0) {
        median_col = m
        p99_col = p
        max_col = x
        header = 1
        next
      }
    }
    $1 == "request" && header {
      colon = 0
      for (i = 1; i <= NF; i++) {
        if ($i == ":") colon = i
      }
      if (colon > 0) {
        p50 = $(colon + median_col)
        p99 = $(colon + p99_col)
        max_lat = $(colon + max_col)
      }
    }
    END {
      if (req_s == "" || p50 == "" || p99 == "" || max_lat == "" ||
          succeeded == "" || failed == "" || errored == "" || timed_out == "") {
        exit 1
      }
      printf "%s %s %s %s %s %s %s %s\n", req_s, p50, p99, max_lat, succeeded, failed, errored, timed_out
    }
  '
}

latency_to_ns() {
  local value="$1"
  [[ $value =~ ^([0-9]+([.][0-9]+)?)(ns|us|ms|s)$ ]] || return 1
  local amount="${BASH_REMATCH[1]}" unit="${BASH_REMATCH[3]}"
  awk -v n="$amount" -v u="$unit" 'BEGIN {
    mult = (u == "ns") ? 1 : (u == "us") ? 1000 : (u == "ms") ? 1000000 : 1000000000;
    v = n * mult;
    printf "%.0f", v;
  }'
}

validate_cpu_seconds() {
  local key="$1" label="$2"
  kv_3dec "$key" "$label"
}

validate_cscale_row() {
  local label="$1"
  local key
  for key in "${cscale_keys[@]}"; do
    [ -n "${ROW[$key]:-}" ] || fail "$label: empty or missing key $key"
  done
  [[ ${ROW[round]} =~ ^[1-9][0-9]*$ ]] || fail "$label: round invalid"
  case "${ROW[client]}" in leanin | std | node | hyper | h2load) ;; *) fail "$label: client invalid: ${ROW[client]}" ;; esac
  case "${ROW[execution]}" in native | interpreted | anchor) ;; *) fail "$label: execution invalid: ${ROW[execution]}" ;; esac
  case "${ROW[protocol]}" in h1 | h2) ;; *) fail "$label: protocol invalid: ${ROW[protocol]}" ;; esac
  case "${ROW[runtime]}" in leanin | std | single | multi | multi-process | h2load) ;; *) fail "$label: runtime invalid: ${ROW[runtime]}" ;; esac
  for key in workers declared_workers processes clients connections m concurrency pending_limit \
    completed failed busy p50_ns p99_ns observed_connections_samples \
    observed_connections_min observed_connections_median observed_connections_max; do
    [[ ${ROW[$key]} =~ ^[0-9]+$ ]] || fail "$label: $key must be an unsigned integer: ${ROW[$key]}"
  done
  [[ ${ROW[workers]} =~ ^[1-9][0-9]*$ ]] || fail "$label: workers must be positive"
  [ "${ROW[workers]}" = "${ROW[declared_workers]}" ] || fail "$label: workers != declared_workers"
  [[ ${ROW[processes]} =~ ^[1-9][0-9]*$ ]] || fail "$label: processes must be positive"
  [[ ${ROW[clients]} =~ ^[1-9][0-9]*$ ]] || fail "$label: clients must be positive"
  [[ ${ROW[connections]} =~ ^[1-9][0-9]*$ ]] || fail "$label: connections must be positive"
  [[ ${ROW[m]} =~ ^[1-9][0-9]*$ ]] || fail "$label: m must be positive"
  [[ ${ROW[concurrency]} =~ ^[1-9][0-9]*$ ]] || fail "$label: concurrency must be positive"
  [[ ${ROW[pending_limit]} =~ ^[1-9][0-9]*$ ]] || fail "$label: pending_limit must be positive"
  [ "${ROW[pending_limit]}" -ge "${ROW[concurrency]}" ] || fail "$label: pending_limit below concurrency"
  [[ ${ROW[max_connections]} == default || ${ROW[max_connections]} =~ ^[1-9][0-9]*$ ]] ||
    fail "$label: max_connections invalid: ${ROW[max_connections]}"
  if [ "${ROW[protocol]}" = "h1" ] && [ "${ROW[m]}" -ne 1 ]; then
    fail "$label: h1 m must be 1"
  fi
  case "${ROW[handshake]}" in cold | reuse | none) ;; *) fail "$label: handshake invalid" ;; esac
  for key in warmup_s measure_s wall_s req_s client_cpu_s server_cpu_s \
    total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s; do
    [[ ${ROW[$key]} =~ ^[0-9]+\.[0-9]{3}$ ]] || fail "$label: $key must be a three-decimal number: ${ROW[$key]}"
  done
  [ "${ROW[warmup_s]}" = "$expected_warmup3" ] || fail "$label: warmup_s=${ROW[warmup_s]} expected $expected_warmup3"
  [ "${ROW[measure_s]}" = "$expected_measure3" ] || fail "$label: measure_s=${ROW[measure_s]} expected $expected_measure3"
  [ "${ROW[client_cpu_s]}" = "${ROW[window_cpu_s]}" ] ||
    fail "$label: client_cpu_s=${ROW[client_cpu_s]} != window_cpu_s=${ROW[window_cpu_s]}"
  [ "${ROW[completed]}" -gt 0 ] || fail "$label: completed must be > 0"
  [ "${ROW[failed]}" -eq 0 ] || fail "$label: failed must be 0"
  [ "${ROW[busy]}" -eq 0 ] || fail "$label: busy must be 0"
  [ "${ROW[p50_ns]}" -le "${ROW[p99_ns]}" ] || fail "$label: p50_ns > p99_ns"
  case "${ROW[p50_agg]}" in single | completed_weighted_mean) ;; *) fail "$label: p50_agg invalid" ;; esac
  [ "${ROW[p50_agg]}" = "${ROW[p99_agg]}" ] || fail "$label: p50_agg/p99_agg mismatch"
  if [ "${ROW[source_harness]}" = "node-cluster-client" ]; then
    [ "${ROW[p50_agg]}" = "completed_weighted_mean" ] || fail "$label: cluster p50_agg expected completed_weighted_mean"
  else
    [ "${ROW[p50_agg]}" = "single" ] || fail "$label: non-cluster p50_agg expected single"
  fi
  case "${ROW[cpu_construction]}" in
  client-window-self | client-window-child-sum | loadgen-window-proc-tree | std-invocation-proc-tree)
    ;;
  *) fail "$label: cpu_construction invalid: ${ROW[cpu_construction]}" ;;
  esac
  local exp_process_model
  exp_process_model="$(client_process_model_label "${ROW[client]}" "${ROW[runtime]}")"
  [ "${ROW[client_process_model]}" = "$exp_process_model" ] ||
    fail "$label: client_process_model=${ROW[client_process_model]} expected $exp_process_model"
  if [ "${ROW[client]}" = "h2load" ]; then
    [ "${ROW[client_role]}" = "loadgen-anchor-server-ceiling" ] ||
      fail "$label: loadgen client_role=${ROW[client_role]}"
    [ "${ROW[match_class]}" = "ceiling-reference" ] ||
      fail "$label: loadgen match_class=${ROW[match_class]}"
    [ "${ROW[diagnostic_reason]}" = "loadgen-ceiling" ] ||
      fail "$label: loadgen diagnostic_reason=${ROW[diagnostic_reason]}"
  else
    [ "${ROW[client_role]}" = "client-vs-anchor" ] ||
      fail "$label: client_role=${ROW[client_role]} expected client-vs-anchor"
    case "${ROW[match_class]}" in
    matched-reference)
      [ "${ROW[diagnostic_reason]}" = "none" ] ||
        fail "$label: matched-reference row has diagnostic_reason=${ROW[diagnostic_reason]}"
      [ "${ROW[matched_against]}" != "none" ] ||
        fail "$label: matched-reference row missing matched_against"
      ;;
    diagnostic-only)
      [ "${ROW[matched_against]}" = "none" ] ||
        fail "$label: diagnostic-only row must have matched_against=none"
      [ "${ROW[diagnostic_reason]}" != "none" ] ||
        fail "$label: diagnostic-only row missing diagnostic_reason"
      ;;
    *) fail "$label: match_class invalid: ${ROW[match_class]}" ;;
    esac
  fi
  [ "${ROW[server_cpu_construction]}" = "peer-proc-tree-invocation" ] ||
    fail "$label: server_cpu_construction invalid"
  [[ ${ROW[server_construction]} =~ ^anchor-hyper\;runtime=(single|multi)\;workers=[1-9][0-9]*\;declared_workers=([1-9][0-9]*|auto)\;workload=[a-z]+\;max_streams=[0-9]+$ ]] ||
    fail "$label: server_construction invalid: ${ROW[server_construction]}"
  [[ ${ROW[matched_against]} =~ ^(none|[^[:space:]]+)$ ]] ||
    fail "$label: matched_against invalid"
  [[ ${ROW[diagnostic_reason]} =~ ^[a-z-]+$ ]] ||
    fail "$label: diagnostic_reason invalid"
  case "${ROW[diagnostic_reason]}" in
  none | workload-not-bodyless | handshake-cold | handshake-reuse | \
    non-distributed-client | cluster-c1-duplicate-single | \
    single-runtime-connections-sweep | connections-not-workers | \
    concurrency-not-matched | m-not-matched | max-connections-not-default | \
    arm-not-matched | loadgen-ceiling)
    ;;
  *) fail "$label: diagnostic_reason invalid: ${ROW[diagnostic_reason]}" ;;
  esac
  case "${ROW[load_before]}" in '' | *[!0-9.]*) fail "$label: load_before invalid" ;; esac
  [[ ${ROW[load_before]} =~ ^[0-9]+([.][0-9]+)?$ ]] || fail "$label: load_before invalid"
  [[ ${ROW[load_after]} =~ ^[0-9]+([.][0-9]+)?$ ]] || fail "$label: load_after invalid"
  [[ ${ROW[peer_port]} =~ ^[1-9][0-9]{0,4}$ ]] || fail "$label: peer_port invalid"
  [ "${ROW[peer_port]}" -le 65535 ] || fail "$label: peer_port out of range"
  [ "${ROW[pinning]}" = "$pin_val" ] || fail "$label: pinning=${ROW[pinning]} expected $pin_val"
  validate_pinning_pattern "${ROW[pinning]}" || fail "$label: pinning malformed"
  [ -n "${ROW[declared_construction]}" ] || fail "$label: declared_construction empty"
  [[ ${ROW[declared_construction]} =~ [[:space:]] ]] && fail "$label: declared_construction contains whitespace"
  if [ "${ROW[observed_connections_samples]}" -lt 1 ]; then
    fail "$label: observed_connections_samples must be >= 1"
  fi
  [ "${ROW[observed_connections_min]}" -le "${ROW[observed_connections_median]}" ] ||
    fail "$label: observed min > median"
  [ "${ROW[observed_connections_median]}" -le "${ROW[observed_connections_max]}" ] ||
    fail "$label: observed median > max"
  case "${ROW[observation_source]}" in proc-net-tcp | node-cluster-client-proc) ;; *) fail "$label: observation_source invalid" ;; esac
  case "${ROW[observation_window]}" in client-run | peer-active | child-run) ;; *) fail "$label: observation_window invalid" ;; esac
  case "${ROW[duplex_211]}" in not-applicable | stable-arm | anchor-unaffected) ;; *) fail "$label: duplex_211 invalid" ;; esac
  case "${ROW[backpressure_construction]}" in none | delegated-c1 | anchor-full-256KiB) ;; *) fail "$label: backpressure_construction invalid" ;; esac
  case "${ROW[source_harness]}" in client-scaling-leanin-driver | run-client-investigation | run-client-perf | anchor-node-client | anchor-hyper-client | node-cluster-client | h2load) ;; *) fail "$label: source_harness invalid" ;; esac
  [ -n "${ROW[source_row]}" ] || fail "$label: source_row empty"
  [[ ${ROW[source_row]} =~ [[:space:]] ]] && fail "$label: source_row contains whitespace"
  [ -f "${ROW[source_row]}" ] || fail "$label: source_row file missing: ${ROW[source_row]}"
}

append_cscale_row() {
  local label="$1"
  validate_cscale_row "$label"
  local line="cscale" key
  for key in "${cscale_keys[@]}"; do
    line+=" $key=${ROW[$key]}"
  done
  if [ "$ROW_BP_SUFFIX" -eq 1 ]; then
    line+=" backpressure_prefix_bytes=98304 backpressure_cancel=true"
  fi
  printf '%s\n' "$line" >>"$rows_tmp" || fail "$label: could not append cscale row"
}

validate_child_row() {
  local label="$1"
  local key
  for key in "${child_keys[@]}"; do
    [ -n "${CH[$key]:-}" ] || fail "$label: empty or missing key $key"
  done
  for key in slot pid connections m concurrency completed failed busy p50_ns p99_ns \
    observed_connections_samples observed_connections_min \
    observed_connections_median observed_connections_max; do
    [[ ${CH[$key]} =~ ^[0-9]+$ ]] || fail "$label: $key must be an unsigned integer"
  done
  [[ ${CH[slot]} =~ ^[1-9][0-9]*$ ]] || fail "$label: slot must be positive"
  [[ ${CH[pid]} =~ ^[1-9][0-9]*$ ]] || fail "$label: pid must be positive"
  [[ ${CH[connections]} =~ ^[1-9][0-9]*$ ]] || fail "$label: connections must be positive"
  [[ ${CH[m]} =~ ^[1-9][0-9]*$ ]] || fail "$label: m must be positive"
  [[ ${CH[concurrency]} =~ ^[1-9][0-9]*$ ]] || fail "$label: concurrency must be positive"
  [[ ${CH[max_connections]} == default || ${CH[max_connections]} =~ ^[1-9][0-9]*$ ]] ||
    fail "$label: max_connections invalid"
  case "${CH[status]}" in ok | failed) ;; *) fail "$label: status invalid" ;; esac
  case "${CH[handshake]}" in cold | reuse | none) ;; *) fail "$label: handshake invalid" ;; esac
  for key in warmup_s measure_s wall_s req_s start_offset_ms; do
    [[ ${CH[$key]} =~ ^[0-9]+\.[0-9]{3}$ ]] || fail "$label: $key must be three decimals"
  done
  [ "${CH[warmup_s]}" = "$expected_warmup3" ] || fail "$label: warmup_s mismatch"
  [ "${CH[measure_s]}" = "$expected_measure3" ] || fail "$label: measure_s mismatch"
  [ "${CH[busy]}" -eq 0 ] || fail "$label: busy must be 0"
  [ "${CH[p50_ns]}" -le "${CH[p99_ns]}" ] || fail "$label: p50_ns > p99_ns"
  [ "${CH[observed_connections_samples]}" -ge 1 ] || fail "$label: observed samples must be >= 1"
  [ "${CH[observed_connections_min]}" -le "${CH[observed_connections_median]}" ] ||
    fail "$label: observed min > median"
  [ "${CH[observed_connections_median]}" -le "${CH[observed_connections_max]}" ] ||
    fail "$label: observed median > max"
}

append_child_row() {
  local label="$1" out_file="$2"
  validate_child_row "$label"
  local line="cscale-child" key
  for key in "${child_keys[@]}"; do
    line+=" $key=${CH[$key]}"
  done
  printf '%s\n' "$line" >>"$rows_tmp" || fail "$label: could not append cscale-child row"
  if [ -n "$out_file" ]; then
    printf '%s\n' "$line" >>"$out_file" || fail "$label: could not write $out_file"
  fi
}

cpu_seconds_from_ticks() {
  local before="$1" after="$2"
  if [ "$after" -lt "$before" ]; then after="$before"; fi
  awk -v t="$((after - before))" -v c="$clk_tck" 'BEGIN { printf "%.3f", t / c }'
}

# ---------------------------------------------------------------------------
# Backend: delegated run-client-investigation.sh timing row
# ---------------------------------------------------------------------------

run_cinv_row() {
  local round="$1" seq="$2" spec="$3"
  local arm proto workload server_wl client execution runtime workers declared \
    processes clients connections unit_connections maxconn m concurrency pending_limit \
    handshake tokio backend
  IFS='|' read -r arm proto workload server_wl client execution runtime workers declared \
    processes clients connections unit_connections maxconn m concurrency pending_limit \
    handshake tokio backend <<<"$spec"
  local name="round${round}-s${seq}-${arm}-${proto}-${workload}-mc${maxconn}-m${m}-c${concurrency}-${handshake}"
  local base="$out_dir_abs/$name"
  rm -f "$base.row" "$base.source.out" "$base.source.err" "$base.peer.out" "$base.peer.err" "$base.connections.samples"
  local source_dir="$out_dir_abs/source/$name"
  mkdir -p "$source_dir" || fail "could not create delegated source directory $source_dir"
  local -a cmd=(bash bench/scripts/run-client-investigation.sh timing --arm "$arm"
    --protocol "$proto" --workload "$workload" --handshake "$handshake"
    --warmup-seconds "$warmup_seconds" --measure-seconds "$measure_seconds" --rounds 1
    --concurrency "$concurrency" --max-connections "$maxconn" --m "$m"
    --clients "$clients" --pending-limit "$pending_limit" --out "$source_dir")
  if [ -n "$server_cpus" ]; then cmd+=(--server-cpus "$server_cpus"); fi
  if [ -n "$client_cpus" ]; then cmd+=(--client-cpus "$client_cpus"); fi
  if [ "$execution" = "native" ]; then cmd+=(--native); fi
  if [ "$no_build" -eq 1 ]; then cmd+=(--no-build); fi

  local load_before load_after
  load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before $name"
  "${cmd[@]}" >"$base.source.out" 2>"$base.source.err" &
  delegated_pid=$!
  local p="" f="" found_port=0 i
  for ((i = 0; i < 36000; i++)); do
    for f in "$source_dir"/round1-*.peer.out; do
      if [ -f "$f" ]; then
        p="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$f" 2>/dev/null | head -n1)"
        if [ -n "$p" ]; then
          found_port=1
          break
        fi
      fi
    done
    [ "$found_port" -eq 1 ] && break
    if ! kill -0 "$delegated_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ "$found_port" -ne 1 ]; then
    local rc=0
    wait "$delegated_pid" || rc=$?
    delegated_pid=""
    tail -n 10 "$base.source.err" >&2 || true
    fail "run-client-investigation timing did not start a peer and announce PORT (exit $rc)"
  fi
  start_sampler "$p"

  local wait_seconds wait_ticks
  wait_seconds="$(awk -v a="$warmup_seconds" -v b="$measure_seconds" 'BEGIN { printf "%d", int(a + b + 180 + 0.999) }')"
  wait_ticks=$((wait_seconds * 20))
  for ((i = 0; i < wait_ticks; i++)); do
    kill -0 "$delegated_pid" 2>/dev/null || break
    sleep 0.05
  done
  if kill -0 "$delegated_pid" 2>/dev/null; then
    kill "$delegated_pid" 2>/dev/null || true
    wait "$delegated_pid" 2>/dev/null || true
    delegated_pid=""
    stop_sampler
    fail "run-client-investigation timing did not complete within ${wait_seconds}s"
  fi
  local rc=0
  wait "$delegated_pid" || rc=$?
  delegated_pid=""
  stop_sampler
  cp "$sampler_file" "$base.connections.samples" 2>/dev/null || true
  if [ "$rc" -ne 0 ]; then
    tail -n 10 "$base.source.err" >&2 || true
    fail "run-client-investigation timing failed with status $rc for $name"
  fi

  local row_count row_line
  row_count="$(grep -c '^cinv-timing ' "$base.source.out" 2>/dev/null || true)"
  [ "$row_count" -eq 1 ] || fail "expected one cinv-timing row for $name, got $row_count"
  row_line="$(grep '^cinv-timing ' "$base.source.out" | head -n 1)"
  [ -f "$source_dir/round1-${arm}-${proto}-${workload}-${handshake}.row" ] &&
    cp "$source_dir/round1-${arm}-${proto}-${workload}-${handshake}.row" "$base.cinv.row" 2>/dev/null || true
  if [ -f "$source_dir/round1-${arm}-${proto}-${workload}-${handshake}.peer.out" ]; then
    cp "$source_dir/round1-${arm}-${proto}-${workload}-${handshake}.peer.out" "$base.peer.out" 2>/dev/null || true
    cp "$source_dir/round1-${arm}-${proto}-${workload}-${handshake}.peer.err" "$base.peer.err" 2>/dev/null || true
  fi
  printf '%s\n' "$row_line" >"$base.row" || fail "could not write $base.row"
  load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after $name"

  local label="row $name"
  parse_kv_line "$row_line" "$label"
  for key in round arm client mode execution protocol workload runtime workers declared_workers \
    connections max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s \
    completed failed busy req_s p50_ns p99_ns window_cpu_s pre_window_cpu_s total_cpu_s \
    server_cpu_s load_before load_after peer_port pinning; do
    kv_req "$key" "$label"
  done
  if [ -n "${KV[total_wall_s]:-}" ]; then
    kv_3dec total_wall_s "$label"
  fi
  for key in round workers declared_workers connections m concurrency pending_limit completed \
    failed busy p50_ns p99_ns peer_port; do kv_uint "$key" "$label"; done
  for key in warmup_s measure_s wall_s req_s window_cpu_s pre_window_cpu_s total_cpu_s server_cpu_s; do
    kv_3dec "$key" "$label"
  done
  kv_num load_before "$label"
  kv_num load_after "$label"
  [ "${KV[round]}" = "1" ] || fail "$label: round=${KV[round]} expected 1"
  [ "${KV[arm]}" = "$arm" ] || fail "$label: arm mismatch"
  [ "${KV[client]}" = "$client" ] || fail "$label: client mismatch"
  [ "${KV[mode]}" = "timing" ] || fail "$label: mode mismatch"
  [ "${KV[execution]}" = "$execution" ] || fail "$label: execution mismatch"
  [ "${KV[protocol]}" = "$proto" ] || fail "$label: protocol mismatch"
  [ "${KV[workload]}" = "$workload" ] || fail "$label: workload mismatch"
  [ "${KV[runtime]}" = "$runtime" ] || fail "$label: runtime mismatch"
  [ "${KV[workers]}" = "$workers" ] || fail "$label: workers mismatch"
  [ "${KV[declared_workers]}" = "$declared" ] || fail "$label: declared_workers mismatch"
  [ "${KV[connections]}" = "$connections" ] || fail "$label: connections mismatch"
  [ "${KV[max_connections]}" = "$maxconn" ] || fail "$label: max_connections mismatch"
  [ "${KV[m]}" = "$m" ] || fail "$label: m mismatch"
  [ "${KV[concurrency]}" = "$concurrency" ] || fail "$label: concurrency mismatch"
  [ "${KV[pending_limit]}" = "$pending_limit" ] || fail "$label: pending_limit mismatch"
  [ "${KV[handshake]}" = "$handshake" ] || fail "$label: handshake mismatch"
  [ "${KV[warmup_s]}" = "$expected_warmup3" ] || fail "$label: warmup_s mismatch"
  [ "${KV[measure_s]}" = "$expected_measure3" ] || fail "$label: measure_s mismatch"
  [ "${KV[peer_port]}" = "$p" ] || fail "$label: peer_port=${KV[peer_port]} does not match observed peer port $p"
  [ "${KV[pinning]}" = "$pin_val" ] || fail "$label: pinning mismatch"
  [ "${KV[failed]}" -eq 0 ] || fail "$label: failed=${KV[failed]}"
  [ "${KV[busy]}" -eq 0 ] || fail "$label: busy=${KV[busy]}"
  [ "${KV[completed]}" -gt 0 ] || fail "$label: completed must be > 0"
  [ "${KV[p50_ns]}" -le "${KV[p99_ns]}" ] || fail "$label: p50_ns > p99_ns"
  validate_pinning_pattern "${KV[pinning]}" || fail "$label: malformed pinning"

  local obs
  obs="$(sampler_summary "$sampler_file")"
  read -r obs_samples obs_min obs_med obs_max <<<"$obs"
  [ "$obs_samples" -ge 1 ] || fail "$label: no connection samples"
  local cinv_total_wall_s
  if [ -n "${KV[total_wall_s]:-}" ]; then
    cinv_total_wall_s="${KV[total_wall_s]}"
  else
    cinv_total_wall_s="$(awk -v a="${KV[warmup_s]}" -v b="${KV[wall_s]}" 'BEGIN { printf "%.3f", a + b }')"
  fi
  local cinv_server_construction
  cinv_server_construction="$(server_construction_from_peer_file "$base.peer.out" "$server_wl" "$proto" "$m" "$label")" ||
    exit 1
  ROW=()
  ROW_BP_SUFFIX=0
  ROW[round]="$round"
  ROW[arm]="$arm"
  ROW[client]="$client"
  ROW[execution]="$execution"
  ROW[protocol]="$proto"
  ROW[workload]="$workload"
  ROW[runtime]="$runtime"
  ROW[workers]="$workers"
  ROW[declared_workers]="$declared"
  ROW[processes]=1
  ROW[clients]="$clients"
  ROW[connections]="$connections"
  ROW[max_connections]="$maxconn"
  ROW[m]="$m"
  ROW[concurrency]="$concurrency"
  ROW[pending_limit]="$pending_limit"
  ROW[handshake]="$handshake"
  ROW[warmup_s]="$expected_warmup3"
  ROW[measure_s]="$expected_measure3"
  ROW[wall_s]="${KV[wall_s]}"
  ROW[total_wall_s]="$cinv_total_wall_s"
  ROW[window_cpu_s]="${KV[window_cpu_s]}"
  ROW[pre_window_cpu_s]="${KV[pre_window_cpu_s]}"
  ROW[total_cpu_s]="${KV[total_cpu_s]}"
  ROW[completed]="${KV[completed]}"
  ROW[failed]="${KV[failed]}"
  ROW[busy]="${KV[busy]}"
  ROW[req_s]="${KV[req_s]}"
  ROW[p50_ns]="${KV[p50_ns]}"
  ROW[p99_ns]="${KV[p99_ns]}"
  ROW[p50_agg]=single
  ROW[p99_agg]=single
  ROW[client_cpu_s]="${KV[window_cpu_s]}"
  ROW[server_cpu_s]="${KV[server_cpu_s]}"
  ROW[cpu_construction]="client-window-self"
  ROW[load_before]="${KV[load_before]}"
  ROW[load_after]="${KV[load_after]}"
  ROW[peer_port]="$p"
  ROW[pinning]="$pin_val"
  ROW[declared_construction]="$(declared_construction_label "$arm" "$client" "$proto" "$runtime")"
  ROW[observed_connections_samples]="$obs_samples"
  ROW[observed_connections_min]="$obs_min"
  ROW[observed_connections_median]="$obs_med"
  ROW[observed_connections_max]="$obs_max"
  ROW[observation_source]="proc-net-tcp"
  ROW[observation_window]="peer-active"
  ROW[duplex_211]="$(duplex_211_label "$workload" "$client" "$arm")"
  ROW[backpressure_construction]="$(backpressure_construction_label "$workload" "$client")"
  ROW[source_harness]="run-client-investigation"
  ROW[source_row]="$base.row"
  ROW[client_process_model]="$(client_process_model_label "$client" "$runtime")"
  ROW[client_role]="client-vs-anchor"
  ROW[server_construction]="$cinv_server_construction"
  ROW[server_cpu_construction]="peer-proc-tree-invocation"
  classify_match_fields
  append_cscale_row "$label"
}

# ---------------------------------------------------------------------------
# Backend: direct LeanIn timing row via bench/scripts/client-scaling-leanin-driver.lean
# ---------------------------------------------------------------------------

validate_raw_leanin_row() {
  local row="$1" label="$2"
  local exp_execution="$3" exp_arm="$4" exp_proto="$5" exp_workload="$6"
  local exp_handshake="$7" exp_workers="$8" exp_declared="$9" exp_connections="${10}"
  local exp_maxconn="${11}" exp_m="${12}" exp_concurrency="${13}" exp_pending="${14}"
  local exp_warmup3="${15}" exp_measure3="${16}"
  local -a tokens
  read -r -a tokens <<<"$row"
  local joined="${tokens[*]}"
  if [[ $row != cinv-client\ * ]]; then
    fail "$label: raw driver row does not start with cinv-client"
  fi
  if [ "$row" != "$joined" ]; then
    fail "$label: raw driver row has leading, trailing or repeated whitespace"
  fi
  local expected_tokens=$((1 + ${#row_keys[@]}))
  if [ "${#tokens[@]}" -ne "$expected_tokens" ]; then
    fail "$label: raw driver row expected $expected_tokens tokens, got ${#tokens[@]}"
  fi
  local idx key token
  for ((idx = 0; idx < ${#row_keys[@]}; idx++)); do
    key="${row_keys[$idx]}"
    token="${tokens[$((idx + 1))]}"
    if [[ $token != "$key="* ]]; then
      fail "$label: raw driver row position $((idx + 2)) expected $key=<value>, got $token"
    fi
    if [ -z "${token#*=}" ]; then
      fail "$label: raw driver row empty value for $key"
    fi
  done
  parse_kv_line "$row" "$label raw driver row"
  [ "${KV[client]}" = "leanin" ] || fail "$label: raw client=${KV[client]} expected leanin"
  [ "${KV[mode]}" = "timing" ] || fail "$label: raw mode=${KV[mode]} expected timing"
  [ "${KV[execution]}" = "$exp_execution" ] || fail "$label: raw execution=${KV[execution]} expected $exp_execution"
  [ "${KV[arm]}" = "$exp_arm" ] || fail "$label: raw arm=${KV[arm]} expected $exp_arm"
  [ "${KV[protocol]}" = "$exp_proto" ] || fail "$label: raw protocol=${KV[protocol]} expected $exp_proto"
  [ "${KV[workload]}" = "$exp_workload" ] || fail "$label: raw workload=${KV[workload]} expected $exp_workload"
  [ "${KV[runtime]}" = "leanin" ] || fail "$label: raw runtime=${KV[runtime]} expected leanin"
  [ "${KV[workers]}" = "$exp_workers" ] || fail "$label: raw workers=${KV[workers]} expected $exp_workers"
  [ "${KV[declared_workers]}" = "$exp_declared" ] || fail "$label: raw declared_workers=${KV[declared_workers]} expected $exp_declared"
  [ "${KV[connections]}" = "$exp_connections" ] || fail "$label: raw connections=${KV[connections]} expected $exp_connections"
  [ "${KV[max_connections]}" = "$exp_maxconn" ] || fail "$label: raw max_connections=${KV[max_connections]} expected $exp_maxconn"
  [ "${KV[m]}" = "$exp_m" ] || fail "$label: raw m=${KV[m]} expected $exp_m"
  [ "${KV[concurrency]}" = "$exp_concurrency" ] || fail "$label: raw concurrency=${KV[concurrency]} expected $exp_concurrency"
  [ "${KV[pending_limit]}" = "$exp_pending" ] || fail "$label: raw pending_limit=${KV[pending_limit]} expected $exp_pending"
  [ "${KV[handshake]}" = "$exp_handshake" ] || fail "$label: raw handshake=${KV[handshake]} expected $exp_handshake"
  local field
  for field in workers declared_workers connections m concurrency pending_limit requests \
    completed failed busy p50_ns p99_ns h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns \
    h2_pull_total_ns run_p50_ns run_total_ns source_open_calls source_next_calls \
    source_open_ns source_next_ns; do
    [[ ${KV[$field]} =~ ^[0-9]+$ ]] ||
      fail "$label: raw $field is not an unsigned integer: ${KV[$field]}"
  done
  for field in warmup_s measure_s wall_s req_s window_cpu_s pre_window_cpu_s total_cpu_s total_wall_s; do
    [[ ${KV[$field]} =~ ^[0-9]+\.[0-9]{3}$ ]] ||
      fail "$label: raw $field is not a three-decimal number: ${KV[$field]}"
  done
  for field in max_ns; do
    [[ ${KV[$field]} =~ ^[0-9]+$ ]] ||
      fail "$label: raw $field is not an unsigned integer: ${KV[$field]}"
  done
  for field in sampler_buckets task_count; do
    [[ ${KV[$field]} =~ ^[1-9][0-9]*$ ]] ||
      fail "$label: raw $field is not a positive integer: ${KV[$field]}"
  done
  [ "${KV[sampler_kind]}" = "bounded-log-histogram" ] ||
    fail "$label: raw sampler_kind=${KV[sampler_kind]} expected bounded-log-histogram"
  [[ ${KV[lane_loops]} =~ ^[0-9]+:[0-9]+(,[0-9]+:[0-9]+)*$ ]] ||
    fail "$label: raw lane_loops is malformed: ${KV[lane_loops]}"
  [ "${KV[warmup_s]}" = "$exp_warmup3" ] || fail "$label: raw warmup_s=${KV[warmup_s]} expected $exp_warmup3"
  [ "${KV[measure_s]}" = "$exp_measure3" ] || fail "$label: raw measure_s=${KV[measure_s]} expected $exp_measure3"
  [ "$((10#${KV[completed]}))" -gt 0 ] || fail "$label: raw completed must be > 0"
  [ "$((10#${KV[failed]}))" -eq 0 ] || fail "$label: raw failed must be 0: ${KV[failed]}"
  [ "$((10#${KV[p50_ns]}))" -le "$((10#${KV[p99_ns]}))" ] ||
    fail "$label: raw p50_ns > p99_ns: ${KV[p50_ns]} > ${KV[p99_ns]}"
  local attempted=$((10#${KV[completed]} + 10#${KV[failed]} + 10#${KV[busy]}))
  [ "$((10#${KV[requests]}))" -eq "$attempted" ] ||
    fail "$label: raw requests=${KV[requests]} != completed+failed+busy $attempted"
}

run_leanin_row() {
  local round="$1" seq="$2" spec="$3"
  local arm proto workload server_wl client execution runtime workers declared \
    processes clients connections unit_connections maxconn m concurrency pending_limit \
    handshake tokio backend
  IFS='|' read -r arm proto workload server_wl client execution runtime workers declared \
    processes clients connections unit_connections maxconn m concurrency pending_limit \
    handshake tokio backend <<<"$spec"
  local name="round${round}-s${seq}-${arm}-${proto}-${workload}-mc${maxconn}-m${m}-c${concurrency}-${handshake}"
  local base="$out_dir_abs/$name"
  rm -f "$base.row" "$base.client.out" "$base.client.err" "$base.peer.out" \
    "$base.peer.err" "$base.connections.samples" "$base.source.out" "$base.source.err" \
    "$base.children.row" "$base.pidfile"
  local peer_out="$base.peer.out" peer_err="$base.peer.err"
  local client_out="$base.client.out" client_err="$base.client.err"
  local row_file="$base.row"
  local load_before load_after
  load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before $name"
  start_peer "$proto" "$server_wl" "$m" "$peer_out" "$peer_err"
  local peer_ticks_before peer_ticks_after
  peer_ticks_before="$(proc_tree_ticks "$server_pid")"
  peer_ticks_before="${peer_ticks_before:-0}"

  local client_fifo="$work_dir/client.fifo"
  rm -f "$client_fifo"
  mkfifo "$client_fifo" || fail "mkfifo failed for client"
  local -a driver_args=(
    --mode timing --execution "$execution" --arm "$arm" --port "$peer_port"
    --protocol "$proto" --workload "$workload" --workers "$workers"
    --max-connections "$maxconn" --m "$m" --concurrency "$concurrency"
    --handshake "$handshake" --clients "$clients" --pending-limit "$pending_limit"
    --warmup-seconds "$warmup_seconds" --measure-seconds "$measure_seconds"
  )
  local wait_seconds wait_ticks client_timeout
  wait_seconds="$(awk -v w="$warmup_seconds" -v m="$measure_seconds" 'BEGIN { printf "%d", int(w + m + 60 + 0.999) }')"
  client_timeout="$wait_seconds"
  if [ "$execution" = "native" ]; then
    if [ -n "$client_cpus" ]; then
      timeout --kill-after=5s "${client_timeout}s" taskset -c "$client_cpus" \
        "$leanin_native_bin" "${driver_args[@]}" \
        <"$client_fifo" >"$client_out" 2>"$client_err" &
    else
      timeout --kill-after=5s "${client_timeout}s" "$leanin_native_bin" \
        "${driver_args[@]}" <"$client_fifo" >"$client_out" 2>"$client_err" &
    fi
  else
    (
      cd packages/transport-leanin || exit 1
      if [ -n "$client_cpus" ]; then
        exec timeout --kill-after=5s "${client_timeout}s" lake env \
          taskset -c "$client_cpus" lean "${leanin_dynlibs[@]}" \
          --run ../../bench/scripts/client-scaling-leanin-driver.lean \
          "${driver_args[@]}"
      else
        exec timeout --kill-after=5s "${client_timeout}s" lake env \
          lean "${leanin_dynlibs[@]}" \
          --run ../../bench/scripts/client-scaling-leanin-driver.lean \
          "${driver_args[@]}"
      fi
    ) <"$client_fifo" >"$client_out" 2>"$client_err" &
  fi
  client_pid=$!
  exec 4>"$client_fifo"
  client_fd_open=1
  start_sampler "$peer_port"

  wait_ticks=$((wait_seconds * 20))
  local i found=0
  for ((i = 0; i < wait_ticks; i++)); do
    if grep -q '^cinv-client ' "$client_out" 2>/dev/null; then
      found=1
      break
    fi
    if ! kill -0 "$client_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ "$found" -ne 1 ]; then
    printf 'driver stderr:\n' >&2
    tail -n 20 "$client_err" >&2 || true
    fail "$name: direct LeanIn driver did not print a cinv-client row within ${wait_seconds}s"
  fi
  peer_ticks_after="$(proc_tree_ticks "$server_pid")"
  stop_sampler
  cp "$sampler_file" "$base.connections.samples" 2>/dev/null || true
  exec 4>&-
  client_fd_open=0
  local client_rc=0
  if wait_for_exit_ticks "$client_pid" 600; then
    wait "$client_pid" || client_rc=$?
  else
    kill "$client_pid" 2>/dev/null || true
    wait "$client_pid" 2>/dev/null || true
    client_rc=124
  fi
  client_pid=""
  if [ "$client_rc" -ne 0 ]; then
    printf 'driver stderr:\n' >&2
    tail -n 20 "$client_err" >&2 || true
    fail "$name: direct LeanIn driver exited with status $client_rc"
  fi
  if ! stop_peer; then
    printf 'peer stderr:\n' >&2
    tail -n 5 "$peer_err" >&2 || true
    fail "$name: peer exited nonzero"
  fi
  load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after $name"

  local row_count raw_line
  row_count="$(grep -c '^cinv-client ' "$client_out" 2>/dev/null || true)"
  [ "$row_count" -eq 1 ] || fail "$name: expected one cinv-client row, got $row_count"
  raw_line="$(grep '^cinv-client ' "$client_out" | head -n 1)"
  validate_raw_leanin_row "$raw_line" "row $name" "$execution" "$arm" "$proto" \
    "$workload" "$handshake" "$workers" "$declared" "$connections" "$maxconn" \
    "$m" "$concurrency" "$pending_limit" "$expected_warmup3" "$expected_measure3"

  local -a toks=()
  read -r -a toks <<<"$raw_line"
  local arm_value="" tok
  local -a field_tokens=()
  for tok in "${toks[@]:1}"; do
    if [[ $tok == arm=* ]]; then
      arm_value="${tok#arm=}"
    else
      field_tokens+=("$tok")
    fi
  done
  [ -n "$arm_value" ] || fail "$name: raw driver row missing arm field"
  if [ "$peer_ticks_after" -lt "$peer_ticks_before" ]; then
    peer_ticks_after="$peer_ticks_before"
  fi
  local server_cpu_s
  server_cpu_s="$(cpu_seconds_from_ticks "$peer_ticks_before" "$peer_ticks_after")"
  local timing_line="cinv-timing round=1 arm=$arm_value ${field_tokens[*]} server_cpu_s=$server_cpu_s load_before=$load_before load_after=$load_after peer_port=$peer_port pinning=$pin_val"
  printf '%s\n' "$timing_line" >"$row_file" || fail "could not write $row_file"

  local label="row $name"
  parse_kv_line "$timing_line" "$label"
  for key in round arm client mode execution protocol workload runtime workers declared_workers \
    connections max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s \
    completed failed busy req_s p50_ns p99_ns window_cpu_s pre_window_cpu_s total_cpu_s \
    requests h2_open_p50_ns h2_open_total_ns h2_pull_p50_ns h2_pull_total_ns run_p50_ns \
    run_total_ns source_open_calls source_next_calls source_open_ns source_next_ns \
    total_wall_s max_ns sampler_kind sampler_buckets task_count lane_loops \
    server_cpu_s load_before load_after peer_port pinning; do
    kv_req "$key" "$label"
  done
  for key in round workers declared_workers connections m concurrency pending_limit completed \
    failed busy p50_ns p99_ns requests peer_port h2_open_p50_ns h2_open_total_ns \
    h2_pull_p50_ns h2_pull_total_ns run_p50_ns run_total_ns source_open_calls \
    source_next_calls source_open_ns source_next_ns max_ns sampler_buckets task_count; do
    kv_uint "$key" "$label"
  done
  for key in warmup_s measure_s wall_s req_s window_cpu_s pre_window_cpu_s total_cpu_s \
    total_wall_s server_cpu_s; do
    kv_3dec "$key" "$label"
  done
  [ "${KV[sampler_kind]}" = "bounded-log-histogram" ] ||
    fail "$label: sampler_kind=${KV[sampler_kind]} expected bounded-log-histogram"
  [[ ${KV[lane_loops]} =~ ^[0-9]+:[0-9]+(,[0-9]+:[0-9]+)*$ ]] ||
    fail "$label: lane_loops is malformed: ${KV[lane_loops]}"
  kv_num load_before "$label"
  kv_num load_after "$label"
  [ "${KV[round]}" = "1" ] || fail "$label: round=${KV[round]} expected 1"
  [ "${KV[arm]}" = "$arm" ] || fail "$label: arm mismatch"
  [ "${KV[client]}" = "$client" ] || fail "$label: client mismatch"
  [ "${KV[mode]}" = "timing" ] || fail "$label: mode mismatch"
  [ "${KV[execution]}" = "$execution" ] || fail "$label: execution mismatch"
  [ "${KV[protocol]}" = "$proto" ] || fail "$label: protocol mismatch"
  [ "${KV[workload]}" = "$workload" ] || fail "$label: workload mismatch"
  [ "${KV[runtime]}" = "$runtime" ] || fail "$label: runtime mismatch"
  [ "${KV[workers]}" = "$workers" ] || fail "$label: workers mismatch"
  [ "${KV[declared_workers]}" = "$declared" ] || fail "$label: declared_workers mismatch"
  [ "${KV[connections]}" = "$connections" ] || fail "$label: connections mismatch"
  [ "${KV[max_connections]}" = "$maxconn" ] || fail "$label: max_connections mismatch"
  [ "${KV[m]}" = "$m" ] || fail "$label: m mismatch"
  [ "${KV[concurrency]}" = "$concurrency" ] || fail "$label: concurrency mismatch"
  [ "${KV[pending_limit]}" = "$pending_limit" ] || fail "$label: pending_limit mismatch"
  [ "${KV[handshake]}" = "$handshake" ] || fail "$label: handshake mismatch"
  [ "${KV[warmup_s]}" = "$expected_warmup3" ] || fail "$label: warmup_s mismatch"
  [ "${KV[measure_s]}" = "$expected_measure3" ] || fail "$label: measure_s mismatch"
  [ "${KV[peer_port]}" = "$peer_port" ] || fail "$label: peer_port mismatch"
  [ "${KV[pinning]}" = "$pin_val" ] || fail "$label: pinning mismatch"
  [ "${KV[failed]}" -eq 0 ] || fail "$label: failed=${KV[failed]}"
  [ "${KV[busy]}" -eq 0 ] || fail "$label: busy=${KV[busy]}"
  [ "$((10#${KV[completed]}))" -gt 0 ] || fail "$label: completed must be > 0"
  [ "$((10#${KV[p50_ns]}))" -le "$((10#${KV[p99_ns]}))" ] || fail "$label: p50_ns > p99_ns"
  local attempted=$((10#${KV[completed]} + 10#${KV[failed]} + 10#${KV[busy]}))
  [ "$((10#${KV[requests]}))" -eq "$attempted" ] ||
    fail "$label: requests=${KV[requests]} != completed+failed+busy $attempted"
  validate_pinning_pattern "${KV[pinning]}" || fail "$label: malformed pinning"

  local obs
  obs="$(sampler_summary "$sampler_file")"
  read -r obs_samples obs_min obs_med obs_max <<<"$obs"
  [ "$obs_samples" -ge 1 ] || fail "$label: no connection samples"
  ROW=()
  ROW_BP_SUFFIX=0
  ROW[round]="$round"
  ROW[arm]="$arm"
  ROW[client]="$client"
  ROW[execution]="$execution"
  ROW[protocol]="$proto"
  ROW[workload]="$workload"
  ROW[runtime]="$runtime"
  ROW[workers]="$workers"
  ROW[declared_workers]="$declared"
  ROW[processes]=1
  ROW[clients]="$clients"
  ROW[connections]="$connections"
  ROW[max_connections]="$maxconn"
  ROW[m]="$m"
  ROW[concurrency]="$concurrency"
  ROW[pending_limit]="$pending_limit"
  ROW[handshake]="$handshake"
  ROW[warmup_s]="$expected_warmup3"
  ROW[measure_s]="$expected_measure3"
  ROW[wall_s]="${KV[wall_s]}"
  ROW[total_wall_s]="${KV[total_wall_s]}"
  ROW[window_cpu_s]="${KV[window_cpu_s]}"
  ROW[pre_window_cpu_s]="${KV[pre_window_cpu_s]}"
  ROW[total_cpu_s]="${KV[total_cpu_s]}"
  ROW[completed]="${KV[completed]}"
  ROW[failed]="${KV[failed]}"
  ROW[busy]="${KV[busy]}"
  ROW[req_s]="${KV[req_s]}"
  ROW[p50_ns]="${KV[p50_ns]}"
  ROW[p99_ns]="${KV[p99_ns]}"
  ROW[p50_agg]=single
  ROW[p99_agg]=single
  ROW[client_cpu_s]="${KV[window_cpu_s]}"
  ROW[server_cpu_s]="${KV[server_cpu_s]}"
  ROW[cpu_construction]="client-window-self"
  ROW[load_before]="${KV[load_before]}"
  ROW[load_after]="${KV[load_after]}"
  ROW[peer_port]="$peer_port"
  ROW[pinning]="$pin_val"
  ROW[declared_construction]="$(declared_construction_label "$arm" "$client" "$proto" "$runtime")"
  ROW[observed_connections_samples]="$obs_samples"
  ROW[observed_connections_min]="$obs_min"
  ROW[observed_connections_median]="$obs_med"
  ROW[observed_connections_max]="$obs_max"
  ROW[observation_source]="proc-net-tcp"
  ROW[observation_window]="peer-active"
  ROW[duplex_211]="$(duplex_211_label "$workload" "$client" "$arm")"
  ROW[backpressure_construction]="$(backpressure_construction_label "$workload" "$client")"
  ROW[source_harness]="client-scaling-leanin-driver"
  ROW[source_row]="$base.row"
  ROW[client_process_model]="$(client_process_model_label "$client" "$runtime")"
  ROW[client_role]="client-vs-anchor"
  ROW[server_construction]="$peer_server_construction"
  ROW[server_cpu_construction]="peer-proc-tree-invocation"
  classify_match_fields
  append_cscale_row "$label"
}

# ---------------------------------------------------------------------------
# Backend: delegated run-client-perf.sh backpressure row
# ---------------------------------------------------------------------------

run_c1bp_row() {
  local round="$1" seq="$2" spec="$3"
  local arm proto workload server_wl client execution runtime workers declared \
    processes clients connections unit_connections maxconn m concurrency pending_limit \
    handshake tokio backend
  IFS='|' read -r arm proto workload server_wl client execution runtime workers declared \
    processes clients connections unit_connections maxconn m concurrency pending_limit \
    handshake tokio backend <<<"$spec"
  local name="round${round}-s${seq}-${arm}-${proto}-${workload}-mc${maxconn}-m${m}-c${concurrency}-${handshake}"
  local base="$out_dir_abs/$name"
  rm -f "$base.row" "$base.source.out" "$base.source.err" "$base.peer.out" "$base.peer.err" "$base.connections.samples"
  local source_dir="$out_dir_abs/source/$name"
  mkdir -p "$source_dir" || fail "could not create delegated source directory $source_dir"
  local -a cmd=(bash bench/scripts/run-client-perf.sh --arms "$arm"
    --workloads backpressure --rounds 1 --warmup-seconds "$warmup_seconds"
    --measure-seconds "$measure_seconds" --out "$source_dir")
  if [ -n "$server_cpus" ]; then cmd+=(--server-cpus "$server_cpus"); fi
  if [ -n "$client_cpus" ]; then cmd+=(--client-cpus "$client_cpus"); fi

  local load_before load_after
  load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before $name"
  "${cmd[@]}" >"$base.source.out" 2>"$base.source.err" &
  delegated_pid=$!
  local pbase="round1-${arm}-${proto}-backpressure-mc${maxconn}-m${m}-c${concurrency}-none"
  local peer_out_file="$source_dir/$pbase.peer.out"
  local p="" found_port=0 i
  for ((i = 0; i < 36000; i++)); do
    if [ -f "$peer_out_file" ]; then
      p="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$peer_out_file" 2>/dev/null | head -n1)"
      if [ -n "$p" ]; then
        found_port=1
        break
      fi
    fi
    if ! kill -0 "$delegated_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ "$found_port" -ne 1 ]; then
    local rc=0
    wait "$delegated_pid" || rc=$?
    delegated_pid=""
    tail -n 10 "$base.source.err" >&2 || true
    fail "run-client-perf backpressure did not start a peer for protocol $proto and announce PORT (exit $rc)"
  fi
  start_sampler "$p"

  local wait_seconds wait_ticks
  wait_seconds="$(awk -v a="$warmup_seconds" -v b="$measure_seconds" 'BEGIN { printf "%d", int(a + b + 180 + 0.999) }')"
  wait_ticks=$((wait_seconds * 20))
  for ((i = 0; i < wait_ticks; i++)); do
    kill -0 "$delegated_pid" 2>/dev/null || break
    sleep 0.05
  done
  if kill -0 "$delegated_pid" 2>/dev/null; then
    kill "$delegated_pid" 2>/dev/null || true
    wait "$delegated_pid" 2>/dev/null || true
    delegated_pid=""
    stop_sampler
    fail "run-client-perf backpressure did not complete within ${wait_seconds}s"
  fi
  local rc=0
  wait "$delegated_pid" || rc=$?
  delegated_pid=""
  stop_sampler
  cp "$sampler_file" "$base.connections.samples" 2>/dev/null || true
  if [ "$rc" -ne 0 ]; then
    tail -n 10 "$base.source.err" >&2 || true
    fail "run-client-perf backpressure failed with status $rc for $name"
  fi

  local -a cperf_core_keys=(round arm client runtime protocol workload workers clients
    connections max_connections m concurrency pending_limit handshake warmup_s measure_s
    wall_s completed failed busy req_s p50_ns p99_ns client_cpu_s server_cpu_s load_before
    load_after peer_port)
  local -a cperf_tail_keys=(total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s
    client_process_model client_role server_construction server_cpu_construction
    match_class matched_against diagnostic_reason cpu_construction)
  local row_line="" row_count=0 matched_count=0 scan_line
  while IFS= read -r scan_line; do
    case "$scan_line" in
    cperf\ *)
      row_count=$((row_count + 1))
      parse_kv_line "$scan_line" "cperf row $row_count for $name"
      if [ "${KV[arm]:-}" = "$arm" ] && [ "${KV[protocol]:-}" = "$proto" ] &&
        [ "${KV[workload]:-}" = "backpressure" ]; then
        matched_count=$((matched_count + 1))
        row_line="$scan_line"
      fi
      ;;
    cperf-headroom\ *)
      ;;
    cperf-construction\ *)
      fail "$name: unexpected cperf-construction companion row"
      ;;
    esac
  done <"$base.source.out"
  [ "$row_count" -ge 1 ] || fail "run-client-perf emitted no cperf rows for $name"
  [ "$matched_count" -eq 1 ] ||
    fail "expected one cperf row for $arm $proto backpressure in $name, got $matched_count (of $row_count total; run-client-perf runs both LeanIn protocols)"
  if [ -f "$source_dir/$pbase.peer.out" ]; then
    cp "$source_dir/$pbase.peer.out" "$base.peer.out" 2>/dev/null || true
    cp "$source_dir/$pbase.peer.err" "$base.peer.err" 2>/dev/null || true
  fi
  printf '%s\n' "$row_line" >"$base.row" || fail "could not write $base.row"
  load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after $name"

  local label="row $name"
  parse_kv_line "$row_line" "$label"
  for key in round arm client runtime protocol workload workers clients connections \
    max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s \
    completed failed busy req_s p50_ns p99_ns client_cpu_s server_cpu_s load_before \
    load_after peer_port "${cperf_tail_keys[@]}"; do
    kv_req "$key" "$label"
  done
  local -a cperf_toks=()
  read -r -a cperf_toks <<<"$row_line"
  local suffix_expect=0
  if [ "$client" = "leanin" ] && [ "$proto" = "h2" ]; then suffix_expect=1; fi
  local cperf_expected_tokens=$((1 + ${#cperf_core_keys[@]} + ${#cperf_tail_keys[@]} + 2 * suffix_expect))
  [ "${#cperf_toks[@]}" -eq "$cperf_expected_tokens" ] ||
    fail "$label: cperf row expected $cperf_expected_tokens tokens, got ${#cperf_toks[@]}"
  local idx key token tail_base=$((1 + ${#cperf_core_keys[@]}))
  for ((idx = 0; idx < ${#cperf_core_keys[@]}; idx++)); do
    key="${cperf_core_keys[$idx]}"
    token="${cperf_toks[$((idx + 1))]}"
    [[ $token == "$key="* ]] ||
      fail "$label: cperf row position $((idx + 2)) expected $key=<value>, got '$token'"
  done
  for ((idx = 0; idx < ${#cperf_tail_keys[@]}; idx++)); do
    key="${cperf_tail_keys[$idx]}"
    token="${cperf_toks[$((tail_base + idx))]}"
    [[ $token == "$key="* ]] ||
      fail "$label: cperf row position $((tail_base + idx + 1)) expected $key=<value>, got '$token'"
  done
  if [ "$suffix_expect" -eq 1 ]; then
    [ "${cperf_toks[$((tail_base + ${#cperf_tail_keys[@]}))]}" = "backpressure_prefix_bytes=98304" ] ||
      fail "$label: cperf backpressure suffix not last"
    [ "${cperf_toks[$((tail_base + ${#cperf_tail_keys[@]} + 1))]}" = "backpressure_cancel=true" ] ||
      fail "$label: cperf backpressure suffix not last"
  fi
  for key in round workers clients connections m concurrency pending_limit completed failed \
    busy p50_ns p99_ns peer_port; do kv_uint "$key" "$label"; done
  for key in warmup_s measure_s wall_s req_s client_cpu_s server_cpu_s \
    total_wall_s window_cpu_s pre_window_cpu_s total_cpu_s; do
    kv_3dec "$key" "$label"
  done
  kv_num load_before "$label"
  kv_num load_after "$label"
  [ "${KV[client_cpu_s]}" = "${KV[window_cpu_s]}" ] ||
    fail "$label: cperf client_cpu_s != window_cpu_s"
  [ "${KV[round]}" = "1" ] || fail "$label: round expected 1"
  [ "${KV[arm]}" = "$arm" ] || fail "$label: arm mismatch"
  [ "${KV[client]}" = "$client" ] || fail "$label: client mismatch"
  [ "${KV[runtime]}" = "$runtime" ] || fail "$label: runtime mismatch"
  [ "${KV[protocol]}" = "$proto" ] || fail "$label: protocol mismatch"
  [ "${KV[workload]}" = "backpressure" ] || fail "$label: workload mismatch"
  [ "${KV[workers]}" = "$workers" ] || fail "$label: workers mismatch"
  [ "${KV[clients]}" = "$clients" ] || fail "$label: clients mismatch"
  [ "${KV[connections]}" = "$connections" ] || fail "$label: connections mismatch"
  [ "${KV[max_connections]}" = "$maxconn" ] || fail "$label: max_connections mismatch"
  [ "${KV[m]}" = "$m" ] || fail "$label: m mismatch"
  [ "${KV[concurrency]}" = "$concurrency" ] || fail "$label: concurrency mismatch"
  [ "${KV[pending_limit]}" = "$pending_limit" ] || fail "$label: pending_limit mismatch"
  [ "${KV[warmup_s]}" = "$expected_warmup3" ] || fail "$label: warmup_s mismatch"
  [ "${KV[measure_s]}" = "$expected_measure3" ] || fail "$label: measure_s mismatch"
  [ "${KV[peer_port]}" = "$p" ] || fail "$label: peer_port mismatch"
  [ "${KV[failed]}" -eq 0 ] || fail "$label: failed=${KV[failed]}"
  [ "${KV[busy]}" -eq 0 ] || fail "$label: busy=${KV[busy]}"
  [ "${KV[completed]}" -gt 0 ] || fail "$label: completed must be > 0"
  [ "${KV[p50_ns]}" -le "${KV[p99_ns]}" ] || fail "$label: p50_ns > p99_ns"
  local source_handshake="${KV[handshake]}"
  if [ "$suffix_expect" -eq 1 ]; then
    [ "$source_handshake" = "cold" ] || fail "$label: LeanIn h2 backpressure row handshake expected cold, got $source_handshake"
    [ "${KV[backpressure_prefix_bytes]:-}" = "98304" ] || fail "$label: missing backpressure_prefix_bytes=98304"
    [ "${KV[backpressure_cancel]:-}" = "true" ] || fail "$label: missing backpressure_cancel=true"
  else
    [ "$source_handshake" = "none" ] || fail "$label: backpressure row handshake expected none, got $source_handshake"
    [ -z "${KV[backpressure_prefix_bytes]:-}" ] || fail "$label: unexpected backpressure_prefix_bytes"
    [ -z "${KV[backpressure_cancel]:-}" ] || fail "$label: unexpected backpressure_cancel"
  fi
  local expected_cpm expected_cpu_construction
  expected_cpm="$(client_process_model_label "$client" "$runtime")"
  [ "${KV[client_process_model]}" = "$expected_cpm" ] ||
    fail "$label: cperf client_process_model=${KV[client_process_model]} expected $expected_cpm"
  [ "${KV[client_role]}" = "client-vs-anchor" ] || fail "$label: cperf client_role mismatch"
  [ "${KV[match_class]}" = "diagnostic-only" ] || fail "$label: cperf match_class mismatch"
  [ "${KV[matched_against]}" = "none" ] || fail "$label: cperf matched_against mismatch"
  [ "${KV[diagnostic_reason]}" = "focused-client-harness" ] ||
    fail "$label: cperf diagnostic_reason mismatch"
  [ "${KV[server_cpu_construction]}" = "peer-proc-tree-invocation" ] ||
    fail "$label: cperf server_cpu_construction mismatch"
  [[ ${KV[server_construction]} =~ ^anchor-hyper\;runtime=(single|multi)\;workers=[1-9][0-9]*\;declared_workers=([1-9][0-9]*|auto)\;workload=[a-z]+\;max_streams=[0-9]+$ ]] ||
    fail "$label: cperf server_construction invalid: ${KV[server_construction]}"
  if [ "$client" = "leanin" ]; then
    expected_cpu_construction="client-window-self"
  else
    expected_cpu_construction="std-invocation-proc-tree"
  fi
  [ "${KV[cpu_construction]}" = "$expected_cpu_construction" ] ||
    fail "$label: cperf cpu_construction=${KV[cpu_construction]} expected $expected_cpu_construction"

  local obs
  obs="$(sampler_summary "$sampler_file")"
  read -r obs_samples obs_min obs_med obs_max <<<"$obs"
  [ "$obs_samples" -ge 1 ] || fail "$label: no connection samples"
  ROW=()
  ROW_BP_SUFFIX="$suffix_expect"
  ROW[round]="$round"
  ROW[arm]="$arm"
  ROW[client]="$client"
  ROW[execution]="interpreted"
  ROW[protocol]="$proto"
  ROW[workload]="$workload"
  ROW[runtime]="$runtime"
  ROW[workers]="$workers"
  ROW[declared_workers]="$workers"
  ROW[processes]=1
  ROW[clients]="$clients"
  ROW[connections]="$connections"
  ROW[max_connections]="$maxconn"
  ROW[m]="$m"
  ROW[concurrency]="$concurrency"
  ROW[pending_limit]="$pending_limit"
  ROW[handshake]="$source_handshake"
  ROW[warmup_s]="$expected_warmup3"
  ROW[measure_s]="$expected_measure3"
  ROW[wall_s]="${KV[wall_s]}"
  ROW[total_wall_s]="${KV[total_wall_s]}"
  ROW[window_cpu_s]="${KV[window_cpu_s]}"
  ROW[pre_window_cpu_s]="${KV[pre_window_cpu_s]}"
  ROW[total_cpu_s]="${KV[total_cpu_s]}"
  ROW[completed]="${KV[completed]}"
  ROW[failed]="${KV[failed]}"
  ROW[busy]="${KV[busy]}"
  ROW[req_s]="${KV[req_s]}"
  ROW[p50_ns]="${KV[p50_ns]}"
  ROW[p99_ns]="${KV[p99_ns]}"
  ROW[p50_agg]=single
  ROW[p99_agg]=single
  ROW[client_cpu_s]="${KV[client_cpu_s]}"
  ROW[server_cpu_s]="${KV[server_cpu_s]}"
  ROW[cpu_construction]="$expected_cpu_construction"
  ROW[load_before]="${KV[load_before]}"
  ROW[load_after]="${KV[load_after]}"
  ROW[peer_port]="$p"
  ROW[pinning]="$pin_val"
  ROW[declared_construction]="$(declared_construction_label "$arm" "$client" "$proto" "$runtime")"
  ROW[observed_connections_samples]="$obs_samples"
  ROW[observed_connections_min]="$obs_min"
  ROW[observed_connections_median]="$obs_med"
  ROW[observed_connections_max]="$obs_max"
  ROW[observation_source]="proc-net-tcp"
  ROW[observation_window]="peer-active"
  ROW[duplex_211]="$(duplex_211_label "$workload" "$client" "$arm")"
  ROW[backpressure_construction]="delegated-c1"
  ROW[source_harness]="run-client-perf"
  ROW[source_row]="$base.row"
  ROW[client_process_model]="${KV[client_process_model]}"
  ROW[client_role]="${KV[client_role]}"
  ROW[server_construction]="${KV[server_construction]}"
  ROW[server_cpu_construction]="${KV[server_cpu_construction]}"
  classify_match_fields
  append_cscale_row "$label"
}

# ---------------------------------------------------------------------------
# Backend: direct anchor row (Node single or hyper client)
# ---------------------------------------------------------------------------

run_anchor_row() {
  local round="$1" seq="$2" spec="$3"
  local arm proto workload server_wl client execution runtime workers declared \
    processes clients connections unit_connections maxconn m concurrency pending_limit \
    handshake tokio backend
  IFS='|' read -r arm proto workload server_wl client execution runtime workers declared \
    processes clients connections unit_connections maxconn m concurrency pending_limit \
    handshake tokio backend <<<"$spec"
  local name="round${round}-s${seq}-${arm}-${proto}-${workload}-mc${maxconn}-m${m}-c${concurrency}-${handshake}"
  local base="$out_dir_abs/$name"
  rm -f "$base.row" "$base.source.out" "$base.source.err" "$base.peer.out" "$base.peer.err" \
    "$base.connections.samples" "$base.client.out" "$base.client.err"
  local peer_out="$base.peer.out" peer_err="$base.peer.err"
  local client_out="$base.client.out" client_err="$base.client.err"
  local load_before load_after
  load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before $name"
  start_peer "$proto" "$server_wl" "$m" "$peer_out" "$peer_err"
  local peer_ticks_before peer_ticks_after
  peer_ticks_before="$(proc_tree_ticks "$server_pid")"
  peer_ticks_before="${peer_ticks_before:-0}"

  local client_fifo="$work_dir/client.fifo"
  rm -f "$client_fifo"
  mkfifo "$client_fifo" || fail "mkfifo failed for client"
  local metrics_dir
  metrics_dir="$(mktemp -d "$work_dir/metrics.XXXXXX")" ||
    fail "failed to create per-row metrics directory for $name"
  local -a cmd=()
  if [ -n "$client_cpus" ]; then cmd+=(taskset -c "$client_cpus"); fi
  local source_harness_name
  if [ "$backend" = "node-single" ]; then
    cmd+=(node bench/anchor-node/client.mjs --proto "$proto" --host 127.0.0.1 --port "$peer_port"
      --workload "$workload" --warmup-seconds "$warmup_seconds" --measure-seconds "$measure_seconds"
      --connections "$unit_connections" --max-connections "$maxconn" --m "$m"
      --concurrency "$concurrency" --handshake "$handshake")
    source_harness_name="anchor-node-client"
  else
    cmd+=("$anchor_bin" --role client --proto "$proto" --host 127.0.0.1 --port "$peer_port"
      --runtime "$runtime")
    if [ "$runtime" = "multi" ]; then cmd+=(--tokio-workers "$tokio"); fi
    cmd+=(--workload "$workload" --warmup-seconds "$warmup_seconds" --measure-seconds "$measure_seconds"
      --connections "$unit_connections" --max-connections "$maxconn" --m "$m"
      --concurrency "$concurrency" --handshake "$handshake")
    source_harness_name="anchor-hyper-client"
  fi
  ANCHOR_METRICS_DIR="$metrics_dir" "${cmd[@]}" <"$client_fifo" >"$client_out" 2>"$client_err" &
  client_pid=$!
  exec 4>"$client_fifo"
  client_fd_open=1
  start_sampler "$peer_port"

  local wait_seconds wait_ticks i found=0
  wait_seconds="$(awk -v a="$warmup_seconds" -v b="$measure_seconds" 'BEGIN { printf "%d", int(a + b + 60 + 0.999) }')"
  wait_ticks=$((wait_seconds * 20))
  for ((i = 0; i < wait_ticks; i++)); do
    if grep -q '^cperf-client ' "$client_out" 2>/dev/null; then
      found=1
      break
    fi
    if ! kill -0 "$client_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ "$found" -ne 1 ]; then
    printf 'client stderr:\n' >&2
    tail -n 10 "$client_err" >&2 || true
    fail "$name: client did not print a cperf-client row within ${wait_seconds}s"
  fi
  peer_ticks_after="$(proc_tree_ticks "$server_pid")"
  stop_sampler
  cp "$sampler_file" "$base.connections.samples" 2>/dev/null || true
  exec 4>&-
  client_fd_open=0
  local client_rc=0
  if wait_for_exit_ticks "$client_pid" 600; then
    wait "$client_pid" || client_rc=$?
  else
    kill "$client_pid" 2>/dev/null || true
    wait "$client_pid" 2>/dev/null || true
    client_rc=124
  fi
  client_pid=""
  if [ "$client_rc" -ne 0 ]; then
    printf 'client stderr:\n' >&2
    tail -n 10 "$client_err" >&2 || true
    fail "$name: client exited with status $client_rc"
  fi
  if ! stop_peer; then
    printf 'peer stderr:\n' >&2
    tail -n 5 "$peer_err" >&2 || true
    fail "$name: peer exited nonzero"
  fi
  load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after $name"

  local row_count row_line
  row_count="$(grep -c '^cperf-client ' "$client_out" 2>/dev/null || true)"
  [ "$row_count" -eq 1 ] || fail "$name: expected one cperf-client row, got $row_count"
  row_line="$(grep '^cperf-client ' "$client_out" | head -n 1)"
  printf '%s\n' "$row_line" >"$base.row" || fail "could not write $base.row"

  local label="row $name"
  parse_kv_line "$row_line" "$label"
  local -a raw_keys=(client protocol workload runtime workers declared_workers connections
    max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s completed
    failed busy req_s p50_ns p99_ns)
  [ "$(awk '{print NF}' <<<"$row_line")" -eq $((1 + ${#raw_keys[@]})) ] ||
    fail "$label: unexpected cperf-client token count"
  local raw_key idx token
  local -a toks=()
  read -r -a toks <<<"$row_line"
  for ((idx = 0; idx < ${#raw_keys[@]}; idx++)); do
    raw_key="${raw_keys[$idx]}"
    token="${toks[$((idx + 1))]}"
    [[ $token == "$raw_key="* ]] || fail "$label: position $((idx + 2)) expected $raw_key=<value>"
  done
  for key in workers declared_workers connections m concurrency pending_limit completed failed \
    busy p50_ns p99_ns; do kv_uint "$key" "$label"; done
  for key in warmup_s measure_s wall_s req_s; do kv_3dec "$key" "$label"; done
  local exp_client="$client" exp_runtime="$runtime"
  [ "${KV[client]}" = "$exp_client" ] || fail "$label: client mismatch"
  [ "${KV[protocol]}" = "$proto" ] || fail "$label: protocol mismatch"
  [ "${KV[workload]}" = "$workload" ] || fail "$label: workload mismatch"
  [ "${KV[runtime]}" = "$exp_runtime" ] || fail "$label: runtime mismatch"
  [ "${KV[workers]}" = "$workers" ] || fail "$label: workers mismatch"
  [ "${KV[declared_workers]}" = "$declared" ] || fail "$label: declared_workers mismatch"
  [ "${KV[connections]}" = "$unit_connections" ] || fail "$label: connections mismatch"
  [ "${KV[max_connections]}" = "$maxconn" ] || fail "$label: max_connections mismatch"
  [ "${KV[m]}" = "$m" ] || fail "$label: m mismatch"
  [ "${KV[concurrency]}" = "$concurrency" ] || fail "$label: concurrency mismatch"
  [ "${KV[pending_limit]}" = "$concurrency" ] || fail "$label: pending_limit mismatch"
  [ "${KV[handshake]}" = "$handshake" ] || fail "$label: handshake mismatch"
  [ "${KV[warmup_s]}" = "$expected_warmup3" ] || fail "$label: warmup_s mismatch"
  [ "${KV[measure_s]}" = "$expected_measure3" ] || fail "$label: measure_s mismatch"
  [ "${KV[completed]}" -gt 0 ] || fail "$label: completed must be > 0"
  [ "${KV[failed]}" -eq 0 ] || fail "$label: failed=${KV[failed]}"
  [ "${KV[busy]}" -eq 0 ] || fail "$label: busy=${KV[busy]}"
  [ "${KV[p50_ns]}" -le "${KV[p99_ns]}" ] || fail "$label: p50_ns > p99_ns"
  read_single_metrics_dir "$metrics_dir" "$label"
  [ "$MC_MEASURE_WALL_S" = "${KV[wall_s]}" ] ||
    fail "$label: metrics measure_wall_s=$MC_MEASURE_WALL_S != raw wall_s=${KV[wall_s]}"

  local obs
  obs="$(sampler_summary "$sampler_file")"
  read -r obs_samples obs_min obs_med obs_max <<<"$obs"
  [ "$obs_samples" -ge 1 ] || fail "$label: no connection samples"
  ROW=()
  ROW_BP_SUFFIX=0
  ROW[round]="$round"
  ROW[arm]="$arm"
  ROW[client]="$client"
  ROW[execution]="anchor"
  ROW[protocol]="$proto"
  ROW[workload]="$workload"
  ROW[runtime]="$runtime"
  ROW[workers]="$workers"
  ROW[declared_workers]="$declared"
  ROW[processes]=1
  ROW[clients]=1
  ROW[connections]="$connections"
  ROW[max_connections]="$maxconn"
  ROW[m]="$m"
  ROW[concurrency]="$concurrency"
  ROW[pending_limit]="$pending_limit"
  ROW[handshake]="$handshake"
  ROW[warmup_s]="$expected_warmup3"
  ROW[measure_s]="$expected_measure3"
  ROW[wall_s]="${KV[wall_s]}"
  ROW[total_wall_s]="$MC_TOTAL_WALL_S"
  ROW[window_cpu_s]="$MC_WINDOW_CPU_S"
  ROW[pre_window_cpu_s]="$MC_PRE_WINDOW_CPU_S"
  ROW[total_cpu_s]="$MC_TOTAL_CPU_S"
  ROW[completed]="${KV[completed]}"
  ROW[failed]="${KV[failed]}"
  ROW[busy]="${KV[busy]}"
  ROW[req_s]="${KV[req_s]}"
  ROW[p50_ns]="${KV[p50_ns]}"
  ROW[p99_ns]="${KV[p99_ns]}"
  ROW[p50_agg]=single
  ROW[p99_agg]=single
  ROW[client_cpu_s]="$MC_WINDOW_CPU_S"
  ROW[server_cpu_s]="$(cpu_seconds_from_ticks "$peer_ticks_before" "$peer_ticks_after")"
  ROW[cpu_construction]="client-window-self"
  ROW[load_before]="$load_before"
  ROW[load_after]="$load_after"
  ROW[peer_port]="$peer_port"
  ROW[pinning]="$pin_val"
  ROW[declared_construction]="$(declared_construction_label "$arm" "$client" "$proto" "$runtime")"
  ROW[observed_connections_samples]="$obs_samples"
  ROW[observed_connections_min]="$obs_min"
  ROW[observed_connections_median]="$obs_med"
  ROW[observed_connections_max]="$obs_max"
  ROW[observation_source]="proc-net-tcp"
  ROW[observation_window]="client-run"
  ROW[duplex_211]="$(duplex_211_label "$workload" "$client" "$arm")"
  ROW[backpressure_construction]="$(backpressure_construction_label "$workload" "$client")"
  ROW[source_harness]="$source_harness_name"
  ROW[source_row]="$base.row"
  ROW[client_process_model]="$(client_process_model_label "$client" "$runtime")"
  ROW[client_role]="client-vs-anchor"
  ROW[server_construction]="$peer_server_construction"
  ROW[server_cpu_construction]="peer-proc-tree-invocation"
  classify_match_fields
  append_cscale_row "$label"
}

# ---------------------------------------------------------------------------
# Backend: Node multi-process cluster row
# ---------------------------------------------------------------------------

run_cluster_row() {
  local round="$1" seq="$2" spec="$3"
  local arm proto workload server_wl client execution runtime workers declared \
    processes clients connections unit_connections maxconn m concurrency pending_limit \
    handshake tokio backend
  IFS='|' read -r arm proto workload server_wl client execution runtime workers declared \
    processes clients connections unit_connections maxconn m concurrency pending_limit \
    handshake tokio backend <<<"$spec"
  local name="round${round}-s${seq}-${arm}-${proto}-${workload}-mc${maxconn}-m${m}-c${concurrency}-${handshake}"
  local base="$out_dir_abs/$name"
  rm -f "$base.row" "$base.source.out" "$base.source.err" "$base.peer.out" "$base.peer.err" \
    "$base.children.row" "$base.pidfile"
  local peer_out="$base.peer.out" peer_err="$base.peer.err"
  local wrapper_out="$base.source.out" wrapper_err="$base.source.err"
  local load_before load_after
  load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before $name"
  start_peer "$proto" "$server_wl" "$m" "$peer_out" "$peer_err"
  local peer_ticks_before peer_ticks_after
  peer_ticks_before="$(proc_tree_ticks "$server_pid")"
  peer_ticks_before="${peer_ticks_before:-0}"

  local client_fifo="$work_dir/client.fifo"
  rm -f "$client_fifo"
  mkfifo "$client_fifo" || fail "mkfifo failed for client"
  local metrics_dir
  metrics_dir="$(mktemp -d "$work_dir/metrics.XXXXXX")" ||
    fail "failed to create per-row metrics directory for $name"
  local -a cmd=()
  if [ -n "$client_cpus" ]; then cmd+=(taskset -c "$client_cpus"); fi
  cmd+=(node bench/scripts/node-cluster-client.mjs --arm "$arm" --round "$round"
    --proto "$proto" --host 127.0.0.1 --port "$peer_port" --workload "$workload"
    --warmup-seconds "$warmup_seconds" --measure-seconds "$measure_seconds"
    --processes "$processes" --connections "$unit_connections"
    --max-connections "$maxconn" --m "$m" --concurrency "$concurrency"
    --handshake "$handshake" --peer-pid "$server_pid" --pinning "$pin_val"
    --observe-interval-ms "$observe_interval_ms" --source-row "$base.row"
    --pidfile "$base.pidfile")
  ANCHOR_METRICS_DIR="$metrics_dir" "${cmd[@]}" <"$client_fifo" >"$wrapper_out" 2>"$wrapper_err" &
  client_pid=$!
  active_pidfile="$base.pidfile"
  exec 4>"$client_fifo"
  client_fd_open=1

  local wait_seconds wait_ticks i found=0
  wait_seconds="$(awk -v a="$warmup_seconds" -v b="$measure_seconds" 'BEGIN { printf "%d", int(a + b + 60 + 0.999) }')"
  wait_ticks=$((wait_seconds * 20))
  for ((i = 0; i < wait_ticks; i++)); do
    if grep -q '^cscale ' "$wrapper_out" 2>/dev/null; then
      found=1
      break
    fi
    if ! kill -0 "$client_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [ "$found" -ne 1 ]; then
    printf 'wrapper stderr:\n' >&2
    tail -n 10 "$wrapper_err" >&2 || true
    fail "$name: node-cluster-client did not print a cscale row within ${wait_seconds}s"
  fi
  peer_ticks_after="$(proc_tree_ticks "$server_pid")"
  exec 4>&-
  client_fd_open=0
  local client_rc=0
  if wait_for_exit_ticks "$client_pid" 1200; then
    wait "$client_pid" || client_rc=$?
  else
    kill "$client_pid" 2>/dev/null || true
    wait "$client_pid" 2>/dev/null || true
    client_rc=124
  fi
  client_pid=""
  if [ -n "$active_pidfile" ] && [ -f "$active_pidfile" ]; then
    while read -r slot cpid; do
      if [[ ${cpid:-} =~ ^[1-9][0-9]*$ ]] && kill -0 "$cpid" 2>/dev/null; then
        kill "$cpid" 2>/dev/null || true
      fi
    done <"$active_pidfile"
  fi
  active_pidfile=""
  if [ "$client_rc" -ne 0 ]; then
    printf 'wrapper stderr:\n' >&2
    tail -n 10 "$wrapper_err" >&2 || true
    fail "$name: node-cluster-client exited with status $client_rc"
  fi
  if ! stop_peer; then
    printf 'peer stderr:\n' >&2
    tail -n 5 "$peer_err" >&2 || true
    fail "$name: peer exited nonzero"
  fi
  load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after $name"

  local -a lines=()
  mapfile -t lines <"$wrapper_out" || fail "$name: could not read wrapper output"
  [ "${#lines[@]}" -eq $((1 + processes)) ] ||
    fail "$name: expected 1 cscale + $processes cscale-child rows, got ${#lines[@]} lines"
  [[ ${lines[0]} == cscale\ * ]] || fail "$name: first wrapper line is not cscale"
  local -a child_lines=()
  for ((i = 1; i < ${#lines[@]}; i++)); do
    [[ ${lines[$i]} == cscale-child\ * ]] ||
      fail "$name: wrapper line $i is not cscale-child: ${lines[$i]:0:40}"
    child_lines+=("${lines[$i]}")
  done
  local agg_line="${lines[0]}"
  printf '%s\n' "$agg_line" >"$base.row" || fail "could not write $base.row"
  : >"$base.children.row" || fail "could not create $base.children.row"

  local label="row $name"
  parse_kv_line "$agg_line" "$label"
  local key
  for key in "${wrapper_cscale_keys[@]}"; do kv_req "$key" "$label"; done
  for key in round workers declared_workers processes clients connections m concurrency \
    pending_limit completed failed busy p50_ns p99_ns observed_connections_samples \
    observed_connections_min observed_connections_median observed_connections_max; do
    kv_uint "$key" "$label"
  done
  for key in warmup_s measure_s wall_s req_s client_cpu_s server_cpu_s; do kv_3dec "$key" "$label"; done
  kv_num load_before "$label"
  kv_num load_after "$label"
  [ "${KV[round]}" = "$round" ] || fail "$label: wrapper round mismatch"
  [ "${KV[arm]}" = "$arm" ] || fail "$label: wrapper arm mismatch"
  [ "${KV[client]}" = "node" ] || fail "$label: wrapper client mismatch"
  [ "${KV[execution]}" = "anchor" ] || fail "$label: wrapper execution mismatch"
  [ "${KV[protocol]}" = "$proto" ] || fail "$label: wrapper protocol mismatch"
  [ "${KV[workload]}" = "$workload" ] || fail "$label: wrapper workload mismatch"
  [ "${KV[runtime]}" = "$runtime" ] || fail "$label: wrapper runtime mismatch"
  [ "${KV[workers]}" = "$workers" ] || fail "$label: wrapper workers mismatch"
  [ "${KV[declared_workers]}" = "$declared" ] || fail "$label: wrapper declared_workers mismatch"
  [ "${KV[processes]}" = "$processes" ] || fail "$label: wrapper processes mismatch"
  [ "${KV[clients]}" = "1" ] || fail "$label: wrapper clients mismatch"
  [ "${KV[connections]}" = "$connections" ] || fail "$label: wrapper connections mismatch"
  [ "${KV[max_connections]}" = "$maxconn" ] || fail "$label: wrapper max_connections mismatch"
  [ "${KV[m]}" = "$m" ] || fail "$label: wrapper m mismatch"
  [ "${KV[concurrency]}" = "$concurrency" ] || fail "$label: wrapper concurrency mismatch"
  [ "${KV[pending_limit]}" = "$concurrency" ] || fail "$label: wrapper pending_limit mismatch"
  [ "${KV[handshake]}" = "$handshake" ] || fail "$label: wrapper handshake mismatch"
  [ "${KV[warmup_s]}" = "$expected_warmup3" ] || fail "$label: wrapper warmup_s mismatch"
  [ "${KV[measure_s]}" = "$expected_measure3" ] || fail "$label: wrapper measure_s mismatch"
  [ "${KV[p50_agg]}" = "completed_weighted_mean" ] || fail "$label: wrapper p50_agg mismatch"
  [ "${KV[p99_agg]}" = "completed_weighted_mean" ] || fail "$label: wrapper p99_agg mismatch"
  [ "${KV[cpu_construction]}" = "proc-tree" ] || fail "$label: wrapper cpu_construction mismatch"
  [ "${KV[observation_source]}" = "node-cluster-client-proc" ] || fail "$label: wrapper observation_source mismatch"
  [ "${KV[observation_window]}" = "child-run" ] || fail "$label: wrapper observation_window mismatch"
  [ "${KV[duplex_211]}" = "$(duplex_211_label "$workload" "$client" "$arm")" ] || fail "$label: wrapper duplex_211 mismatch"
  [ "${KV[backpressure_construction]}" = "$(backpressure_construction_label "$workload" "$client")" ] || fail "$label: wrapper backpressure_construction mismatch"
  [ "${KV[source_harness]}" = "node-cluster-client" ] || fail "$label: wrapper source_harness mismatch"
  [ "${KV[source_row]}" = "$base.row" ] || fail "$label: wrapper source_row mismatch"
  [ "${KV[pinning]}" = "$pin_val" ] || fail "$label: wrapper pinning mismatch"
  [ "${KV[peer_port]}" = "$peer_port" ] || fail "$label: wrapper peer_port mismatch"
  [ "${KV[declared_construction]}" = "$(declared_construction_label "$arm" "$client" "$proto" "$runtime")" ] ||
    fail "$label: wrapper declared_construction mismatch"
  [ "${KV[failed]}" -eq 0 ] || fail "$label: wrapper failed=${KV[failed]}"
  [ "${KV[busy]}" -eq 0 ] || fail "$label: wrapper busy=${KV[busy]}"
  [ "${KV[completed]}" -gt 0 ] || fail "$label: wrapper completed must be > 0"
  [ "${KV[p50_ns]}" -le "${KV[p99_ns]}" ] || fail "$label: wrapper p50_ns > p99_ns"

  local agg_completed="${KV[completed]}" agg_failed="${KV[failed]}" agg_req="${KV[req_s]}"
  local agg_wall="${KV[wall_s]}" agg_p50="${KV[p50_ns]}" agg_p99="${KV[p99_ns]}"
  local agg_conn="${KV[connections]}" agg_conc="${KV[concurrency]}"

  # Aggregate-row values to emit (outer measurements override wrapper CPU/load/port).
  local agg_obs_samples="${KV[observed_connections_samples]}"
  local agg_obs_min="${KV[observed_connections_min]}"
  local agg_obs_med="${KV[observed_connections_median]}"
  local agg_obs_max="${KV[observed_connections_max]}"
  ROW=()
  ROW_BP_SUFFIX=0
  ROW[round]="$round"
  ROW[arm]="$arm"
  ROW[client]="$client"
  ROW[execution]="anchor"
  ROW[protocol]="$proto"
  ROW[workload]="$workload"
  ROW[runtime]="$runtime"
  ROW[workers]="$workers"
  ROW[declared_workers]="$declared"
  ROW[processes]="$processes"
  ROW[clients]="$clients"
  ROW[connections]="$connections"
  ROW[max_connections]="$maxconn"
  ROW[m]="$m"
  ROW[concurrency]="$concurrency"
  ROW[pending_limit]="$pending_limit"
  ROW[handshake]="$handshake"
  ROW[warmup_s]="$expected_warmup3"
  ROW[measure_s]="$expected_measure3"
  ROW[wall_s]="$agg_wall"
  ROW[completed]="$agg_completed"
  ROW[failed]="$agg_failed"
  ROW[busy]=0
  ROW[req_s]="$agg_req"
  ROW[p50_ns]="$agg_p50"
  ROW[p99_ns]="$agg_p99"
  ROW[p50_agg]="completed_weighted_mean"
  ROW[p99_agg]="completed_weighted_mean"
  ROW[server_cpu_s]="$(cpu_seconds_from_ticks "$peer_ticks_before" "$peer_ticks_after")"
  ROW[load_before]="$load_before"
  ROW[load_after]="$load_after"
  ROW[peer_port]="$peer_port"
  ROW[pinning]="$pin_val"
  ROW[declared_construction]="$(declared_construction_label "$arm" "$client" "$proto" "$runtime")"
  ROW[observed_connections_samples]="$agg_obs_samples"
  ROW[observed_connections_min]="$agg_obs_min"
  ROW[observed_connections_median]="$agg_obs_med"
  ROW[observed_connections_max]="$agg_obs_max"
  ROW[observation_source]="node-cluster-client-proc"
  ROW[observation_window]="child-run"
  ROW[duplex_211]="$(duplex_211_label "$workload" "$client" "$arm")"
  ROW[backpressure_construction]="$(backpressure_construction_label "$workload" "$client")"
  ROW[source_harness]="node-cluster-client"
  ROW[source_row]="$base.row"

  # Validate child rows and aggregate/child relations before emitting.
  local sum_completed=0 sum_failed=0 sum_connections=0 sum_concurrency=0 sum_req="0.000000000000"
  local sum_p50=0 sum_p99=0 seen_slots="" calc_wall=""
  local -a child_pids=() child_walls=()
  local child_line child_label slot pid status child_conc child_conn child_completed child_failed \
    child_req child_p50 child_p99 child_wall
  for ((i = 0; i < ${#child_lines[@]}; i++)); do
    child_line="${child_lines[$i]}"
    child_label="row $name child $((i + 1))"
    parse_kv_line "$child_line" "$child_label"
    local -a ctoks=()
    read -r -a ctoks <<<"$child_line"
    [ "${#ctoks[@]}" -eq $((1 + ${#child_keys[@]})) ] ||
      fail "$child_label: expected $((1 + ${#child_keys[@]})) tokens, got ${#ctoks[@]}"
    local cidx ckey ctoken
    for ((cidx = 0; cidx < ${#child_keys[@]}; cidx++)); do
      ckey="${child_keys[$cidx]}"
      ctoken="${ctoks[$((cidx + 1))]}"
      [[ $ctoken == "$ckey="* ]] || fail "$child_label: position $((cidx + 2)) expected $ckey=<value>"
    done
    CH=()
    for ckey in "${child_keys[@]}"; do CH[$ckey]="${KV[$ckey]}"; done
    validate_child_row "$child_label"
    [ "${CH[round]}" = "$round" ] || fail "$child_label: round mismatch"
    [ "${CH[arm]}" = "$arm" ] || fail "$child_label: arm mismatch"
    slot="${CH[slot]}"
    pid="${CH[pid]}"
    status="${CH[status]}"
    [ "$status" = "ok" ] || fail "$child_label: status=$status (child failed)"
    child_conc="${CH[concurrency]}"
    child_conn="${CH[connections]}"
    [ "$child_conn" = "$unit_connections" ] || fail "$child_label: connections mismatch"
    [ "${CH[max_connections]}" = "$maxconn" ] || fail "$child_label: max_connections mismatch"
    [ "${CH[m]}" = "$m" ] || fail "$child_label: m mismatch"
    [ "${CH[handshake]}" = "$handshake" ] || fail "$child_label: handshake mismatch"
    child_wall="${CH[wall_s]}"
    child_pids+=("$pid")
    child_walls+=("$child_wall")
    child_completed="${CH[completed]}"
    child_failed="${CH[failed]}"
    child_req="${CH[req_s]}"
    child_p50="${CH[p50_ns]}"
    child_p99="${CH[p99_ns]}"
    [ "$child_failed" -eq 0 ] || fail "$child_label: failed=$child_failed"
    [ "$child_completed" -gt 0 ] || fail "$child_label: completed must be > 0"
    local expected_quota=$((concurrency / processes))
    if [ $((slot - 1)) -lt $((concurrency % processes)) ]; then expected_quota=$((expected_quota + 1)); fi
    [ "$child_conc" -eq "$expected_quota" ] || fail "$child_label: concurrency=$child_conc expected $expected_quota"
    [[ ",$seen_slots," == *",$slot,"* ]] && fail "$child_label: duplicate slot $slot"
    seen_slots+=",$slot"
    sum_completed=$((sum_completed + child_completed))
    sum_failed=$((sum_failed + child_failed))
    sum_connections=$((sum_connections + child_conn))
    sum_concurrency=$((sum_concurrency + child_conc))
    sum_p50=$((sum_p50 + child_p50 * child_completed))
    sum_p99=$((sum_p99 + child_p99 * child_completed))
    sum_req="$(awk -v s="$sum_req" -v v="$child_req" 'BEGIN { printf "%.12f", s + v }')"
    if [ -z "$calc_wall" ] || awk -v w="$child_wall" -v m="$calc_wall" 'BEGIN { exit !(w + 0 > m + 0) }'; then
      calc_wall="$child_wall"
    fi
  done
  local expected_slot
  for ((expected_slot = 1; expected_slot <= processes; expected_slot++)); do
    [[ ",$seen_slots," == *",$expected_slot,"* ]] || fail "$label: missing child slot $expected_slot"
  done
  [ "$sum_completed" -eq "$agg_completed" ] || fail "$label: aggregate completed != sum children"
  [ "$sum_failed" -eq "$agg_failed" ] || fail "$label: aggregate failed != sum children"
  [ "$sum_connections" -eq "$agg_conn" ] || fail "$label: aggregate connections != sum children"
  [ "$sum_concurrency" -eq "$agg_conc" ] || fail "$label: aggregate concurrency != sum children"
  awk -v a="$agg_req" -v s="$sum_req" 'BEGIN { d = a - s; if (d < 0) d = -d; exit !(d <= 0.002) }' ||
    fail "$label: aggregate req_s does not match sum of child req_s"
  [ "$calc_wall" = "$agg_wall" ] || fail "$label: aggregate wall_s $agg_wall != max child wall_s $calc_wall"
  local weighted_p50 weighted_p99
  weighted_p50="$(awk -v s="$sum_p50" -v c="$sum_completed" 'BEGIN { if (c == 0) printf "0"; else printf "%d", int(s / c + 0.5) }')"
  weighted_p99="$(awk -v s="$sum_p99" -v c="$sum_completed" 'BEGIN { if (c == 0) printf "0"; else printf "%d", int(s / c + 0.5) }')"
  [ "$weighted_p50" = "$agg_p50" ] || fail "$label: aggregate p50_ns $agg_p50 != completed-weighted child mean $weighted_p50"
  [ "$weighted_p99" = "$agg_p99" ] || fail "$label: aggregate p99_ns $agg_p99 != completed-weighted child mean $weighted_p99"
  local sum_child_window="0.000000000" sum_child_pre="0.000000000" sum_child_total="0.000000000"
  local max_child_total_wall="0.000" child_metrics_label
  for ((i = 0; i < ${#child_lines[@]}; i++)); do
    child_metrics_label="row $name child $((i + 1))"
    parse_metrics_file "$metrics_dir/${child_pids[$i]}.metrics" "$child_metrics_label"
    [ "$MC_MEASURE_WALL_S" = "${child_walls[$i]}" ] ||
      fail "$child_metrics_label: metrics measure_wall_s=$MC_MEASURE_WALL_S != child wall_s=${child_walls[$i]}"
    sum_child_window="$(awk -v s="$sum_child_window" -v v="$MC_WINDOW_CPU_S" 'BEGIN { printf "%.9f", s + v }')"
    sum_child_pre="$(awk -v s="$sum_child_pre" -v v="$MC_PRE_WINDOW_CPU_S" 'BEGIN { printf "%.9f", s + v }')"
    sum_child_total="$(awk -v s="$sum_child_total" -v v="$MC_TOTAL_CPU_S" 'BEGIN { printf "%.9f", s + v }')"
    if [ "$max_child_total_wall" = "0.000" ] ||
      awk -v w="$MC_TOTAL_WALL_S" -v m="$max_child_total_wall" 'BEGIN { exit !(w + 0 > m + 0) }'; then
      max_child_total_wall="$MC_TOTAL_WALL_S"
    fi
  done
  ROW[total_wall_s]="$max_child_total_wall"
  ROW[window_cpu_s]="$(awk -v v="$sum_child_window" 'BEGIN { printf "%.3f", v + 0 }')"
  ROW[pre_window_cpu_s]="$(awk -v v="$sum_child_pre" 'BEGIN { printf "%.3f", v + 0 }')"
  ROW[total_cpu_s]="$(awk -v v="$sum_child_total" 'BEGIN { printf "%.3f", v + 0 }')"
  ROW[client_cpu_s]="${ROW[window_cpu_s]}"
  ROW[cpu_construction]="client-window-child-sum"
  ROW[client_process_model]="$(client_process_model_label "$client" "$runtime")"
  ROW[client_role]="client-vs-anchor"
  ROW[server_construction]="$peer_server_construction"
  ROW[server_cpu_construction]="peer-proc-tree-invocation"
  classify_match_fields
  append_cscale_row "$label"
  local ckey_emit
  for ((i = 0; i < ${#child_lines[@]}; i++)); do
    parse_kv_line "${child_lines[$i]}" "row $name child $((i + 1)) reparse"
    CH=()
    for ckey_emit in "${child_keys[@]}"; do CH[$ckey_emit]="${KV[$ckey_emit]}"; done
    append_child_row "row $name child $((i + 1))" "$base.children.row"
  done
}

# ---------------------------------------------------------------------------
# Backend: h2load load-generator / anchor-server ceiling row
# ---------------------------------------------------------------------------

run_loadgen_row() {
  local round="$1" seq="$2" spec="$3"
  local arm proto workload server_wl client execution runtime workers declared \
    processes clients connections unit_connections maxconn m concurrency pending_limit \
    handshake tokio backend
  IFS='|' read -r arm proto workload server_wl client execution runtime workers declared \
    processes clients connections unit_connections maxconn m concurrency pending_limit \
    handshake tokio backend <<<"$spec"
  local name="round${round}-s${seq}-${arm}-${proto}-${workload}-mc${maxconn}-m${m}-c${concurrency}-${handshake}"
  local base="$out_dir_abs/$name"
  rm -f "$base.row" "$base.source.out" "$base.source.err" "$base.peer.out" "$base.peer.err" \
    "$base.connections.samples" "$base.client.out" "$base.client.err"
  local peer_out="$base.peer.out" peer_err="$base.peer.err"
  local client_out="$base.client.out" client_err="$base.client.err"
  local load_before load_after
  load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before $name"
  start_peer "$proto" "$server_wl" "$m" "$peer_out" "$peer_err"
  local peer_ticks_before peer_ticks_after
  peer_ticks_before="$(proc_tree_ticks "$server_pid")"
  peer_ticks_before="${peer_ticks_before:-0}"
  start_sampler "$peer_port"

  local -a proto_args=()
  if [ "$proto" = "h1" ]; then
    proto_args=(--h1 -c 1 -m 1)
  else
    proto_args=(-p h2c -m 8 -c 1)
  fi

  local warmup_wall_raw="0.000000"
  if awk -v w="$warmup_seconds" 'BEGIN { exit !(w + 0 > 0) }'; then
    local warmup_timeout warmup_duration_arg
    warmup_duration_arg="$(awk -v w="$warmup_seconds" 'BEGIN { printf "%dms", int(w * 1000 + 0.5) }')"
    warmup_timeout="$(awk -v w="$warmup_seconds" 'BEGIN { printf "%d", int(w + 60 + 0.999) }')"
    local warmup_start warmup_end warmup_rc=0
    warmup_start="$(now_uptime_seconds)" || fail "could not read /proc/uptime before warmup $name"
    local -a warmup_cmd=()
    if [ -n "$client_cpus" ]; then warmup_cmd+=(taskset -c "$client_cpus"); fi
    warmup_cmd+=(timeout --kill-after=5s "${warmup_timeout}s" h2load -D "$warmup_duration_arg" \
      "${proto_args[@]}" "http://127.0.0.1:$peer_port/")
    "${warmup_cmd[@]}" >/dev/null 2>"$work_dir/h2load.warmup.err" || warmup_rc=$?
    warmup_end="$(now_uptime_seconds)" || fail "could not read /proc/uptime after warmup $name"
    if [ "$warmup_rc" -ne 0 ]; then
      tail -n 5 "$work_dir/h2load.warmup.err" >&2 || true
      fail "$name: h2load warmup invocation exited with status $warmup_rc"
    fi
    warmup_wall_raw="$(awk -v a="$warmup_start" -v b="$warmup_end" 'BEGIN { d = b - a; if (d < 0) d = 0; printf "%.6f", d }')"
  fi

  local measure_timeout measure_duration_arg
  measure_timeout="$(awk -v m="$measure_seconds" 'BEGIN { printf "%d", int(m + 60 + 0.999) }')"
  measure_duration_arg="$(awk -v m="$measure_seconds" 'BEGIN { printf "%dms", int(m * 1000 + 0.5) }')"
  local -a measure_cmd=()
  if [ -n "$client_cpus" ]; then measure_cmd+=(taskset -c "$client_cpus"); fi
  measure_cmd+=(timeout --kill-after=5s "${measure_timeout}s" h2load -D "$measure_duration_arg" \
    "${proto_args[@]}" "http://127.0.0.1:$peer_port/")
  local measure_start measure_end
  measure_start="$(now_uptime_seconds)" || fail "could not read /proc/uptime before measured h2load $name"
  "${measure_cmd[@]}" >"$client_out" 2>"$client_err" &
  local h2load_pid=$!
  local h2load_cpu_before h2load_cpu_max
  h2load_cpu_before="$(proc_tree_ticks "$h2load_pid")"
  h2load_cpu_before="${h2load_cpu_before:-0}"
  h2load_cpu_max="$h2load_cpu_before"
  while kill -0 "$h2load_pid" 2>/dev/null; do
    local sample
    sample="$(proc_tree_ticks "$h2load_pid")"
    sample="${sample:-0}"
    if [ "$sample" -gt "$h2load_cpu_max" ]; then h2load_cpu_max="$sample"; fi
    sleep 0.02
  done
  local h2load_rc=0
  wait "$h2load_pid" || h2load_rc=$?
  measure_end="$(now_uptime_seconds)" || fail "could not read /proc/uptime after measured h2load $name"
  peer_ticks_after="$(proc_tree_ticks "$server_pid")"
  peer_ticks_after="${peer_ticks_after:-0}"
  stop_sampler
  cp "$sampler_file" "$base.connections.samples" 2>/dev/null || true
  if [ "$h2load_rc" -ne 0 ]; then
    printf 'h2load stderr:\n' >&2
    tail -n 10 "$client_err" >&2 || true
    fail "$name: measured h2load invocation exited with status $h2load_rc"
  fi
  if ! stop_peer; then
    printf 'peer stderr:\n' >&2
    tail -n 5 "$peer_err" >&2 || true
    fail "$name: peer exited nonzero"
  fi
  load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after $name"

  local load_out
  load_out="$(cat "$client_out" 2>/dev/null || true)"
  local parse_result
  parse_result="$(parse_h2load_summary "$load_out")" ||
    fail "$name: could not parse h2load summary (raw output: $client_out)"
  local h2load_req_s h2load_p50 h2load_p99 h2load_max succeeded h2load_failed h2load_errored h2load_timeout
  read -r h2load_req_s h2load_p50 h2load_p99 h2load_max succeeded h2load_failed h2load_errored h2load_timeout <<<"$parse_result"
  [[ $h2load_req_s =~ ^[0-9]+([.][0-9]+)?$ ]] || fail "$name: h2load req_s not numeric: $h2load_req_s"
  local p50_ns p99_ns max_ns
  p50_ns="$(latency_to_ns "$h2load_p50")" || fail "$name: h2load median malformed: $h2load_p50"
  p99_ns="$(latency_to_ns "$h2load_p99")" || fail "$name: h2load p99 malformed: $h2load_p99"
  max_ns="$(latency_to_ns "$h2load_max")" || fail "$name: h2load max malformed: $h2load_max"
  for field in succeeded h2load_failed h2load_errored h2load_timeout; do
    [[ ${!field} =~ ^[0-9]+$ ]] || fail "$name: h2load count $field is not an unsigned integer: ${!field}"
  done
  [ "$h2load_failed" -eq 0 ] && [ "$h2load_errored" -eq 0 ] && [ "$h2load_timeout" -eq 0 ] ||
    fail "$name: h2load reported non-zero failed/errored/timeout: $h2load_failed/$h2load_errored/$h2load_timeout"
  [ "$succeeded" -gt 0 ] || fail "$name: h2load completed must be > 0: $succeeded"

  local wall_raw total_wall_raw wall_s total_wall_s req_s_fmt
  wall_raw="$(awk -v a="$measure_start" -v b="$measure_end" 'BEGIN { d = b - a; if (d < 0) d = 0; printf "%.6f", d }')"
  total_wall_raw="$(awk -v a="$warmup_wall_raw" -v b="$wall_raw" 'BEGIN { printf "%.6f", a + b }')"
  wall_s="$(three_decimal "$wall_raw")"
  total_wall_s="$(three_decimal "$total_wall_raw")"
  req_s_fmt="$(three_decimal "$h2load_req_s")"
  local window_cpu_s
  if [ "$h2load_cpu_max" -lt "$h2load_cpu_before" ]; then h2load_cpu_max="$h2load_cpu_before"; fi
  window_cpu_s="$(cpu_seconds_from_ticks "$h2load_cpu_before" "$h2load_cpu_max")"

  local raw_row
  raw_row="cperf-client client=h2load protocol=$proto workload=$workload runtime=h2load workers=1 declared_workers=1 connections=1 max_connections=default m=$m concurrency=$concurrency pending_limit=$pending_limit handshake=none warmup_s=$expected_warmup3 measure_s=$expected_measure3 wall_s=$wall_s completed=$succeeded failed=0 busy=0 req_s=$req_s_fmt p50_ns=$p50_ns p99_ns=$p99_ns"
  local label="row $name"
  local -a raw_keys=(client protocol workload runtime workers declared_workers connections
    max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s completed
    failed busy req_s p50_ns p99_ns)
  [ "$(awk '{print NF}' <<<"$raw_row")" -eq 22 ] ||
    fail "$label: raw loadgen cperf-client row expected 22 tokens"
  local -a rtoks=()
  read -r -a rtoks <<<"$raw_row"
  local raw_key idx
  for ((idx = 0; idx < ${#raw_keys[@]}; idx++)); do
    raw_key="${raw_keys[$idx]}"
    [[ ${rtoks[$((idx + 1))]} == "$raw_key="* ]] ||
      fail "$label: raw loadgen row position $((idx + 2)) expected $raw_key=<value>"
  done
  printf '%s\n' "$raw_row" >"$base.row" || fail "could not write $base.row"

  local obs
  obs="$(sampler_summary "$sampler_file")"
  read -r obs_samples obs_min obs_med obs_max <<<"$obs"
  [ "$obs_samples" -ge 1 ] || fail "$label: no connection samples"
  ROW=()
  ROW_BP_SUFFIX=0
  ROW[round]="$round"
  ROW[arm]="$arm"
  ROW[client]="h2load"
  ROW[execution]="anchor"
  ROW[protocol]="$proto"
  ROW[workload]="$workload"
  ROW[runtime]="h2load"
  ROW[workers]="1"
  ROW[declared_workers]="1"
  ROW[processes]="1"
  ROW[clients]="1"
  ROW[connections]="1"
  ROW[max_connections]="default"
  ROW[m]="$m"
  ROW[concurrency]="$concurrency"
  ROW[pending_limit]="$pending_limit"
  ROW[handshake]="none"
  ROW[warmup_s]="$expected_warmup3"
  ROW[measure_s]="$expected_measure3"
  ROW[wall_s]="$wall_s"
  ROW[total_wall_s]="$total_wall_s"
  ROW[window_cpu_s]="$window_cpu_s"
  ROW[pre_window_cpu_s]="0.000"
  ROW[total_cpu_s]="$window_cpu_s"
  ROW[completed]="$succeeded"
  ROW[failed]="0"
  ROW[busy]="0"
  ROW[req_s]="$req_s_fmt"
  ROW[p50_ns]="$p50_ns"
  ROW[p99_ns]="$p99_ns"
  ROW[p50_agg]="single"
  ROW[p99_agg]="single"
  ROW[client_cpu_s]="$window_cpu_s"
  ROW[server_cpu_s]="$(cpu_seconds_from_ticks "$peer_ticks_before" "$peer_ticks_after")"
  ROW[cpu_construction]="loadgen-window-proc-tree"
  ROW[load_before]="$load_before"
  ROW[load_after]="$load_after"
  ROW[peer_port]="$peer_port"
  ROW[pinning]="$pin_val"
  ROW[declared_construction]="h2load-anchor-server-ceiling-${proto}"
  ROW[observed_connections_samples]="$obs_samples"
  ROW[observed_connections_min]="$obs_min"
  ROW[observed_connections_median]="$obs_med"
  ROW[observed_connections_max]="$obs_max"
  ROW[observation_source]="proc-net-tcp"
  ROW[observation_window]="peer-active"
  ROW[duplex_211]="not-applicable"
  ROW[backpressure_construction]="none"
  ROW[source_harness]="h2load"
  ROW[source_row]="$base.row"
  ROW[client_process_model]="h2load-process"
  ROW[client_role]="loadgen-anchor-server-ceiling"
  ROW[server_construction]="$peer_server_construction"
  ROW[server_cpu_construction]="peer-proc-tree-invocation"
  ROW[match_class]="ceiling-reference"
  ROW[matched_against]="server=anchor-hyper;workload=bodyless;protocol=$proto;connections=1;m=$m"
  ROW[diagnostic_reason]="loadgen-ceiling"
  append_cscale_row "$label"
}

run_row() {
  local round="$1" seq="$2" spec="$3"
  local arm proto workload server_wl client execution runtime workers declared \
    processes clients connections unit_connections maxconn m concurrency pending_limit \
    handshake tokio backend
  IFS='|' read -r arm proto workload server_wl client execution runtime workers declared \
    processes clients connections unit_connections maxconn m concurrency pending_limit \
    handshake tokio backend <<<"$spec"
  ROW_BP_SUFFIX=0
  sampler_stop=""
  sampler_file=""
  case "$backend" in
  cinv) run_cinv_row "$round" "$seq" "$spec" ;;
  leanin) run_leanin_row "$round" "$seq" "$spec" ;;
  c1bp) run_c1bp_row "$round" "$seq" "$spec" ;;
  node-single | hyper) run_anchor_row "$round" "$seq" "$spec" ;;
  node-cluster) run_cluster_row "$round" "$seq" "$spec" ;;
  loadgen) run_loadgen_row "$round" "$seq" "$spec" ;;
  *) fail "internal: unknown backend $backend" ;;
  esac
}

# ---------------------------------------------------------------------------
# Metadata
# ---------------------------------------------------------------------------

lock_version() {
  local pkg="$1"
  awk -v pkg="$pkg" '
    $0 == "name = \"" pkg "\"" {
      getline
      if ($0 ~ /^version = "/) {
        gsub(/^version = "|"$/, "", $0)
        print
        exit
      }
    }
  ' bench/anchor-hyper/Cargo.lock 2>/dev/null
}

build_meta() {
  local lscpu_txt="$work_dir/lscpu.txt"
  lscpu >"$lscpu_txt" 2>/dev/null || true
  lscpu_field() {
    sed -n "s/^[[:space:]]*$1:[[:space:]]*//p" "$lscpu_txt" | head -n 1
  }
  local host_val kernel_val arch_val nproc_val nproc_all_val cpu_model_val governor_raw
  local cpu_governor_val lscpu_arch_val lscpu_online_val lscpu_threads_val lscpu_cores_val
  local lscpu_sockets_val lscpu_numa_val online_raw allowed_raw cpu_online_val cpus_allowed_val
  local omp_threads_val lean_threads_val rayon_threads_val tokio_threads_val
  local node_version_val cargo_version_val rustc_version_val hyper_version_val tokio_version_val
  local lean_version_val lean_commit_val git_head_val leanin_pin_val sc_tls_pin_val
  local server_cpus_val client_cpus_val caveat_val
  host_val="$(clean_meta "$(hostname 2>/dev/null || uname -n)")"
  kernel_val="$(clean_meta "$(uname -r)")"
  arch_val="$(clean_meta "$(uname -m)")"
  nproc_val="$(nproc 2>/dev/null)"
  [[ $nproc_val =~ ^[1-9][0-9]*$ ]] || fail "nproc is not a positive integer: '$nproc_val'"
  nproc_all_val="$(nproc --all 2>/dev/null)"
  [[ $nproc_all_val =~ ^[1-9][0-9]*$ ]] || fail "nproc --all is not a positive integer: '$nproc_all_val'"
  cpu_model_val="$(clean_meta "$(lscpu_field 'Model name')")"
  governor_raw="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || true)"
  cpu_governor_val="$(clean_meta "$governor_raw")"
  lscpu_arch_val="$(clean_meta "$(lscpu_field 'Architecture')")"
  lscpu_online_val="$(clean_meta "$(lscpu_field 'On-line CPU(s) list')")"
  lscpu_threads_val="$(clean_meta "$(lscpu_field 'Thread(s) per core')")"
  lscpu_cores_val="$(clean_meta "$(lscpu_field 'Core(s) per socket')")"
  lscpu_sockets_val="$(clean_meta "$(lscpu_field 'Socket(s)')")"
  lscpu_numa_val="$(clean_meta "$(lscpu_field 'NUMA node(s)')")"
  online_raw="$(cat /sys/devices/system/cpu/online 2>/dev/null || true)"
  if [ -z "$online_raw" ]; then online_raw="$lscpu_online_val"; fi
  cpu_online_val="$(clean_meta "$online_raw")"
  allowed_raw="$(awk '/^Cpus_allowed_list:/ {print $2}' /proc/self/status 2>/dev/null | head -n 1)"
  cpus_allowed_val="$(clean_meta "$allowed_raw")"
  if [ -n "${OMP_NUM_THREADS:-}" ]; then omp_threads_val="$(clean_meta "$OMP_NUM_THREADS")"; else omp_threads_val="unset"; fi
  if [ -n "${LEAN_NUM_THREADS:-}" ]; then lean_threads_val="$(clean_meta "$LEAN_NUM_THREADS")"; else lean_threads_val="unset"; fi
  if [ -n "${RAYON_NUM_THREADS:-}" ]; then rayon_threads_val="$(clean_meta "$RAYON_NUM_THREADS")"; else rayon_threads_val="unset"; fi
  if [ -n "${TOKIO_WORKER_THREADS:-}" ]; then tokio_threads_val="$(clean_meta "$TOKIO_WORKER_THREADS")"; else tokio_threads_val="unset"; fi

  local cgroup_rel="" cg_base="/sys/fs/cgroup" cpu_quota_raw="unavailable" quota_cores=""
  local cpu_quota_source="none"
  if [ -r /proc/self/cgroup ]; then
    cgroup_rel="$(awk -F: '$1=="0" && $2=="" {print $3}' /proc/self/cgroup | head -n 1)"
  fi
  if [ -n "$cgroup_rel" ]; then cg_base="/sys/fs/cgroup${cgroup_rel}"; fi
  local quota_file=""
  if [ -r "$cg_base/cpu.max" ]; then
    quota_file="$cg_base/cpu.max"
  elif [ -r /sys/fs/cgroup/cpu.max ]; then quota_file="/sys/fs/cgroup/cpu.max"; fi
  if [ -n "$quota_file" ]; then
    cpu_quota_source="$quota_file"
    local q p
    read -r q p <"$quota_file" || true
    if [ -n "${q:-}" ] && [ -n "${p:-}" ]; then
      cpu_quota_raw="${q}/${p}"
      if [ "$q" != "max" ] && [[ $q =~ ^[0-9]+$ ]] && [[ $p =~ ^[1-9][0-9]*$ ]]; then
        quota_cores=$((q / p))
        if [ "$quota_cores" -lt 1 ]; then quota_cores=1; fi
      fi
    fi
  else
    local v1_quota="${cg_base}/cpu.cfs_quota_us" v1_period="${cg_base}/cpu.cfs_period_us"
    if [ ! -r "$v1_quota" ] && [ -r /sys/fs/cgroup/cpu/cpu.cfs_quota_us ]; then
      v1_quota="/sys/fs/cgroup/cpu/cpu.cfs_quota_us"
      v1_period="/sys/fs/cgroup/cpu/cpu.cfs_period_us"
    fi
    if [ -r "$v1_quota" ] && [ -r "$v1_period" ]; then
      cpu_quota_source="$v1_quota"
      local q p
      q="$(cat "$v1_quota" 2>/dev/null || true)"
      p="$(cat "$v1_period" 2>/dev/null || true)"
      if [[ $q =~ ^-1$ ]]; then
        cpu_quota_raw="max/${p}"
      elif [[ $q =~ ^[0-9]+$ ]] && [[ $p =~ ^[1-9][0-9]*$ ]]; then
        cpu_quota_raw="${q}/${p}"
        quota_cores=$((q / p))
        if [ "$quota_cores" -lt 1 ]; then quota_cores=1; fi
      fi
    fi
  fi

  local affinity_count="$nproc_val"
  if [[ $cpus_allowed_val =~ ^[0-9,-]+$ ]]; then
    affinity_count="$(awk -F',' '{ n = 0; for (i = 1; i <= NF; i++) { if ($i ~ /-/) { split($i, a, "-"); n += a[2] - a[1] + 1 } else { n += 1 } } print n }' <<<"$cpus_allowed_val")"
  fi
  [[ $affinity_count =~ ^[1-9][0-9]*$ ]] || affinity_count="$nproc_val"
  local usable="$affinity_count"
  if [ -n "$quota_cores" ] && [ "$quota_cores" -lt "$usable" ]; then usable="$quota_cores"; fi
  if [ "$nproc_all_val" -lt "$usable" ]; then usable="$nproc_all_val"; fi
  [ "$usable" -ge 1 ] || usable=1
  local usable_cpu_disclosure_val="nproc=${nproc_val};nproc_all=${nproc_all_val};affinity_count=${affinity_count};cpu_quota=${cpu_quota_raw};usable_cpus=${usable}"
  local nproc_usable_val="$usable"

  local ram_kb ram_avail_kb ram_total_mb ram_available_mb
  ram_kb="$(awk '/^MemTotal:/ {print $2}' /proc/meminfo 2>/dev/null)"
  ram_avail_kb="$(awk '/^MemAvailable:/ {print $2}' /proc/meminfo 2>/dev/null)"
  [[ $ram_kb =~ ^[1-9][0-9]*$ ]] || ram_kb=0
  [[ $ram_avail_kb =~ ^[0-9]+$ ]] || ram_avail_kb=0
  ram_total_mb=$((ram_kb / 1024))
  ram_available_mb=$((ram_avail_kb / 1024))
  [ "$ram_total_mb" -ge 1 ] || fail "could not read RAM total from /proc/meminfo"

  if command -v node >/dev/null 2>&1; then node_version_val="$(clean_meta "$(node --version 2>/dev/null | head -n 1)")"; else node_version_val="unknown"; fi
  if command -v cargo >/dev/null 2>&1; then cargo_version_val="$(clean_meta "$(cargo --version 2>/dev/null | head -n 1)")"; else cargo_version_val="unknown"; fi
  if command -v rustc >/dev/null 2>&1; then rustc_version_val="$(clean_meta "$(rustc --version 2>/dev/null | head -n 1)")"; else rustc_version_val="unknown"; fi
  hyper_version_val="$(clean_meta "$(lock_version hyper)")"
  tokio_version_val="$(clean_meta "$(lock_version tokio)")"
  lean_version_val="$(clean_meta "$(lean --version 2>&1 | head -n 1)")"
  lean_commit_val="$(lean --version 2>&1 | sed -n 's/.*commit \([0-9a-f]\{7,40\}\).*/\1/p' | head -n 1)"
  if ! [[ $lean_commit_val =~ ^[0-9a-f]{7,40}$ ]]; then lean_commit_val="unknown"; fi
  git_head_val="$(git rev-parse HEAD 2>/dev/null)" || fail "git rev-parse HEAD failed"
  [[ $git_head_val =~ ^[0-9a-f]{40}$ ]] || fail "git HEAD is not 40 lowercase hex digits: '$git_head_val'"
  leanin_pin_val="$(manifest_field packages/transport-leanin/lake-manifest.json leanin inputRev)"
  if [ -z "$leanin_pin_val" ]; then
    leanin_pin_val="$(sed -n 's/.*require leanin from git ".*"@"\([^"]*\)".*/\1/p' packages/transport-leanin/lakefile.lean | head -n 1)"
  fi
  leanin_pin_val="$(clean_meta "$leanin_pin_val")"
  sc_tls_pin_val="$(manifest_field packages/transport-leanin/lake-manifest.json sc_tls inputRev)"
  if [ -z "$sc_tls_pin_val" ]; then
    sc_tls_pin_val="$(manifest_field packages/transport-std/lake-manifest.json sc_tls inputRev)"
  fi
  sc_tls_pin_val="$(clean_meta "$sc_tls_pin_val")"

  server_cpus_val="${server_cpus:-none}"
  client_cpus_val="${client_cpus:-none}"
  local obs_interval_val="$observe_interval_ms"
  local connection_observation_val="declared arm fields workers/declared_workers/processes/connections/max_connections/m/concurrency and declared_construction; observed established loopback TCP connections to peer_port from /proc/net/tcp and /proc/net/tcp6 state 01 sampled every ${obs_interval_val}ms during client-run or peer-active span with upper median; Node cluster rows sample per-child /proc/<pid>/fd socket inodes in node-cluster-client.mjs; LeanIn worker threads share one process so per-worker distribution is declared and observed at process/server total only; no data-path relay"
  local duplex_211_val="stable-lean-arms:lean-standalone,lean-client-n1,lean-client-n2,lean-originpool;refused:lean-client-n4,lean-client-n8;node-hyper-anchors-unaffected"
  local backpressure_val="leanin-std-delegated-to-run-client-perf:leanin-h2-validates-98304-byte-prefix-and-cancels-below-production-1024-frame-response-cap;node-hyper-anchors-full-256KiB-response"
  local matrix_profile_val="$matrix_mode"
  local matched_construction_val="none"
  if [ "$matrix_mode" = "matched" ]; then
    matched_construction_val="concurrency=8;connections=workers;workload=bodyless;server=anchor-hyper;roles=client-vs-anchor+loadgen-anchor-server-ceiling"
  fi
  caveat_val="same-host loopback client and peer; local development-loop measurements under observed affinity and cgroup CPU quota with usable_cpus=${nproc_usable_val}; rows whose workers or processes exceed usable_cpus exceed the usable quota; not canonical reference-instance rows; cadence: re-measure when host, topology, quota, toolchain or workload construction changes; same-run paired controls advised"

  declare -A meta_vals=()
  meta_vals[timestamp]="$run_timestamp"
  meta_vals[host]="$host_val"
  meta_vals[kernel]="$kernel_val"
  meta_vals[arch]="$arch_val"
  meta_vals[nproc]="$nproc_val"
  meta_vals[nproc_all]="$nproc_all_val"
  meta_vals[nproc_usable]="$nproc_usable_val"
  meta_vals[cpu_model]="$cpu_model_val"
  meta_vals[cpu_governor]="$cpu_governor_val"
  meta_vals[lscpu_architecture]="$lscpu_arch_val"
  meta_vals[lscpu_cpu_online]="$lscpu_online_val"
  meta_vals[lscpu_threads_per_core]="$lscpu_threads_val"
  meta_vals[lscpu_cores_per_socket]="$lscpu_cores_val"
  meta_vals[lscpu_sockets]="$lscpu_sockets_val"
  meta_vals[lscpu_numa_nodes]="$lscpu_numa_val"
  meta_vals[cpu_online]="$cpu_online_val"
  meta_vals[cpus_allowed_list]="$cpus_allowed_val"
  meta_vals[OMP_NUM_THREADS]="$omp_threads_val"
  meta_vals[LEAN_NUM_THREADS]="$lean_threads_val"
  meta_vals[RAYON_NUM_THREADS]="$rayon_threads_val"
  meta_vals[TOKIO_WORKER_THREADS]="$tokio_threads_val"
  meta_vals[cpu_quota]="$cpu_quota_raw"
  meta_vals[usable_cpu_disclosure]="$usable_cpu_disclosure_val"
  meta_vals[ram_total_mb]="$ram_total_mb"
  meta_vals[ram_available_mb]="$ram_available_mb"
  meta_vals[node_version]="$node_version_val"
  meta_vals[cargo_version]="$cargo_version_val"
  meta_vals[rustc_version]="$rustc_version_val"
  meta_vals[hyper_version]="$hyper_version_val"
  meta_vals[tokio_version]="$tokio_version_val"
  meta_vals[lean_version]="$lean_version_val"
  meta_vals[lean_commit]="$lean_commit_val"
  meta_vals[git_head]="$git_head_val"
  meta_vals[leanin_pin]="$leanin_pin_val"
  meta_vals[sc_tls_pin]="$sc_tls_pin_val"
  meta_vals[pinning]="$pin_val"
  meta_vals[server_cpus]="$server_cpus_val"
  meta_vals[client_cpus]="$client_cpus_val"
  meta_vals[load_before]="$run_load_before"
  meta_vals[load_after]="$run_load_after"
  meta_vals[warmup_seconds]="$warmup_seconds"
  meta_vals[measure_seconds]="$measure_seconds"
  meta_vals[rounds]="$rounds"
  meta_vals[arms]="$arms_effective_csv"
  meta_vals[workloads]="$workloads_effective_csv"
  meta_vals[protocols]="$protocols_effective_csv"
  meta_vals[execution]="$execution"
  meta_vals[observation_interval_ms]="$obs_interval_val"
  meta_vals[out_dir]="$out_dir_abs"
  meta_vals[connection_observation]="$connection_observation_val"
  meta_vals[duplex_211]="$duplex_211_val"
  meta_vals[backpressure_construction]="$backpressure_val"
  meta_vals[cpu_quota_source]="$cpu_quota_source"
  meta_vals[matrix_profile]="$matrix_profile_val"
  meta_vals[matched_construction]="$matched_construction_val"
  meta_vals[caveat]="$caveat_val"

  meta_lines=()
  local key value meta_line
  for key in "${meta_keys[@]}"; do
    value="${meta_vals[$key]:-}"
    [ -n "$value" ] || fail "metadata value for $key is empty"
    meta_line="cscale-meta $key=$value"
    meta_lines+=("$meta_line")
  done
  local metadata_file="$out_dir_abs/metadata.txt"
  {
    for meta_line in "${meta_lines[@]}"; do printf '%s\n' "$meta_line"; done
    printf '# raw topology\n'
    printf '# lscpu\n'
    cat "$lscpu_txt" 2>/dev/null || true
    printf '# cpu_online\n'
    cat /sys/devices/system/cpu/online 2>/dev/null || true
    printf '\n# affinity\n'
    grep -E '^(Cpus_allowed_list|Mems_allowed_list):' /proc/self/status 2>/dev/null || true
    printf '# cgroup\n'
    cat /proc/self/cgroup 2>/dev/null || true
    printf '# cpu.max\n'
    printf '%s\n' "$cpu_quota_raw"
    printf '# meminfo\n'
    grep -E '^(MemTotal|MemAvailable):' /proc/meminfo 2>/dev/null || true
    printf '# loadavg\n'
    cat /proc/loadavg 2>/dev/null || true
    printf '# uname\n'
    uname -a
    printf '# toolchain\n'
    printf 'node_version=%s\n' "$node_version_val"
    printf 'cargo_version=%s\n' "$cargo_version_val"
    printf 'rustc_version=%s\n' "$rustc_version_val"
    printf 'hyper_version=%s\n' "$hyper_version_val"
    printf 'tokio_version=%s\n' "$tokio_version_val"
    printf 'lean_version=%s\n' "$lean_version_val"
    printf 'lean_commit=%s\n' "$lean_commit_val"
    printf 'git_head=%s\n' "$git_head_val"
    printf 'leanin_pin=%s\n' "$leanin_pin_val"
    printf 'sc_tls_pin=%s\n' "$sc_tls_pin_val"
    printf 'pinning=%s\n' "$pin_val"
    printf 'OMP_NUM_THREADS=%s\n' "$omp_threads_val"
    printf 'LEAN_NUM_THREADS=%s\n' "$lean_threads_val"
    printf 'RAYON_NUM_THREADS=%s\n' "$rayon_threads_val"
    printf 'TOKIO_WORKER_THREADS=%s\n' "$tokio_threads_val"
  } >"$metadata_file" || fail "could not write $metadata_file"
}

print_meta() {
  local line
  for line in "${meta_lines[@]}"; do
    printf '%s\n' "$line"
  done
}

# ---------------------------------------------------------------------------
# Run scheduled rows
# ---------------------------------------------------------------------------

run_load_before="$(loadavg_one)" || fail "could not read /proc/loadavg before the run"

for ((round = 1; round <= rounds; round++)); do
  if [ $((round % 2)) -eq 1 ]; then
    for ((idx = 0; idx < ${#jobs[@]}; idx++)); do
      run_row "$round" "$((idx + 1))" "${jobs[$idx]}"
    done
  else
    for ((idx = ${#jobs[@]} - 1; idx >= 0; idx--)); do
      run_row "$round" "$((idx + 1))" "${jobs[$idx]}"
    done
  fi
done

run_load_after="$(loadavg_one)" || fail "could not read /proc/loadavg after the run"
build_meta
print_meta
cat "$rows_tmp" || fail "could not read collected rows"
exit 0
