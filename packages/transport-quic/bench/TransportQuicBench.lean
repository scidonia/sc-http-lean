import TransportQuicBench.Support
import TransportQuicBench.Metrics
import TransportQuicBench.Peer
import TransportQuicBench.Driver

/-!
Root module for the `TransportQuicBenchSupport` library so its shared library carries the
initializer the precompiled-imports path expects; the `transport-quic-bench` executable imports
the same benchmark modules directly.
-/
