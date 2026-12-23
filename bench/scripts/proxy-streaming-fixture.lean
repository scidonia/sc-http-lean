/-!
  Driver entrypoint template for the four-cell streaming proxy fixture benchmark.

  The entrypoint takes the Node executable, upstream script and shared token workload:

    proxy-streaming-fixture <node-executable> <upstream-script> <tokens-json>

  It composes the bench-local application pass-through fixture in `bench/proxy/ProxyFixtureBench.lean`
  against the Node loopback SSE upstream `bench/scripts/proxy-upstream.mjs`, exercising the four
  cells `h1_to_h1`, `h1_to_h2`, `h2_to_h1`, `h2_to_h2` in fixed order. The native
  `bench-proxy-streaming` target runs the same `ProxyFixtureBench.runCli` entrypoint through
  `bench/proxy/ProxyStreamingMain.lean`; this template mirrors that entry when the driver is
  invoked from a generated fixture file with `lake env lean --run`.

  It prints one keyed `proxy-streaming-bench scenario=proxy-streaming-fixture kind=fixture cell=...`
  row per cell and a final `proxy-streaming-bench summary scenarios=4 ok=<n> fail=<n>` row, exiting
  nonzero on any failure. Diagnostics go to stderr only, and production Node/hyper comparison rows
  are not emitted here or mixed with these fixture rows.
-/
import ProxyFixtureBench

def main (args : List String) : IO UInt32 :=
  ProxyFixtureBench.runCli args
