/-
  The `WebSocketStd` package check.

  It drives the public client surface against the tracked `websocket-leanin` loopback peer, which
  is compiled into a temporary directory. Every case is defined in `WebSocketStdCases` so the
  repository conformance suite runs the same assertions. With no argument every case runs; a
  single case name (for example `WS01`) runs exactly that case, and `WEBSOCKET_STD_CASE` names
  one case the same way.

  Build and run from the package directory:
    nix develop "path:<repository-root>" -c bash -c \
      'cd packages/websocket-std && lake build websocket-std-check && lake exe websocket-std-check'

  The tracked TLS fixtures under `packages/transport-leanin/peer/fixtures` are read for the
  `wss` cases; nothing in the fixture tree is written.
-/
import WebSocketStdCases

open WebSocketStdCases

def main (args : List String) : IO UInt32 :=
  match args with
  | [] => runCases
  | [name] => do
      let ok ← runOnly name
      pure (if ok then 0 else 1)
  | _ => do
      IO.println "usage: websocket-std-check [WSxx]"
      pure 1
