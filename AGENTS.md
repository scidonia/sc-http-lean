# Repository test decisions

## Toolchain

- Run every command that needs the toolchain through the flake, never an activated shell:
  `nix develop "path:$PWD" -c lake build` and
  `nix develop "path:$PWD" -c bash <check command>`. The shell provides the official Lean
  release that `lean-toolchain` names (4.35.0), a C compiler, and OpenSSL's headers and
  libraries. Where the flake cannot be built, run the same commands with the toolchain
  `lean-toolchain` names and say which of the two ran.
- `nix develop "path:$PWD" -c lake build` builds the `Http` library, which is the default
  target. The library is the root module `Http` plus every module under `Http/` that the
  `globs` in `lakefile.lean` picks up; everything under `tests/` is outside that target. An
  executable is built on demand, by name, and its module is compiled only then.
- `lake build` is compilation evidence: the package loads and its Lean modules elaborate. It is
  not evidence that a request, a response, a codec, or a peer exchange behaves as claimed, and it
  exercises no network call.
- `nix flake check` checks the flake's outputs and the treefmt formatting on a clean tree. It
  builds no library and proves no behavior.

## Behavior

- Client-route behavior is proved by executed checks against loopback peers that the check starts. Pure values, codecs, engine states and policy decisions are exercised through their public entry points. A build, an import, or a type check cannot stand in for that evidence, and no check depends on a language model or a public network service.
- A check file lives in this repository under `tests/<area>/`, and the command that runs it is
  recorded in this file with the area it covers. A check drives a public entry point, names the
  actor and the boundary, and asserts its own outcome; it exits nonzero on a mismatch.
- The conformance executable `http-contract` is declared in `lakefile.lean` with its root module
  `Main` under `tests/suite/`. Its sources arrive with the conformance work, so there is no
  suite command in this file yet and nothing under `tests/` is advertised as runnable. Until
  then, building that target fails because its root module has no source file.
- The library target's import closure contains no `LeanIn` and no `Std.Async`. An adapter that
  carries an exchange over a runtime imports that runtime from its own package, outside this
  library.
- The kernel-checked invariants that the wire and engine work adds depend only on the axioms
  `Classical.choice`, `Quot.sound`, and `propext`. No axiom outside that set is admitted without
  a stated reason, and the check for those invariants rejects every other axiom, including
  `sorryAx`.
