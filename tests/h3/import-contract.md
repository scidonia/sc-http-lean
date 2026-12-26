### H3P1

Pure-core import closure, declaration purity, and reserved `.http3` preference.

- **Actor:** a library consumer compiling and inspecting the `Http` package and the `Http.H3`
  module family.

- **Boundary:** the compiler-resolved import closure and declaration environment of `Http` /
  `Http.H3` as observed through `Lean.importModules` and `Environment`, plus the public
  `Http.Protocol.decide` value for preference `.http3`.

- **Outcome:** module discovery under `Http/` finds `Http.H3`, its slice-1 submodules
  (`Http.H3.VarInt`, `Http.H3.Error`, `Http.H3.Settings`, `Http.H3.Frame`, `Http.H3.Field`) and
  the existing library modules, and the compiler resolves every discovered module. The
  compiler-resolved transitive closure contains no `LeanIn`, `LeanIn.*`, `Std.Async`, or
  `Std.Async.*` module; the forbidden-module detector fires on `LeanIn.Net.Tcp` and
  `Std.Async` and not on `Http.H3.Frame`. No declaration whose declaring module is `Http.H3` or
  `Http.H3.*` references an effectful or driver family (`IO`, `BaseIO`, `EIO`, `ST`, `Task`,
  `Std.Mutex`, `Std.Sync.Mutex`, `Std.Condvar`, `Std.Sync.Condvar`, `Std.Async`, `LeanIn`,
  `QuicDriver`); the same purity detector fires on pinned `Http.Session` declarations and on
  `Http.H2Driver` declarations, while the `Http.H2` family is a clean negative control and the
  `Http.H3` family is clean. `Http.Protocol.decide .http3` returns `.error (.reserved .http3)`,
  paired with a valid non-refusal control
  (`Http.Protocol.decide .http1 .tls` with HTTP/1.1 carried) that the reserved-refusal detector
  distinguishes from the refusal. The executable check is `tests/h3/ImportClosureCheck.lean`;
  every assertion prints `PASS <label>` or `FAIL <label>: detail`, and the process exits nonzero
  when any assertion fails.

- **Base observation:** at item base `03b56b41dd8a80ef58566ed564f51e43c2d3ef3d` the tree has no
  `Http/H3.lean` and no `Http/H3/` directory, so no `Http.H3` module family exists to resolve or
  scan; the base `Http.Protocol.decide .http3` already returns `.reserved .http3`
  (`Http/Protocol.lean:112`). The same module search and compiler census find the existing
  `Http/H2.lean`, `Http/H2/Codec/Frame.lean`, `Http/H2/Codec/Settings.lean`, and
  `Http/H2/Codec/Hpack/Huffman.lean` at that revision, and the same purity scanner fires on
  `Http.Session` declarations there. This is a `new surface` contract pinned as a focused static
  check on the real worktree; no reconstructed baseline cut is staged.

- **Limits:** compiler environment and value inspection only; no socket, clock, external process,
  or runtime execution of the codec is exercised here (the wire behavior is `### H3F1`).

- **Focused command:**

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/h3/ImportClosureCheck.lean
  ```
