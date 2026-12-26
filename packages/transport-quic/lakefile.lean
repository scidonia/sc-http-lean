import Lake
open Lake DSL

/-!
The `transport-quic` package: a standalone client-side HTTP/3 adapter over leanin-quic's
`QuicDriver` at commit `1dedd4dd56bb7dcdd9072ad612bf157817d77ae8` (release tag `v0.2.0`,
carrying the LeanIn `v0.34.1` and sc-tls-lean `v0.9.0` pin bump and its receive-path report),
plus a check harness and a check-owned minimal HTTP/3 server peer.

The package pins the upstream driver by git commit and package subdirectory. The driver's own
path requirements (`quic` from `../..`, and the `quic-crypto`, `leanin-quic`, `quic-tls`
siblings) resolve inside the materialized leanin-quic checkout, so nothing from leanin-quic is
copied into this repository. The package's resolved pins live in its own
`lake-manifest.json`; it is materialized offline from the tracked fixture bundles under
`tests/fixtures/` by `tests/contract-package.sh`.

`precompileImports := true` is needed because LeanIn carries `@[extern]`-backed initializers,
and the check executable links OpenSSL and libuv with `-lssl -lcrypto -luv`; transitive
`extern_lib` archives are linked automatically.
-/

package «transport-quic» where
  version := v!"0.1.0"
  description := "Client-side HTTP/3 adapter over leanin-quic's QuicDriver."
  keywords := #["http", "http/3", "quic", "client", "transport"]
  license := "Apache-2.0"
  fixedToolchain := true
  precompileImports := true

/-- The shared HTTP package, whose pure `Http.H3` codec and connection engine this adapter
drives. -/
require http from "../.."

/-- The pinned leanin-quic connection driver, consumed from its package subdirectory at the
required commit (release tag `v0.2.0`). -/
require «quic-driver» from git "https://github.com/scidonia/leanin-quic.git" @ "1dedd4dd56bb7dcdd9072ad612bf157817d77ae8" / "packages/quic-driver"

/-- Top-level pin for the transitive runtime whose checked-in manifest carries the inherited
`«leanin-core»` path entry Lake cannot rebase out of a git-subdirectory package: pinning
`leanin` here lets its own `leanin-core` path requirement resolve inside the materialized
`leanin.git` checkout. -/
require leanin from git "https://github.com/scidonia/leanin.git" @ "v0.34.1"

/-- The public adapter library, rooted at `TransportQuic`. -/
@[default_target]
lean_lib TransportQuic where
  globs := #[.one `TransportQuic, .submodules `TransportQuic]

/-- Support modules for the check executable under `check/`. Not a default target. -/
lean_lib TransportQuicCheckSupport where
  srcDir := "check"
  globs := #[.one `TransportQuicCheckSupport, .one `TransportQuicCheck,
    .submodules `TransportQuicCheck]

/-- The runnable check executable, rooted under `check/`. It imports `TransportQuic` and the
check harness and peer under `check/`. -/
lean_exe «transport-quic-check» where
  root := `Main
  srcDir := "check"
  extraDepTargets := #[`TransportQuicCheckSupport]
  moreLinkArgs := #["-lssl", "-lcrypto", "-luv"]

/-- Support modules for the HTTP/3 client benchmark under `bench/`. Not a default target. -/
lean_lib TransportQuicBenchSupport where
  srcDir := "bench"
  globs := #[.one `TransportQuicBenchSupport, .one `TransportQuicBench,
    .submodules `TransportQuicBench]

/-- The runnable HTTP/3 client benchmark (`--role peer|client`), rooted under `bench/`. -/
lean_exe «transport-quic-bench» where
  root := `TransportQuicBenchMain
  srcDir := "bench"
  extraDepTargets := #[`TransportQuicBenchSupport]
  moreLinkArgs := #["-lssl", "-lcrypto", "-luv"]
