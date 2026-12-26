# `packages/transport-quic` package contract (H3PKG1)

Scenario headings are the package contract register; the shell assertions live in
`tests/contract-package.sh`.

### H3PKG1 — offline provisioning, honest pins, and check executable

- **Actor:** a package consumer building a fresh copy of the repository offline.
- **Boundary:** `packages/transport-quic/lakefile.lean`, `lake-manifest.json`,
  `tests/fixtures/*.bundle`, `tests/contract-package.sh`,
  `check/TransportQuicCheck/PeerExt.lean`,
  `check/TransportQuicCheck/Contracts/Extended.lean`, and the built `transport-quic-check`
  executable.
- **Outcome:** the package `lakefile.lean` pins `http` from `../..`, `«quic-driver»` from
  `https://github.com/scidonia/leanin-quic.git` at
  `1dedd4dd56bb7dcdd9072ad612bf157817d77ae8` with subdirectory `packages/quic-driver`, and a
  direct top-level `leanin` from `https://github.com/scidonia/leanin.git` at `v0.34.1`; the direct
  `leanin` requirement is the documented workaround for the inherited `«leanin-core»` path entry
  materialized by the upstream driver manifest, so `leanin-core` resolves inside the
  `leanin.git` checkout without editing `leanin-quic`. The generated manifest records the honest
  shape: direct `leanin` (`inherited: false`, rev
  `8fd028ee28d00368e40c2fcfad1c31258f4ef099`, inputRev `v0.34.1`, subDir null), direct
  `«quic-driver»` (`inherited: false`, leanin-quic URL, subDir `packages/quic-driver`, rev and
  inputRev `1dedd4dd56bb7dcdd9072ad612bf157817d77ae8`), inherited `tls` (rev
  `d6496a88f9a08288b9fb418a40144095175deb86`, inputRev `v0.9.0`, subDir null), inherited
  `«sc-crypto-ffi»` (rev `8541e02454cc9202f4bc681607d2ef726efc6662`, inputRev `v0.2.0`, subDir
  `packages/sc-crypto-ffi`), and the exact path entries: `http` dir `../..` (`inherited: false`,
  `copy: false`), `«leanin-core»` (`inherited: true`, dir
  `.lake/packages/leanin/leanin-core`), `«quic-crypto»` (`inherited: true`, dir
  `.lake/packages/quic-driver/packages/quic-driver/../quic-crypto`), `«leanin-quic»`
  (`inherited: true`, dir
  `.lake/packages/quic-driver/packages/quic-driver/../leanin-quic`), `«quic-tls»`
  (`inherited: true`, dir
  `.lake/packages/quic-driver/packages/quic-driver/../quic-tls`), and `quic` (`inherited: true`,
  dir `.lake/packages/quic-driver/packages/quic-driver/../..`), all with `copy: false`, with no
  unexpected entries. A fresh temporary copy excluding `.git` and `.lake` builds offline from
  the four tracked nonempty fixture bundles (`leanin-quic-1dedd4dd56bb7dcdd9072ad612bf157817d77ae8.bundle`,
  `leanin-v0.34.1.bundle`, `sc-tls-lean-v0.9.0.bundle`, `sc-crypto-lean-v0.2.0.bundle`) through
  bare repositories and `url.file://` git URL rewrites with `GIT_ALLOW_PROTOCOL=file`,
  `GIT_CONFIG_GLOBAL=/dev/null`, `GIT_CONFIG_NOSYSTEM=1`, and `GIT_TERMINAL_PROMPT=0`; the offline
  build does not run `lake update` and leaves the manifest unchanged; positive controls resolve
  each rewritten URL and its ref, and the negative control `example.invalid` is refused by
  `GIT_ALLOW_PROTOCOL=file`; materialized checkout revisions match the four pins and
  `leanin-core/lakefile.lean` and `QuicDriver/Loop.lean` are present; the check executable runs
  all seven registered groups (`H3T1`, `H3R1`, `H3S1`–`H3S5`) and reports passing groups.

The shell contract `tests/contract-package.sh` carries the assertions; this file is the
scenario register.
