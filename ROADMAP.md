# mTLS completion: LeanIn parity, write-failure evidence, real-server interop

Finish the client-identity work around `TransportStd` and `TransportLeanin`, and validate
client authentication against a real server. The LeanIn 0.7.0 migration and the remaining
HTTP/2 work are explicitly out of scope for this DAG.

## Decisions

- **Scope.** Four issues: #61 (LeanIn TLS/https loopback check), #65 (LeanIn client
  identity parity), #66 (deterministic typed refusal on a failed write), #67 (real-server
  mTLS interop and the pooled carrier). #50 waits for LeanIn 0.8.0; #57 and the HTTP/2
  remainder wait with it.
- **One pin bump.** I3 owns the single `sc-tls` v0.5.0 pin across both adapters, the
  websocket packages, the suite and the interop H2 package, and the AGENTS dependency
  note. No other item edits manifests or lakefiles.
- **Evidence, not claims.** I3 may assert a typed refusal only when the alert is
  readable; an alert lost to a reset stays `sendFailed`. Early-response bytes must be
  preserved or the limitation recorded explicitly, never silently dropped. I4 names the
  server-side observation that proves client authentication.
- **Validation is not a manufactured red.** I1 and I4 are verification work; new cases
  are expected to pass once real. A case that finds a defect produces its own fix and
  red. I2 and I3 have behavior contracts in their selected workflow profiles.
- **Profiles.** I2 is Assurance (client identity). I1, I3 and I4 are Standard.

## Items

| Id | Title | Size | Profile | Workflow | Depends on |
| --- | --- | --- | --- | --- | --- |
| I1 | LeanIn TLS/https loopback check | L | Standard | build-first | - |
| I2 | LeanIn client identity (mTLS parity) | M | Assurance | build-first | I1 |
| I3 | Deterministic typed refusal after a failed request write | L | Standard | build-first | - |
| I4 | Real-server mTLS interop and pooled carrier | M | Standard | build-first | - |

## Sequencing

I1 lands first and builds the LeanIn TLS fixture/check. I2 reuses that fixture, so it
follows I1; the two share `packages/transport-leanin/check`. I3 is independent of I1/I2
and can run beside I2 once I1 is accepted. I4 shares `AGENTS.md` and `flake.nix` with
I1/I3, so it runs after them. The single `sc-tls` pin bump belongs to I3; the other items
consume whatever tag the collector then carries.

```json
{
  "version": 2,
  "collector": "dag/mtls-completion",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [
    {
      "id": "LEANIN-TLS-CHECK",
      "name": "LeanIn TLS loopback check",
      "owner": "I1",
      "surface": [
        "packages/transport-leanin/check"
      ]
    }
  ],
  "settlements": [],
  "items": [
    {
      "id": "I1",
      "title": "LeanIn TLS/https loopback check",
      "outcome": "The transport-leanin check proves the TLS/https exchange against a loopback TLS peer: handshake and certificate verification, ALPN selection, and the clean close versus truncated outcomes, with temporary credentials and no public network.",
      "dependsOn": [],
      "consumes": [],
      "ownedPaths": [
        "packages/transport-leanin/check",
        "AGENTS.md"
      ],
      "overlap": "serialize",
      "overlapNote": "AGENTS.md is shared with I2-I4; the check directory is shared with I2",
      "order": 1,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a configured-CA https exchange completes and the response bytes are asserted",
        "an untrusted CA and a name mismatch are refused before a response",
        "ALPN offer/selection and the clean close_notify versus truncated distinction are asserted"
      ],
      "commit": "test: add a TLS loopback exchange check to transport-leanin"
    },
    {
      "id": "I2",
      "title": "LeanIn client identity (mTLS parity)",
      "outcome": "TransportLeanin can carry an optional client certificate/key pair into its verified TLS session, preserving the server-only default and the typed identity refusals, with loopback strict-peer evidence.",
      "dependsOn": ["I1"],
      "consumes": ["LEANIN-TLS-CHECK"],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin",
        "packages/transport-leanin/check",
        "packages/transport-leanin/README.md",
        "AGENTS.md"
      ],
      "overlap": "serialize",
      "overlapNote": "the check directory is shared with I1; I2 edits the transport-leanin AGENTS command while I3 edits the dependency note",
      "order": 2,
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "a configured client identity is accepted by a strict TLS 1.3 loopback peer and the response completes",
        "no identity against the strict peer reports clientIdentityRequired when the alert is readable",
        "one-only and mismatched pairs report setup and clientKeyCheck exactly"
      ],
      "commit": "transport-leanin: carry an optional client identity for mTLS"
    },
    {
      "id": "I3",
      "title": "sc-tls v0.5.0 pin and dependency documentation",
      "outcome": "The repository pins sc-tls v0.5.0 once across both adapters and affected manifests, with the public version examples and the failure? input/plaintext limit documented. The failed-write recovery is out of this item: it is blocked on a post-handshake-auth capability tracked by sc-tls-lean#14 and remains open in sc-http-lean#66.",
      "dependsOn": [],
      "consumes": [],
      "ownedPaths": [
        "packages/transport-std/TransportStd/Exchange.lean",
        "packages/transport-std/check/Runtime.lean",
        "packages/transport-std/check/MtlsRefusalPeer.c",
        "packages/transport-std/lakefile.lean",
        "packages/transport-std/lake-manifest.json",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/websocket-std/lake-manifest.json",
        "packages/websocket-leanin/lake-manifest.json",
        "tests/suite/lake-manifest.json",
        "tests/interop/h2/lake-manifest.json",
        "README.md",
        "packages/transport-std/README.md",
        "AGENTS.md"
      ],
      "overlap": "serialize",
      "overlapNote": "AGENTS.md is shared with I1 and I4; the pin files are this item's alone",
      "order": 3,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "all affected lakefiles and manifests resolve sc-tls v0.5.0, and the existing adapter, websocket, suite and H2 checks stay green",
        "the public version examples name v0.5.0 and the AGENTS dependency note states the failure? input/plaintext limit without a recovery claim",
        "the std bounded sendFailed-on-lost-alert limitation is stated, and no recovery behavior is claimed"
      ],
      "commit": "transport-std: recover a pending TLS refusal after a failed write"
    },
    {
      "id": "I4",
      "title": "Real-server mTLS interop and pooled carrier",
      "outcome": "The interop harness proves client authentication against a real server that verifies client certificates, including a pooled/reused connection, with temporary credentials and loopback-only execution.",
      "dependsOn": [],
      "consumes": [],
      "ownedPaths": [
        "tests/interop/mtls",
        "tests/interop/harness.sh",
        "flake.nix",
        "AGENTS.md"
      ],
      "overlap": "serialize",
      "overlapNote": "AGENTS.md and flake.nix are shared with I1/I3",
      "order": 4,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a real server configured to verify a client certificate accepts the configured identity and returns the expected response",
        "a missing or untrusted client identity is refused by the server and reported as the typed client error",
        "the same identity works on a reused pooled connection, and the server-side observation proves client authentication"
      ],
      "commit": "test: add mTLS interop against a real server"
    }
  ]
}
```
