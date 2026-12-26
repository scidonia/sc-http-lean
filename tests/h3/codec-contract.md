### H3F1

Pure HTTP/3 wire codec over in-memory `ByteArray` values.

- **Actor:** an HTTP/3 peer sending wire frames, SETTINGS payloads, variable-length integers, and
  request/response field sections to a consumer of the pure `Http.H3` library.

- **Boundary:** the public `Http.H3` entries (`Http.H3.VarInt`, `Http.H3.Error`,
  `Http.H3.Settings`, `Http.H3.Frame`, `Http.H3.Field`), invoked as pure functions over
  `ByteArray` values. No socket, clock, external process, or public network is involved.

- **Outcome:** the codec produces the RFC 9114 / RFC 9204 / RFC 9000 exact wire bytes and decoded
  values for variable-length integers, error codes and families, SETTINGS parameters, frames and
  message heads, and refuses malformed or forbidden input with the typed error constructors and
  HTTP/3 error-code mappings the modules define. Every refusal is paired with a valid control
  exercising the same codec entry.

  SETTINGS parameter handling follows RFC 9114 §7.2.4 and §7.2.4.1. A non-reserved identifier
  this vocabulary does not define, including the GREASE identifiers of the form
  `0x1f * N + 0x21`, is parsed as a variable-length identifier-value pair and ignored, omitted
  from the decoded setting list: a payload carrying only unknown or GREASE parameters decodes
  to the empty list, and one mixing them with defined parameters returns only the defined
  settings. `Settings.encode` writes an unknown or GREASE parameter within the variable-length
  integer range with its exact bytes. The HTTP/2-only identifiers `0x00`, `0x02`, `0x03`,
  `0x04`, and `0x05` are reserved: receiving or encoding one is refused with
  `Settings.Error.reservedIdentifier (Settings.Id.ofNat wireId) value`, mapped to
  `H3_SETTINGS_ERROR`, with the reserved value carried in the error and each refusal paired
  with a valid defined-setting control. A wire identifier occurring more than once in one
  payload is refused with `Settings.Error.duplicate` mapped to `H3_SETTINGS_ERROR` (RFC 9114
  §7.2.4 permits treating duplicate identifiers as a connection error), tracked across
  defined, unknown, and GREASE identifiers alike, and `Settings.encode` refuses a duplicate
  before producing bytes. An out-of-range value for a defined identifier is
  `Settings.Error.invalidValue` mapped to `H3_SETTINGS_ERROR`; a payload that is not a whole
  sequence of identifier-value variable-length integers is `Settings.Error.malformed` mapped to
  `H3_FRAME_ERROR`. A SETTINGS frame applies the same rules: its payload with an unknown or
  GREASE parameter decodes and encodes successfully with the parameter omitted from the
  decoded settings, while a reserved HTTP/2 parameter is refused with the preserved
  `Settings.Error` and `H3_SETTINGS_ERROR` code.

  Frame type handling follows RFC 9114 §7.2.8 and §11.2.1. The HTTP/2-only frame types
  `0x02`, `0x06`, `0x08`, and `0x09` are reserved: receiving or encoding one — as a wire type,
  header, or frame value — is refused with `Frame.Error.reservedFrameType code`, mapped to
  `H3_FRAME_UNEXPECTED`, on any stream kind, each refusal paired with a valid frame control.
  `FrameType.ofNat` maps each reserved code to `.reservedHttp2` with the diagnostic name
  `RESERVED(0xXX)`, `FrameType.allowedOn` refuses it on both request and control streams, and
  `validateOnStream` reports `reservedFrameType` for it; an unknown non-reserved extension frame
  type such as `0x21` or `0x1f0` is preserved and accepted on any stream. The executable check is
  `tests/h3/FrameContract.lean`; every assertion prints `PASS <label>` or `FAIL <label>: detail`, and the process exits nonzero when any assertion fails.

- **Limits:** pure codec only; no connection state, stream sequencing, flow control, QPACK
  compression, or transport is exercised. `Http.H3` module absence, import closure, declaration
  purity, and the reserved `.http3` preference are covered separately by `### H3P1`.

- **Focused command:**

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/h3/FrameContract.lean
  ```
