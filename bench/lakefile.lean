import Lake
open Lake DSL

/-!
The micro-benchmark package for the pure wire codecs: the HTTP/1.1 request-head parser, the
HTTP/2 frame codec, and the HPACK encoder and decoder. Each executable drives one fixed
in-memory workload on a native binary and prints two separately timed passes.

The package requires only the root `http` package, because the pure codecs need no adapter
package and the executables link no adapter native library.
-/

package «bench» where
  version := v!"0.1.0"
  license := "Apache-2.0"
  fixedToolchain := true

/-- The pure package whose wire codecs the benchmarks drive directly. -/
require http from ".."

/-- The shared timing harness. A `lean_exe` compiles only its root module, so the modules the
roots import are registered here as a library; the executable roots stay out of the library. -/
@[default_target]
lean_lib «bench-modules» where
  srcDir := "."
  roots := #[`Bench]

/-- HTTP/1.1 request-head parsing. -/
@[default_target]
lean_exe «bench-h1-head-parse» where
  root := `H1HeadParse
  srcDir := "."

/-- HTTP/2 frame header and frame decoding. -/
@[default_target]
lean_exe «bench-h2-frame-decode» where
  root := `H2FrameDecode
  srcDir := "."

/-- HPACK header-list encoding. -/
@[default_target]
lean_exe «bench-hpack-encode» where
  root := `HpackEncode
  srcDir := "."

/-- HPACK header-block decoding. -/
@[default_target]
lean_exe «bench-hpack-decode» where
  root := `HpackDecode
  srcDir := "."
