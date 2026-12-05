/-
Copyright © 2026, Riley Betts Ltd (rileybetts.ai)
Released under Apache 2.0 license as described in the file LICENSE.

Copied from RileyBetts/lean-grpc at commit
2e7712ae2f43a26a03790b573e2d788616cef655 (`Hpack.lean`, blob
4ba86fa333c3b0a5fd9a115433fced551a22f6c3). Changes: the import paths name the copied
modules under `Http.H2.Codec`; the unused `Bytes` imports and the `version` declaration
are removed.
-/
import Http.H2.Codec.Hpack.StaticTable
import Http.H2.Codec.Hpack.Huffman
import Http.H2.Codec.Hpack.Decode
import Http.H2.Codec.Hpack.Encode
