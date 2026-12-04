/-
# `TransportCurl`

**Deprecated.** This package is frozen and scheduled for removal. Its only remaining capability is
HTTP/2 through curl; native HTTP/2 is tracked in scidonia/sc-http-lean#19 and is needed for gRPC.
New code uses `transport-std` or `transport-leanin`.

The curl process engine: one exchange is one `curl` process whose response head and body arrive
through files. It is the fallback for HTTP/2 and for peers a native adapter cannot serve.

The exchange is adapted to the shared values: `TransportCurl.exchange` takes a `Http.Request` and
returns a complete `Http.Response`, and `TransportCurl.Error` is this engine's typed failure.
`TransportCurl.command?` renders the argv for inspection without starting a process.

The response is whole. `exchange` waits for curl to exit and then reads the body file, so the
result is one `Http.Response`; neither the entry point nor `Response` has a stream type. That
boundary is this adapter's design, not a general curl limitation: this command does not request
`--no-buffer`, so curl may buffer writes to the `-o` file; the engine waits for curl to exit before
it reads the file or returns. Matching native body and trailer event delivery would take a
separate streaming entry point and process lifecycle. Temporary files are removed after every
exchange.

```lean
import TransportCurl

open Http TransportCurl

def main : IO Unit := do
  let url : Url := { scheme := "https", host := "api.example", path := "/v1/things" }
  match ← exchange {} { method := .get, url } with
  | .error error => IO.eprintln toString error
  | .ok response => IO.println s!"{response.status.code} ({response.body.size} bytes)"
```
-/
import TransportCurl.Command
import TransportCurl.Config
import TransportCurl.Dump
import TransportCurl.Error
import TransportCurl.Run
