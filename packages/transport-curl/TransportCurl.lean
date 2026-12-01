/-
# `TransportCurl`

The curl process engine: one exchange is one `curl` process whose response head and body arrive
through files. It is the fallback for HTTP/2 and for peers a native adapter cannot serve.

The exchange is adapted to the shared values: `TransportCurl.exchange` takes a `Http.Request` and
returns a complete `Http.Response`, and `TransportCurl.Error` is this engine's typed failure.
`TransportCurl.command?` renders the argv for inspection without starting a process.

The response is whole. curl writes the body to a file, so it is only complete when the process
exits; there is no incremental delivery surface here, and a caller that needs one uses a native
adapter. Temporary files are removed after every exchange.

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
