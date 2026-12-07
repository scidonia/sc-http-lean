/-
  WebSocket interop against independent loopback peers.

  Actor: a client application calling the public `WebSocketStd.connect`, `sendText`, `sendBinary`,
  `receive?` and `close` operations. Boundary: real loopback WebSocket servers started by
  `run.sh` — a Python `websockets` server, an independent `websocat` mirror, and TLS nginx
  proxying `/ws` to the Python server — with the per-run generated CA trusted for the `wss` case.

  Each case asserts only what the client observes and exits nonzero on a mismatch.
  `python-text-echo` and `python-binary-echo` assert a Python text and binary echo;
  `server-fragment-reassembly` asserts a server-side fragmented text message reassembled into one
  message; `server-ping-pong` asserts the continuation text that the Python server sends only after
  its pong waiter completes, so `run.sh`'s `PONG` record binds the pong; `client-close-observed`
  closes with code 4002 and reason `client goodbye`, which `run.sh` reads from the Python server's
  record of the received close frame; `server-close-observed` asserts the server's close code 4001
  and reason; `websocat-text-echo` asserts the independent `websocat` text echo;
  `nginx-upgrade-echo` asserts the upgrade and text echo through the nginx TLS `/ws` proxy, which
  validates the 101 on the client side.

  Autobahn `wstest` is not provisioned, the public API exposes no fragmentation control for an
  outgoing message, and it exposes no explicit client ping. `run.sh` reports the Autobahn tooling
  gap, and this check reports the other two as named `GAP` lines, never as passes.
-/
import Std.Time
import WebSocketStd

open Http

namespace WsInterop

/-! ## Reporting -/

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

/-- A rendering of one received value for a failure message. `Message` carries no `Repr`
instance, so each constructor is described explicitly. -/
def describeMessage : Option WebSocketStd.Message → String
  | none => "no message"
  | some (.text value) => s!"text {reprStr value}"
  | some (.binary value) => s!"binary of {value.size} octets"
  | some (.close none reason) => s!"close without a code, reason {reprStr reason}"
  | some (.close (some code) reason) => s!"close {code}, reason {reprStr reason}"

def checkUnit (label : String) (result : Except WebSocketStd.Error Unit) : IO Bool :=
  match result with
  | .ok () => pass label
  | .error error => fail label (toString error)

def checkMessage (label : String) (expected : WebSocketStd.Message)
    (result : Except WebSocketStd.Error (Option WebSocketStd.Message)) : IO Bool :=
  match result with
  | .error error => fail label (toString error)
  | .ok actual =>
      if actual == some expected then
        pass label
      else
        fail label s!"expected {describeMessage (some expected)}, got {describeMessage actual}"

/-- Connect and report the phase and cause on failure. -/
def connectTo (label : String) (config : WebSocketStd.Config) (url : String) :
    IO (Option WebSocketStd.Client) := do
  match ← WebSocketStd.connect config url with
  | .error failure => do
      IO.println s!"FAIL {label}: the upgrade failed: {failure}"
      pure none
  | .ok client => pure (some client)

/-! ## Configuration -/

def wsConfig : WebSocketStd.Config :=
  { transport := { deadline := some (Std.Time.Millisecond.Offset.ofNat 10000) },
    readDeadline := some (Std.Time.Millisecond.Offset.ofNat 10000) }

def wssConfig (ca : String) : WebSocketStd.Config :=
  { wsConfig with
    transport := { wsConfig.transport with tlsCaFile := some ca } }

/-! ## python-text-echo and python-binary-echo: Python text and binary echo -/

def caseTextEcho (port : Nat) : IO Bool := do
  match ← connectTo "python-text-echo the Python text echo upgrade completes" wsConfig
      s!"ws://127.0.0.1:{port}/echo" with
  | none => pure false
  | some client => do
      let sentResult ← WebSocketStd.sendText client "interop text"
      let sent ← checkUnit "python-text-echo the text message is written" sentResult
      let receivedResult ← WebSocketStd.receive? client
      let received ← checkMessage "python-text-echo the Python server echoes the text byte for byte"
        (.text "interop text") receivedResult
      let closeResult ← WebSocketStd.close client
      let closed ← checkUnit "python-text-echo the text echo carrier closes cleanly" closeResult
      pure (sent && received && closed)

def caseBinaryEcho (port : Nat) : IO Bool := do
  let binary := ByteArray.mk #[0x00, 0x01, 0x7F, 0x80, 0xFF]
  match ← connectTo "python-binary-echo the Python binary echo upgrade completes" wsConfig
      s!"ws://127.0.0.1:{port}/echo" with
  | none => pure false
  | some client => do
      let sentResult ← WebSocketStd.sendBinary client binary
      let sent ← checkUnit "python-binary-echo the binary message is written" sentResult
      let receivedResult ← WebSocketStd.receive? client
      let received ← checkMessage
        "python-binary-echo the Python server echoes the exact bytes as one binary message"
        (.binary binary) receivedResult
      let closeResult ← WebSocketStd.close client
      let closed ← checkUnit "python-binary-echo the binary echo carrier closes cleanly" closeResult
      pure (sent && received && closed)

/-! ## server-fragment-reassembly: server-side fragmentation -/

def caseFragmented (port : Nat) : IO Bool := do
  match ← connectTo "server-fragment-reassembly the fragmented server upgrade completes" wsConfig
      s!"ws://127.0.0.1:{port}/fragmented" with
  | none => pure false
  | some client => do
      let receivedResult ← WebSocketStd.receive? client
      let received ← checkMessage
        "server-fragment-reassembly the server's fragmented text is reassembled into one message"
        (.text "interop fragmented text") receivedResult
      let closeResult ← WebSocketStd.close client
      let closed ← checkUnit "server-fragment-reassembly the fragmented carrier closes cleanly" closeResult
      pure (received && closed)

/-! ## server-ping-pong: server ping answered -/

def casePing (port : Nat) : IO Bool := do
  match ← connectTo "server-ping-pong the ping server upgrade completes" wsConfig
      s!"ws://127.0.0.1:{port}/ping" with
  | none => pure false
  | some client => do
      -- The server sends this text only after its pong waiter completes; `run.sh` asserts the
      -- server's own `PONG` record.
      let receivedResult ← WebSocketStd.receive? client
      let received ← checkMessage
        "server-ping-pong the server ping is answered and the continuation text arrives"
        (.text "ping-ok") receivedResult
      let closeResult ← WebSocketStd.close client
      let closed ← checkUnit "server-ping-pong the ping carrier closes cleanly" closeResult
      pure (received && closed)

/-! ## client-close-observed: client close observed by the server -/

def caseClientClose (port : Nat) : IO Bool := do
  match ← connectTo "client-close-observed the client-close server upgrade completes" wsConfig
      s!"ws://127.0.0.1:{port}/client-close" with
  | none => pure false
  | some client => do
      let sentResult ← WebSocketStd.sendText client "closing"
      let sent ← checkUnit "client-close-observed the text before the close is written" sentResult
      -- The server records the received close frame; `run.sh` asserts code 4002 and reason.
      let closeResult ← WebSocketStd.close client (some 4002) "client goodbye"
      let closed ← checkUnit "client-close-observed the close handshake with code 4002 completes" closeResult
      pure (sent && closed)

/-! ## server-close-observed: server close observed by the client -/

def caseServerClose (port : Nat) : IO Bool := do
  match ← connectTo "server-close-observed the server-close upgrade completes" wsConfig
      s!"ws://127.0.0.1:{port}/server-close" with
  | none => pure false
  | some client => do
      let receivedResult ← WebSocketStd.receive? client
      let received ← checkMessage
        "server-close-observed the client observes the server close code 4001 and reason"
        (.close (some 4001) "server goodbye") receivedResult
      let closeResult ← WebSocketStd.close client
      let closed ← checkUnit "server-close-observed the peer-closed carrier is released" closeResult
      pure (received && closed)

/-! ## websocat-text-echo: independent websocat echo -/

def caseWebsocat (port : Nat) : IO Bool := do
  match ← connectTo "websocat-text-echo the websocat mirror upgrade completes" wsConfig
      s!"ws://127.0.0.1:{port}/" with
  | none => pure false
  | some client => do
      let sentResult ← WebSocketStd.sendText client "websocat interop text"
      let sent ← checkUnit "websocat-text-echo the websocat text message is written" sentResult
      let receivedResult ← WebSocketStd.receive? client
      let received ← checkMessage "websocat-text-echo the websocat mirror echoes the text"
        (.text "websocat interop text") receivedResult
      let closeResult ← WebSocketStd.close client
      let closed ← checkUnit "websocat-text-echo the websocat carrier closes cleanly" closeResult
      pure (sent && received && closed)

/-! ## nginx-upgrade-echo: TLS nginx proxy -/

def caseNginxProxy (port : Nat) (ca : String) : IO Bool := do
  -- `wss://localhost` verifies the generated leaf's hostname against the per-run CA, and the
  -- successful connect is the client's validated 101 through nginx.
  match ← connectTo "nginx-upgrade-echo the nginx TLS upgrade is validated as 101" (wssConfig ca)
      s!"wss://localhost:{port}/ws" with
  | none => pure false
  | some client => do
      let sentResult ← WebSocketStd.sendText client "proxied interop text"
      let sent ← checkUnit "nginx-upgrade-echo the proxied text message is written" sentResult
      let receivedResult ← WebSocketStd.receive? client
      let received ← checkMessage "nginx-upgrade-echo the Python backend echoes through the nginx proxy"
        (.text "proxied interop text") receivedResult
      let closeResult ← WebSocketStd.close client
      let closed ← checkUnit "nginx-upgrade-echo the proxied carrier closes cleanly" closeResult
      pure (sent && received && closed)

/-! ## Entry point -/

def runAll (pythonPort websocatPort nginxPort : Nat) (ca : String) : IO Bool := do
  IO.println "GAP ws-outbound-fragmentation: the public WebSocketStd API sends each text or binary message as one frame and exposes no fragmentation control"
  IO.println "GAP ws-client-ping: the public WebSocketStd API exposes no explicit client ping operation"
  let text ← caseTextEcho pythonPort
  let binary ← caseBinaryEcho pythonPort
  let fragmented ← caseFragmented pythonPort
  let ping ← casePing pythonPort
  let clientClose ← caseClientClose pythonPort
  let serverClose ← caseServerClose pythonPort
  let websocat ← caseWebsocat websocatPort
  let nginx ← caseNginxProxy nginxPort ca
  pure (text && binary && fragmented && ping && clientClose && serverClose && websocat && nginx)

def main (args : List String) : IO UInt32 := do
  match args with
  | [pythonText, websocatText, nginxText, ca] =>
      match pythonText.toNat?, websocatText.toNat?, nginxText.toNat? with
      | some pythonPort, some websocatPort, some nginxPort =>
          try
            let ok ← runAll pythonPort websocatPort nginxPort ca
            pure (if ok then 0 else 1)
          catch error => do
            IO.println s!"FAIL the WebSocket interop check raised: {error}"
            pure 1
      | _, _, _ => do
          IO.println "FAIL usage: Check.lean <python-port> <websocat-port> <nginx-port> <nginx-ca-file>"
          pure 2
  | _ => do
      IO.println "FAIL usage: Check.lean <python-port> <websocat-port> <nginx-port> <nginx-ca-file>"
      pure 2

end WsInterop

def main (args : List String) : IO UInt32 := WsInterop.main args
