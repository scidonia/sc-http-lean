/-
  Compatibility fast-path verification contract for the public
  `HttpServerLeanin.H1.serveConn` route.

  Actor: a Lean caller driving the public `HttpServerLeanin.H1.serveConn` route over a
  check-owned loopback listener and client on a caller-owned carrier loop and executor, with a
  caller-supplied `StreamHandler` and the live swept clock.

  Boundary: public `HttpServerLeanin.H1.serveConn` plus the public `H1` request, response,
  body-reader and response-writer types. Every row is a loopback HTTP/1.1 exchange observed as
  socket bytes and handler/reader/writer observations; no private symbol, internal call or
  source text is asserted.

  Given: one executor, one carrier loop, one check-owned loopback listener, a check-owned
  loopback client, `LeanIn.Runtime.Clock.live` with a bounded read stall, and a caller-supplied
  in-memory `StreamHandler` per row.

  When: the client drives the loopback connection(s) with complete HTTP/1.1 (or HTTP/1.0 where
  the version matters) requests and reads the framed responses to end of stream or through the
  response framing.

  Then: each row binds the wire result and the handler/reader/writer observations to the pinned
  v0.9.2 compatibility policy: keep-alive reuse and message bounds, body framing and body
  limits, header field-line bounds, automatic and application `100-continue`, streamed request
  and response bodies and status/body suppression, refusals and handler failure mapping,
  public reader/writer operation errors and status observations, and repeated bodyless
  keep-alive responses with a body-bearing control.

  Why: this check pins the observable compatibility policy of the directly-driven H1 route
  while the connection loop is compiled and per-request VM allocations are reduced.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h1-compat-fastpath-contract && lake exe http-server-leanin-h1-compat-fastpath-contract'
-/
import Http.Wire
import HttpServerLeanin
import HttpServerLeanin.H1
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Runtime.VM
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Async.TCP

open LeanIn.Runtime

namespace H1CompatFastPathContract

/-! ## Reporting -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEq (label : String) (expected actual : Nat) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {expected}, got {actual}"
    pure false

def checkEqString (label : String) (expected actual : String) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {reprStr expected}, got {reprStr actual}"
    pure false

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

def checkThat (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label detail
    pure false

def sameError (expected actual : IO.Error) : Bool :=
  match expected, actual with
  | .userError wanted, .userError got => wanted == got
  | _, _ => false

def errorTag : IO.Error → String
  | .userError message => "userError:" ++ message
  | error => "other:" ++ toString error

def describeRouteOutcome : Except IO.Error Unit → String
  | .ok () => "ok"
  | .error error => "error:" ++ errorTag error

def checkRouteOk (label : String) (served : Except IO.Error Unit) : IO Bool :=
  checkThat label s!"the route failed: {describeRouteOutcome served}"
    (match served with | .ok () => true | .error _ => false)

def checkRouteError (label : String) (expected : IO.Error)
    (served : Except IO.Error Unit) : IO Bool :=
  checkThat label
    (match served with
     | .ok () => s!"the route completed normally; expected {errorTag expected}"
     | .error error => s!"expected {errorTag expected}, got {errorTag error}")
    (match served with
     | .error error => sameError expected error
     | .ok () => false)

def textOfBytes (bytes : ByteArray) : String :=
  (String.fromUTF8? bytes).getD "<non-utf8-bytes>"

/-! ## Ordering log helpers -/

abbrev Log := IO.Ref (Array String)

def newLog : IO Log := IO.mkRef (#[] : Array String)

def pushLog (log : Log) (entry : String) : IO Unit :=
  log.modify fun entries => entries.push entry

def pushLogVm (log : Log) (entry : String) : VM Unit :=
  monadLift (pushLog log entry : IO Unit)

/-! ## Wire response reading -/

partial def findHeadEnd (bytes : ByteArray) : Option Nat :=
  let rec go (i : Nat) : Option Nat :=
    if i + 3 < bytes.size then
      if bytes.get! i == 0x0D && bytes.get! (i + 1) == 0x0A
          && bytes.get! (i + 2) == 0x0D && bytes.get! (i + 3) == 0x0A then
        some i
      else go (i + 1)
    else none
  go 0

def findLineFeed (bytes : ByteArray) : Option Nat := Id.run do
  let mut i := 0
  while i < bytes.size do
    if bytes.get! i == 0x0A then return some i
    i := i + 1
  return none

structure RawHead where
  version : String
  code : Nat
  reason : String
  fields : Array (String × String)
deriving Repr

def parseStatusLine (line : String) : Except String (String × Nat × String) := do
  match line.splitOn " " with
  | version :: code :: rest =>
      match code.toNat? with
      | some n => pure (version, n, String.intercalate " " rest)
      | none => throw s!"the status line code {reprStr code} is not decimal"
  | _ => throw s!"the status line {reprStr line} is malformed"

def parseFieldLine (line : String) : Except String (String × String) := do
  match line.splitOn ":" with
  | name :: rest =>
      if rest.isEmpty then
        throw s!"the field line {reprStr line} has no colon"
      else
        pure (name, (String.intercalate ":" rest).trimAscii.toString)
  | _ => throw s!"the field line {reprStr line} has no colon"

def parseHeadBlock (block : ByteArray) : Except String RawHead := do
  let text ← match String.fromUTF8? block with
    | some text => pure text
    | none => throw "the response head is not UTF-8"
  match text.splitOn "\r\n" with
  | [] => throw "the response head has no status line"
  | line :: fieldLines =>
      let (version, code, reason) ← parseStatusLine line
      let parsed ← fieldLines.mapM parseFieldLine
      pure { version, code, reason, fields := parsed.toArray }

def rawFieldValues (head : RawHead) (name : String) : Array String :=
  head.fields.filterMap fun (field, value) =>
    if field.toLower == name.toLower then some value else none

def rawFieldValue? (head : RawHead) (name : String) : Option String :=
  (rawFieldValues head name)[0]?

def isBodyForbidden (status : Nat) : Bool :=
  status < 200 || status == 204 || status == 304

def isChunkedResponse (head : RawHead) : Bool :=
  match rawFieldValue? head "transfer-encoding" with
  | none => false
  | some value =>
      let tokens := (value.splitOn ",").map (fun t => t.trimAscii.toString.toLower)
        |>.filter (fun t => !t.isEmpty)
      tokens.getLast? == some "chunked"

def stripLineEnd (line : ByteArray) : ByteArray :=
  let n := line.size
  let n1 := if n > 0 && line.get! (n - 1) == 0x0A then n - 1 else n
  let n2 := if n1 > 0 && line.get! (n1 - 1) == 0x0D then n1 - 1 else n1
  line.extract 0 n2

def parseChunkSize (line : ByteArray) : Option Nat := Id.run do
  let bytes := stripLineEnd line
  let mut acc := 0
  let mut any := false
  for i in [0:bytes.size] do
    let c := bytes.get! i
    if c == 0x3B || c == 0x20 || c == 0x09 then break
    else if c >= 0x30 && c <= 0x39 then
      acc := acc * 16 + (c - 0x30).toNat
      any := true
    else if c >= 0x61 && c <= 0x66 then
      acc := acc * 16 + ((c - 0x61).toNat + 10)
      any := true
    else if c >= 0x41 && c <= 0x46 then
      acc := acc * 16 + ((c - 0x41).toNat + 10)
      any := true
    else return none
  return if any then some acc else none

structure Client where
  sock : Std.Async.TCP.Socket.Client
  buf : IO.Ref ByteArray
  ended : IO.Ref Bool

def clientConnect (port : Nat) : IO Client := do
  let sock ← Std.Async.TCP.Socket.Client.mk
  Std.Async.Async.block
    (Std.Async.TCP.Socket.Client.connect sock (LeanIn.Runtime.loopback port.toUInt16))
  let buf ← IO.mkRef ByteArray.empty
  let ended ← IO.mkRef false
  pure { sock, buf, ended }

def clientSend (c : Client) (bytes : ByteArray) : IO Unit :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.send c.sock bytes)

def clientShutdown (c : Client) : IO Unit :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown c.sock)

def clientFill (c : Client) : IO Bool := do
  if ← c.ended.get then
    pure false
  else
    match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? c.sock 65536) with
    | none =>
        c.ended.set true
        pure false
    | some bytes =>
        c.buf.modify fun buf => buf ++ bytes
        pure true

def clientEnsure (c : Client) (n : Nat) : IO Unit := do
  let mut enough := decide ((← c.buf.get).size ≥ n)
  while !enough do
    let more ← clientFill c
    let size := (← c.buf.get).size
    if !more then
      throw (IO.userError s!"the connection ended with {size} bytes buffered; needed {n}")
    enough := decide (size ≥ n)

def clientTake (c : Client) (n : Nat) : IO ByteArray := do
  clientEnsure c n
  let buf ← c.buf.get
  c.buf.set (buf.extract n buf.size)
  pure (buf.extract 0 n)

def clientReadLine (c : Client) : IO ByteArray := do
  let mut found : Option Nat := findLineFeed (← c.buf.get)
  while found.isNone do
    let more ← clientFill c
    if !more then
      throw (IO.userError "the connection ended inside a response line")
    found := findLineFeed (← c.buf.get)
  let nl := found.get!
  let buf ← c.buf.get
  let line := buf.extract 0 (nl + 1)
  c.buf.set (buf.extract (nl + 1) buf.size)
  pure line

def clientReadHead (c : Client) : IO (ByteArray × RawHead) := do
  let mut found : Option Nat := findHeadEnd (← c.buf.get)
  while found.isNone do
    let more ← clientFill c
    if !more then
      let size := (← c.buf.get).size
      throw (IO.userError s!"the connection ended before a complete response head ({size} bytes buffered)")
    found := findHeadEnd (← c.buf.get)
  let stop := found.get!
  let buf ← c.buf.get
  let raw := buf.extract 0 (stop + 4)
  let headBytes := buf.extract 0 stop
  c.buf.set (buf.extract (stop + 4) buf.size)
  match parseHeadBlock headBytes with
  | .error detail => throw (IO.userError detail)
  | .ok head => pure (raw, head)

def clientReadChunked (c : Client) : IO (ByteArray × ByteArray) := do
  let mut body := ByteArray.empty
  let mut raw := ByteArray.empty
  let mut finished := false
  while !finished do
    let line ← clientReadLine c
    raw := raw ++ line
    match parseChunkSize line with
    | none => throw (IO.userError s!"malformed chunk-size line: {describeBytes line}")
    | some 0 =>
        let mut trailersDone := false
        while !trailersDone do
          let trailerLine ← clientReadLine c
          raw := raw ++ trailerLine
          if (stripLineEnd trailerLine).isEmpty then
            trailersDone := true
        finished := true
    | some size =>
        let data ← clientTake c size
        let crlf ← clientTake c 2
        if crlf != "\r\n".toUTF8 then
          throw (IO.userError s!"a chunk's data was not followed by CRLF: {describeBytes crlf}")
        body := body ++ data
        raw := raw ++ data ++ crlf
  pure (body, raw)

def clientReadAll (c : Client) : IO ByteArray := do
  let initial ← c.buf.get
  c.buf.set ByteArray.empty
  let mut acc := initial
  let mut more := true
  while more do
    if ← c.ended.get then
      more := false
    else
      match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? c.sock 65536) with
      | none =>
          c.ended.set true
          more := false
      | some bytes => acc := acc ++ bytes
  pure acc

def clientReadBody (c : Client) (head : RawHead) (headRequest : Bool) :
    IO (ByteArray × ByteArray) := do
  if headRequest || isBodyForbidden head.code then
    pure (ByteArray.empty, ByteArray.empty)
  else if isChunkedResponse head then
    clientReadChunked c
  else
    match rawFieldValue? head "content-length" with
    | some text =>
        match text.toNat? with
        | some n =>
            let body ← clientTake c n
            pure (body, body)
        | none =>
            let body ← clientReadAll c
            pure (body, body)
    | none =>
        let body ← clientReadAll c
        pure (body, body)

def clientReadResponse (c : Client) (headRequest : Bool := false) :
    IO (ByteArray × RawHead × ByteArray × ByteArray) := do
  let (rawHead, head) ← clientReadHead c
  let (body, rawBody) ← clientReadBody c head headRequest
  pure (rawHead, head, body, rawBody)

structure ParsedExchange where
  rawHead : ByteArray
  head : RawHead
  body : ByteArray
  rawBody : ByteArray
  trailing : ByteArray

def exchangeOne (port : Nat) (request : ByteArray) (headRequest : Bool := false) :
    IO ParsedExchange := do
  let c ← clientConnect port
  clientSend c request
  let (rawHead, head, body, rawBody) ← clientReadResponse c headRequest
  let trailing ← clientReadAll c
  pure { rawHead, head, body, rawBody, trailing }

def exchangeToEnd (port : Nat) (request : ByteArray) : IO ByteArray := do
  let c ← clientConnect port
  clientSend c request
  clientReadAll c

/-! ## Shared request and handler helpers -/

abbrev H1Config := HttpServerLeanin.H1.Config
abbrev H1Limits := HttpServerLeanin.H1.Limits
abbrev H1ResponseHead := HttpServerLeanin.H1.ResponseHead
abbrev H1StreamHandler := HttpServerLeanin.H1.StreamHandler
abbrev H1BodyReader := HttpServerLeanin.H1.BodyReader
abbrev H1ResponseWriter := HttpServerLeanin.H1.ResponseWriter
abbrev H1RequestHead := HttpServerLeanin.H1.RequestHead

/-- A short bounded read stall: only a failure guard, never an elapsed-time assertion. -/
def shortStall : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 2000

def defaultConfig : H1Config :=
  { limits := {}, stallTimeout := shortStall }

def requestBytes (method target version : String) (headers : List String)
    (body : String := "") : ByteArray :=
  let head := method ++ " " ++ target ++ " " ++ version ++ "\r\n"
    ++ String.join (headers.map fun line => line ++ "\r\n")
    ++ "\r\n"
  (head ++ body).toUTF8

def listenPort (listener : LeanIn.Runtime.Listener) : IO Nat := do
  let address ← LeanIn.Runtime.Listener.sockName listener
  match address with
  | .v4 bound => pure bound.port.toNat
  | .v6 bound => pure bound.port.toNat

/-- Run one loopback connection through the public `HttpServerLeanin.H1.serveConn` route on a
caller-owned loop and executor under the live swept clock. -/
def withH1Route {α : Type} (config : H1Config) (handler : H1StreamHandler)
    (client : Nat → IO α) : IO (Except IO.Error Unit × Except String α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let servedRef ← IO.mkRef (Except.ok () : Except IO.Error Unit)
  let clientRef ← IO.mkRef (none : Option (Except String α))
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
    let port ← listenPort listener
    let clientTask ← IO.asTask (do
        try
          let value ← client port
          clientRef.set (some (Except.ok value))
        catch error =>
          clientRef.set (some (Except.error (toString error)))) _root_.Task.Priority.dedicated
    let serverProgram : LeanIn.Task.EAsync IO.Error Unit := do
      let conn ← LeanIn.Runtime.Listener.accept listener hooks
      HttpServerLeanin.H1.serveConn config clock conn handler
    let served ← LeanIn.Runtime.runOn loop executor serverProgram
    servedRef.set served
    match ← IO.wait clientTask with
    | .ok () => pure ()
    | .error error => clientRef.set (some (Except.error (toString error)))
    executor.stop
  let served ← servedRef.get
  let clientResult ← clientRef.get
  pure (served, match clientResult with
    | some result => result
    | none => Except.error "the check client task produced no result")

/-- Read a request body to its end, returning the bytes and the piece sizes delivered. -/
def readBodyAllVm (reader : H1BodyReader) : VM (ByteArray × Array Nat) := do
  let mut body := ByteArray.empty
  let mut sizes : Array Nat := #[]
  let mut reading := true
  while reading do
    match ← reader.recv 65536 with
    | some piece =>
        body := body ++ piece
        sizes := sizes.push piece.size
    | none => reading := false
  pure (body, sizes)

def recordBodyObservation (log : Log) (head : H1RequestHead) (reader : H1BodyReader) :
    VM ByteArray := do
  let (body, _sizes) ← readBodyAllVm reader
  let drained ← reader.drained
  let left ← reader.leftover
  pushLogVm log s!"enter:{head.targetString}"
  pushLogVm log s!"body:{textOfBytes body}"
  pushLogVm log s!"drained:{drained}"
  pushLogVm log s!"leftover:{textOfBytes left}"
  pure body

/-- A handler that reads the request body and answers with the same bytes. -/
def echoBodyHandler (log : Log) : H1StreamHandler :=
  fun head reader writer => do
    let body ← recordBodyObservation log head reader
    HttpServerLeanin.H1.respond writer
      ({ status := 200, reason := "OK" } : H1ResponseHead) body

/-- A handler that records its target and answers with a fixed status, reason and body. -/
def fixedHandler (log : Log) (status : Nat) (reason : String) (body : String) :
    H1StreamHandler :=
  fun head _reader writer => do
    pushLogVm log s!"enter:{head.targetString}"
    HttpServerLeanin.H1.respond writer
      ({ status := status, reason := reason } : H1ResponseHead) body.toUTF8

/-- A handler that records its target and returns without writing a response. -/
def noResponseHandler (log : Log) : H1StreamHandler :=
  fun head _reader _writer => do
    pushLogVm log s!"enter:{head.targetString}"

/-- Record the body boundary observation for the body-bearing control request. -/
def recordBodyObservationBodyOnly (log : Log) (head : H1RequestHead)
    (reader : H1BodyReader) : VM ByteArray := do
  pushLogVm log s!"enter:{head.targetString}"
  let (body, _sizes) ← readBodyAllVm reader
  let drained ← reader.drained
  let left ← reader.leftover
  pushLogVm log s!"body:{textOfBytes body}"
  pushLogVm log s!"drained:{drained}"
  pushLogVm log s!"leftover:{textOfBytes left}"
  pure body

/-! ## Row 1 — keep-alive reuse, maxMessages, and close rules -/

/-- Bounded connection: exactly `cap` messages are served on the connection, the connection
then closes, and a request beyond the cap is not dispatched. -/
def maxMessagesScenario (cap : Nat) : IO Bool := do
  let log ← newLog
  let handler := fixedHandler log 200 "OK" "keepalive-body"
  let config : H1Config :=
    { limits := { maxMessages := cap }, stallTimeout := shortStall }
  let (served, result) ← withH1Route config handler fun port => do
    let c ← clientConnect port
    let mut responses : Array (RawHead × ByteArray) := #[]
    for i in [0:cap] do
      let target := s!"/mm/{i}"
      clientSend c (requestBytes "GET" target "HTTP/1.1" ["Host: 127.0.0.1"])
      let (_rawHead, head, body, _rawBody) ← clientReadResponse c
      responses := responses.push (head, body)
    let extra := requestBytes "GET" "/mm/extra" "HTTP/1.1" ["Host: 127.0.0.1"]
    try clientSend c extra catch _ => pure ()
    let trailing ← clientReadAll c
    pure (responses, trailing)
  let label := s!"maxmessages-{cap}"
  let routeOk ← checkRouteOk s!"{label}: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure s!"{label}: the check client completes" detail
      pure false
  | .ok (responses, trailing) => do
      let countOk ← checkEq
        s!"{label}: the bounded connection serves exactly {cap} message(s)"
        cap responses.size
      let trailOk ← checkEqBytes
        s!"{label}: the connection closes after the allowed message count"
        ByteArray.empty trailing
      let mut boundOk := true
      for i in [0:cap] do
        match responses[i]? with
        | some (head, body) =>
            let statusOk ← checkEq s!"{label}: response {i} status is 200" 200 head.code
            let bodyOk ← checkEqBytes s!"{label}: response {i} body is bound" "keepalive-body".toUTF8 body
            boundOk := statusOk && bodyOk && boundOk
        | none => boundOk := false
      let logEntries ← log.get
      let expected := (List.range cap).map fun i => s!"enter:/mm/{i}"
      let logOk ← checkThat
        s!"{label}: the handler ran exactly the allowed messages and not the extra request"
        s!"expected {expected}, got {logEntries.toList}"
        (logEntries.toList == expected)
      pure (routeOk && countOk && trailOk && boundOk && logOk)

/-- HTTP/1.1 with `Connection: close` closes after one response. -/
def connectionCloseHeaderScenario : IO Bool := do
  let log ← newLog
  let handler := fixedHandler log 200 "OK" "closed-after"
  let request := requestBytes "GET" "/close" "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "connection-close: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "connection-close: the check client completes" detail
      pure false
  | .ok ex => do
      let statusOk ← checkEq "connection-close: response status is 200" 200 ex.head.code
      let bodyOk ← checkEqBytes "connection-close: response body is bound" "closed-after".toUTF8 ex.body
      let trailOk ← checkEqBytes "connection-close: the connection closes after the response"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat "connection-close: the handler ran once for the request"
        s!"got {entries.toList}" (entries.toList == ["enter:/close"])
      pure (routeOk && statusOk && bodyOk && trailOk && logOk)

/-- HTTP/1.1 persistent default: two requests reuse one connection without a close header. -/
def http11PersistentScenario : IO Bool := do
  let log ← newLog
  let handler := fixedHandler log 200 "OK" "persistent-body"
  let (served, result) ← withH1Route defaultConfig handler fun port => do
    let c ← clientConnect port
    let mut responses : Array (RawHead × ByteArray) := #[]
    for target in ["/p1", "/p2"] do
      clientSend c (requestBytes "GET" target "HTTP/1.1" ["Host: 127.0.0.1"])
      let (_rawHead, head, body, _rawBody) ← clientReadResponse c
      responses := responses.push (head, body)
    clientShutdown c
    let trailing ← clientReadAll c
    pure (responses, trailing)
  let routeOk ← checkRouteOk "http11-persistent: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "http11-persistent: the check client completes" detail
      pure false
  | .ok (responses, trailing) => do
      let countOk ← checkEq "http11-persistent: two responses are served on one connection"
        2 responses.size
      let trailOk ← checkEqBytes "http11-persistent: no bytes follow after the client closes"
        ByteArray.empty trailing
      let mut boundOk := true
      for i in [0:2] do
        match responses[i]? with
        | some (head, body) =>
            let statusOk ← checkEq s!"http11-persistent: response {i} status is 200" 200 head.code
            let bodyOk ← checkEqBytes s!"http11-persistent: response {i} body is bound"
              "persistent-body".toUTF8 body
            boundOk := statusOk && bodyOk && boundOk
        | none => boundOk := false
      let entries ← log.get
      let logOk ← checkThat "http11-persistent: both requests reached the handler on one connection"
        s!"got {entries.toList}" (entries.toList == ["enter:/p1", "enter:/p2"])
      pure (routeOk && countOk && trailOk && boundOk && logOk)

/-- HTTP/1.0 defaults to close: one response then the connection closes. -/
def http10DefaultCloseScenario : IO Bool := do
  let log ← newLog
  let handler := fixedHandler log 200 "OK" "v10-close"
  let request := requestBytes "GET" "/v10" "HTTP/1.0" ["Host: 127.0.0.1"]
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "http10-default-close: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "http10-default-close: the check client completes" detail
      pure false
  | .ok ex => do
      let statusOk ← checkEq "http10-default-close: response status is 200" 200 ex.head.code
      let bodyOk ← checkEqBytes "http10-default-close: response body is bound"
        "v10-close".toUTF8 ex.body
      let trailOk ← checkEqBytes "http10-default-close: the connection closes with no extra bytes"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat "http10-default-close: the handler ran once"
        s!"got {entries.toList}" (entries.toList == ["enter:/v10"])
      pure (routeOk && statusOk && bodyOk && trailOk && logOk)

/-- HTTP/1.0 with `Connection: keep-alive` reuses the connection for a second response. -/
def http10KeepAliveScenario : IO Bool := do
  let log ← newLog
  let handler := fixedHandler log 200 "OK" "v10-keepalive"
  let (served, result) ← withH1Route defaultConfig handler fun port => do
    let c ← clientConnect port
    let mut responses : Array (RawHead × ByteArray) := #[]
    for target in ["/ka1", "/ka2"] do
      clientSend c (requestBytes "GET" target "HTTP/1.0"
        ["Host: 127.0.0.1", "Connection: keep-alive"])
      let (_rawHead, head, body, _rawBody) ← clientReadResponse c
      responses := responses.push (head, body)
    clientShutdown c
    let trailing ← clientReadAll c
    pure (responses, trailing)
  let routeOk ← checkRouteOk "http10-keep-alive: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "http10-keep-alive: the check client completes" detail
      pure false
  | .ok (responses, trailing) => do
      let countOk ← checkEq
        "http10-keep-alive: two fixed-length responses are served on one HTTP/1.0 connection"
        2 responses.size
      let trailOk ← checkEqBytes "http10-keep-alive: no bytes follow after the client half-closes"
        ByteArray.empty trailing
      let mut boundOk := true
      for i in [0:2] do
        match responses[i]? with
        | some (head, body) =>
            let statusOk ← checkEq s!"http10-keep-alive: response {i} status is 200"
              200 head.code
            let bodyOk ← checkEqBytes s!"http10-keep-alive: response {i} body is bound"
              "v10-keepalive".toUTF8 body
            boundOk := statusOk && bodyOk && boundOk
        | none => boundOk := false
      let entries ← log.get
      let logOk ← checkThat
        "http10-keep-alive: both HTTP/1.0 keep-alive requests reached the handler on one connection"
        s!"got {entries.toList}" (entries.toList == ["enter:/ka1", "enter:/ka2"])
      pure (routeOk && countOk && trailOk && boundOk && logOk)

/-- A response head carrying `Connection: close` gets the writer's own `Connection: close`
appended in pinned order, with a no-close head control. -/
def responseConnectionCloseHeaderScenario : IO Bool := do
  let request := requestBytes "GET" "/resp-close" "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let withClose : H1StreamHandler := fun _head _reader writer => do
    writer.start
      ({ status := 200, reason := "OK",
         headers := #[("Connection", "close"), ("Content-Length", "3")] } : H1ResponseHead)
    writer.write "abc".toUTF8
    writer.finish
  let withoutClose : H1StreamHandler := fun _head _reader writer => do
    writer.start
      ({ status := 200, reason := "OK",
         headers := #[("Content-Length", "3")] } : H1ResponseHead)
    writer.write "abc".toUTF8
    writer.finish
  let runCase (label : String) (handler : H1StreamHandler) (expected : ByteArray) :
      IO Bool := do
    let (served, result) ← withH1Route defaultConfig handler fun port =>
      exchangeOne port request
    let routeOk ← checkRouteOk s!"{label}: the public H1 route completes normally" served
    match result with
    | .error detail => do
        reportFailure s!"{label}: the check client completes" detail
        pure false
    | .ok ex => do
        let headOk ← checkEqBytes s!"{label}: the raw response head is exactly the pinned head"
          expected ex.rawHead
        let bodyOk ← checkEqBytes s!"{label}: the response body is the written body"
          "abc".toUTF8 ex.body
        let trailOk ← checkEqBytes s!"{label}: no extra bytes follow the response"
          ByteArray.empty ex.trailing
        pure (routeOk && headOk && bodyOk && trailOk)
  let withCloseOk ← runCase "response-connection-close" withClose
    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 3\r\nConnection: close\r\n\r\n".toUTF8
  let controlOk ← runCase "response-no-close-control" withoutClose
    "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n".toUTF8
  pure (withCloseOk && controlOk)

/-- A response head carrying only the response-side `Connection: close` (the request carries no
`Connection: close`) does not stop H1 reuse: two requests on one connection are each served with
the pinned appended close header and bound status/body. -/
def responseOnlyConnectionCloseReuseScenario : IO Bool := do
  let log ← newLog
  let handler : H1StreamHandler := fun head _reader writer => do
    pushLogVm log s!"enter:{head.targetString}"
    writer.start
      ({ status := 200, reason := "OK",
         headers := #[("Connection", "close"), ("Content-Length", "3")] } : H1ResponseHead)
    writer.write "abc".toUTF8
    writer.finish
  let (served, result) ← withH1Route defaultConfig handler fun port => do
    let c ← clientConnect port
    let mut responses : Array (ByteArray × RawHead × ByteArray) := #[]
    for target in ["/resp-only-1", "/resp-only-2"] do
      clientSend c (requestBytes "GET" target "HTTP/1.1" ["Host: 127.0.0.1"])
      let (rawHead, head, body, _rawBody) ← clientReadResponse c
      responses := responses.push (rawHead, head, body)
    clientShutdown c
    let trailing ← clientReadAll c
    pure (responses, trailing)
  let routeOk ← checkRouteOk
    "response-only-close-reuse: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "response-only-close-reuse: the check client completes" detail
      pure false
  | .ok (responses, trailing) => do
      let countOk ← checkEq
        "response-only-close-reuse: two responses are served on one connection"
        2 responses.size
      let trailOk ← checkEqBytes
        "response-only-close-reuse: no bytes follow after the client half-closes"
        ByteArray.empty trailing
      let expectedHead :=
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 3\r\nConnection: close\r\n\r\n".toUTF8
      let mut boundOk := true
      for i in [0:2] do
        match responses[i]? with
        | some (rawHead, head, body) =>
            let statusOk ← checkEq
              s!"response-only-close-reuse: response {i} status is 200" 200 head.code
            let headOk ← checkEqBytes
              s!"response-only-close-reuse: response {i} carries the pinned appended close header"
              expectedHead rawHead
            let bodyOk ← checkEqBytes
              s!"response-only-close-reuse: response {i} body is bound" "abc".toUTF8 body
            boundOk := statusOk && headOk && bodyOk && boundOk
        | none => boundOk := false
      let entries ← log.get
      let logOk ← checkThat
        "response-only-close-reuse: both requests reached the handler on one connection"
        s!"got {entries.toList}"
        (entries.toList == ["enter:/resp-only-1", "enter:/resp-only-2"])
      pure (routeOk && countOk && trailOk && boundOk && logOk)

def row1 : IO Bool := do
  let a ← maxMessagesScenario 3
  let b ← maxMessagesScenario 1
  let c ← connectionCloseHeaderScenario
  let d ← http11PersistentScenario
  let e ← http10DefaultCloseScenario
  let f ← http10KeepAliveScenario
  let g ← responseConnectionCloseHeaderScenario
  let h ← responseOnlyConnectionCloseReuseScenario
  pure (a && b && c && d && e && f && g && h)

/-! ## Row 2 — request body framing and limits -/

/-- `Content-Length` and `Transfer-Encoding` disagreement is dispatched, not refused, and the
chunked body is read. -/
def framingDisagreementScenario : IO Bool := do
  let log ← newLog
  let handler := echoBodyHandler log
  let body := "5\r\nhello\r\n0\r\n\r\n"
  let request := requestBytes "POST" "/disagree" "HTTP/1.1"
    ["Host: 127.0.0.1", "Content-Length: 3", "Transfer-Encoding: chunked",
     "Connection: close"] body
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "framing-disagree: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "framing-disagree: the check client completes" detail
      pure false
  | .ok ex => do
      let statusOk ← checkEq "framing-disagree: the request is dispatched with status 200"
        200 ex.head.code
      let bodyOk ← checkEqBytes "framing-disagree: the chunked body is delivered"
        "hello".toUTF8 ex.body
      let trailOk ← checkEqBytes "framing-disagree: no extra bytes follow the response"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat
        "framing-disagree: the handler read the chunked body rather than the disagreeing length"
        s!"got {entries.toList}"
        (entries.toList == ["enter:/disagree", "body:hello", "drained:true", "leftover:"])
      pure (routeOk && statusOk && bodyOk && trailOk && logOk)

/-- The first valid decimal `Content-Length` field is selected. -/
def contentLengthSelectionScenario : IO Bool := do
  let log ← newLog
  let handler := echoBodyHandler log
  let request := requestBytes "POST" "/cl-select" "HTTP/1.1"
    ["Host: 127.0.0.1", "Content-Length: abc", "Content-Length: 5", "Connection: close"]
    "hello"
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "content-length-select: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "content-length-select: the check client completes" detail
      pure false
  | .ok ex => do
      let statusOk ← checkEq "content-length-select: response status is 200" 200 ex.head.code
      let bodyOk ← checkEqBytes "content-length-select: the selected length frames the body"
        "hello".toUTF8 ex.body
      let trailOk ← checkEqBytes "content-length-select: no extra bytes follow the response"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat "content-length-select: the handler received the five-byte body"
        s!"got {entries.toList}"
        (entries.toList == ["enter:/cl-select", "body:hello", "drained:true", "leftover:"])
      pure (routeOk && statusOk && bodyOk && trailOk && logOk)

/-- Chunk extensions and trailers are consumed without refusal and the body is delivered. -/
def chunkedExtensionsScenario : IO Bool := do
  let log ← newLog
  let handler := echoBodyHandler log
  let wireBody := "5;ext=1\r\nhello\r\n6;foo=\"bar\"\r\n world\r\n0\r\n"
    ++ "X-Trailer: yes\r\nAnother: two\r\n\r\n"
  let request := requestBytes "POST" "/chunked-ext" "HTTP/1.1"
    ["Host: 127.0.0.1", "Transfer-Encoding: chunked", "Connection: close"] wireBody
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "chunked-extensions: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "chunked-extensions: the check client completes" detail
      pure false
  | .ok ex => do
      let statusOk ← checkEq "chunked-extensions: response status is 200" 200 ex.head.code
      let bodyOk ← checkEqBytes "chunked-extensions: extensions and trailers are consumed and the body delivered"
        "hello world".toUTF8 ex.body
      let trailOk ← checkEqBytes "chunked-extensions: no extra bytes follow the response"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat "chunked-extensions: the handler read the body and drained it"
        s!"got {entries.toList}"
        (entries.toList ==
          ["enter:/chunked-ext", "body:hello world", "drained:true", "leftover:"])
      pure (routeOk && statusOk && bodyOk && trailOk && logOk)

/-- Chunk trailers have no `maxHeaders` count limit: with `maxHeaders := 3` and a 3-field request
head, a chunked body carrying five well-formed trailer lines is consumed with the body delivered
and drained. -/
def trailersBeyondMaxHeadersScenario : IO Bool := do
  let log ← newLog
  let handler := echoBodyHandler log
  let config : H1Config :=
    { limits := { maxHeaders := 3 }, stallTimeout := shortStall }
  let wireBody := "5\r\nhello\r\n0\r\n"
    ++ "T1: one\r\nT2: two\r\nT3: three\r\nT4: four\r\nT5: five\r\n\r\n"
  let request := requestBytes "POST" "/trailers-over" "HTTP/1.1"
    ["Host: 127.0.0.1", "Transfer-Encoding: chunked", "Connection: close"] wireBody
  let (served, result) ← withH1Route config handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk
    "trailers-over-maxheaders: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "trailers-over-maxheaders: the check client completes" detail
      pure false
  | .ok ex => do
      let statusOk ← checkEq "trailers-over-maxheaders: response status is 200" 200 ex.head.code
      let bodyOk ← checkEqBytes
        "trailers-over-maxheaders: five trailers beyond maxHeaders are consumed and the body delivered"
        "hello".toUTF8 ex.body
      let trailOk ← checkEqBytes
        "trailers-over-maxheaders: no extra bytes follow the response"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat
        "trailers-over-maxheaders: the handler read the body and drained it with empty leftover"
        s!"got {entries.toList}"
        (entries.toList ==
          ["enter:/trailers-over", "body:hello", "drained:true", "leftover:"])
      pure (routeOk && statusOk && bodyOk && trailOk && logOk)

/-- Chunk trailers are consumed without validation: a colon-less malformed trailer line is
consumed with the body delivered and drained. -/
def malformedTrailerScenario : IO Bool := do
  let log ← newLog
  let handler := echoBodyHandler log
  let wireBody := "5\r\nhello\r\n0\r\nMalformedTrailerNoColon\r\n\r\n"
  let request := requestBytes "POST" "/malformed-trailer" "HTTP/1.1"
    ["Host: 127.0.0.1", "Transfer-Encoding: chunked", "Connection: close"] wireBody
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk
    "malformed-trailer: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "malformed-trailer: the check client completes" detail
      pure false
  | .ok ex => do
      let statusOk ← checkEq "malformed-trailer: response status is 200" 200 ex.head.code
      let bodyOk ← checkEqBytes
        "malformed-trailer: the colon-less trailer is consumed and the body delivered"
        "hello".toUTF8 ex.body
      let trailOk ← checkEqBytes
        "malformed-trailer: no extra bytes follow the response"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat
        "malformed-trailer: the handler read the body and drained it with empty leftover"
        s!"got {entries.toList}"
        (entries.toList ==
          ["enter:/malformed-trailer", "body:hello", "drained:true", "leftover:"])
      pure (routeOk && statusOk && bodyOk && trailOk && logOk)

/-- A fixed declared `Content-Length` over `maxBody` is refused with 413 before the handler. -/
def fixedOverMaxBodyScenario : IO Bool := do
  let log ← newLog
  let handler := echoBodyHandler log
  let config : H1Config :=
    { limits := { maxBody := 4 }, stallTimeout := shortStall }
  let request := requestBytes "POST" "/fixed-over" "HTTP/1.1"
    ["Host: 127.0.0.1", "Content-Length: 5", "Connection: close"] "hello"
  let (served, result) ← withH1Route config handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "fixed-over-maxbody: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "fixed-over-maxbody: the check client completes" detail
      pure false
  | .ok ex => do
      let headOk ← checkEqBytes "fixed-over-maxbody: the refusal head is the 413 empty response"
        "HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\n\r\n".toUTF8 ex.rawHead
      let bodyOk ← checkEqBytes "fixed-over-maxbody: the 413 response carries no body"
        ByteArray.empty ex.body
      let trailOk ← checkEqBytes "fixed-over-maxbody: the connection closes after the 413"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat "fixed-over-maxbody: the handler did not run before the 413 refusal"
        s!"got {entries.toList}" entries.isEmpty
      pure (routeOk && headOk && bodyOk && trailOk && logOk)

/-- A chunked body crossing `maxBody` raises the body-limit error and is answered 413 when no
response started. -/
def chunkedOverMaxBodyScenario : IO Bool := do
  let log ← newLog
  let handler : H1StreamHandler := fun head reader writer => do
    pushLogVm log s!"enter:{head.targetString}"
    let (body, _sizes) ← readBodyAllVm reader
    HttpServerLeanin.H1.respond writer
      ({ status := 200, reason := "OK" } : H1ResponseHead) body
  let config : H1Config :=
    { limits := { maxBody := 4 }, stallTimeout := shortStall }
  let wireBody := "3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n"
  let request := requestBytes "POST" "/chunked-over" "HTTP/1.1"
    ["Host: 127.0.0.1", "Transfer-Encoding: chunked", "Connection: close"] wireBody
  let (served, result) ← withH1Route config handler fun port => exchangeOne port request
  let routeOk ← checkRouteError "chunked-over-maxbody: the route reports the body-limit error"
    HttpServerLeanin.H1.bodyTooLarge served
  match result with
  | .error detail => do
      reportFailure "chunked-over-maxbody: the check client completes" detail
      pure false
  | .ok ex => do
      let headOk ← checkEqBytes "chunked-over-maxbody: the body-limit response is the 413 empty response"
        "HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\n\r\n".toUTF8 ex.rawHead
      let bodyOk ← checkEqBytes "chunked-over-maxbody: the 413 response carries no body"
        ByteArray.empty ex.body
      let trailOk ← checkEqBytes "chunked-over-maxbody: the connection closes after the 413"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat "chunked-over-maxbody: the handler was dispatched and began reading"
        s!"got {entries.toList}" (entries.toList == ["enter:/chunked-over"])
      pure (routeOk && headOk && bodyOk && trailOk && logOk)

/-- Exactly `maxBody` is accepted. -/
def exactMaxBodyScenario : IO Bool := do
  let log ← newLog
  let handler := echoBodyHandler log
  let config : H1Config :=
    { limits := { maxBody := 4 }, stallTimeout := shortStall }
  let request := requestBytes "POST" "/exact" "HTTP/1.1"
    ["Host: 127.0.0.1", "Content-Length: 4", "Connection: close"] "abcd"
  let (served, result) ← withH1Route config handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "exact-maxbody: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "exact-maxbody: the check client completes" detail
      pure false
  | .ok ex => do
      let statusOk ← checkEq "exact-maxbody: response status is 200" 200 ex.head.code
      let bodyOk ← checkEqBytes "exact-maxbody: the exact-limit body is accepted"
        "abcd".toUTF8 ex.body
      let trailOk ← checkEqBytes "exact-maxbody: no extra bytes follow the response"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat "exact-maxbody: the handler read the exact-limit body"
        s!"got {entries.toList}"
        (entries.toList == ["enter:/exact", "body:abcd", "drained:true", "leftover:"])
      pure (routeOk && statusOk && bodyOk && trailOk && logOk)

def row2 : IO Bool := do
  let a ← framingDisagreementScenario
  let b ← contentLengthSelectionScenario
  let c ← chunkedExtensionsScenario
  let d ← trailersBeyondMaxHeadersScenario
  let e ← malformedTrailerScenario
  let f ← fixedOverMaxBodyScenario
  let g ← chunkedOverMaxBodyScenario
  let h ← exactMaxBodyScenario
  pure (a && b && c && d && e && f && g && h)

/-! ## Row 3 — header field-line bound and no head-byte cap -/

def maxHeadersScenario (label : String) (config : H1Config) (request : ByteArray)
    (expectedWire : ByteArray) : IO Bool := do
  let log ← newLog
  let handler := fixedHandler log 200 "OK" "unreachable"
  let (served, result) ← withH1Route config handler fun port => exchangeToEnd port request
  let routeOk ← checkRouteOk s!"{label}: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure s!"{label}: the check client completes" detail
      pure false
  | .ok wire => do
      let wireOk ← checkEqBytes s!"{label}: the refusal wire head and close are exact"
        expectedWire wire
      let entries ← log.get
      let logOk ← checkThat s!"{label}: the handler did not run for the refused head"
        s!"got {entries.toList}" entries.isEmpty
      pure (routeOk && wireOk && logOk)

def maxHeadersOverLimitScenario : IO Bool := do
  let config : H1Config :=
    { limits := { maxHeaders := 3 }, stallTimeout := shortStall }
  let request := requestBytes "GET" "/headers-over" "HTTP/1.1"
    ["Host: 127.0.0.1", "X-One: 1", "X-Two: 2", "X-Three: 3"]
  let expected :=
    "HTTP/1.1 431 Request Header Fields Too Large\r\nConnection: close\r\nContent-Length: 0\r\n\r\n".toUTF8
  maxHeadersScenario "maxheaders-over" config request expected

def maxHeadersAtLimitControl : IO Bool := do
  let log ← newLog
  let handler := fixedHandler log 200 "OK" "accepted-at-limit"
  let config : H1Config :=
    { limits := { maxHeaders := 3 }, stallTimeout := shortStall }
  let request := requestBytes "GET" "/headers-at" "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close", "X-One: 1"]
  let (served, result) ← withH1Route config handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "maxheaders-at-limit: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "maxheaders-at-limit: the check client completes" detail
      pure false
  | .ok ex => do
      let statusOk ← checkEq "maxheaders-at-limit: three field lines are accepted"
        200 ex.head.code
      let bodyOk ← checkEqBytes "maxheaders-at-limit: the response body is bound"
        "accepted-at-limit".toUTF8 ex.body
      let entries ← log.get
      let logOk ← checkThat "maxheaders-at-limit: the handler ran once"
        s!"got {entries.toList}" (entries.toList == ["enter:/headers-at"])
      pure (routeOk && statusOk && bodyOk && logOk)

def longHeadBytesScenario : IO Bool := do
  let log ← newLog
  let handler := fixedHandler log 200 "OK" "accepted-long-head"
  let longValue := String.ofList (List.replicate 32768 'a')
  let request := requestBytes "GET" "/long-head" "HTTP/1.1"
    ["Host: 127.0.0.1", "X-Long: " ++ longValue, "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "long-head: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "long-head: the check client completes" detail
      pure false
  | .ok ex => do
      let statusOk ← checkEq "long-head: a head with long bytes and few fields is accepted"
        200 ex.head.code
      let bodyOk ← checkEqBytes "long-head: the response body is bound"
        "accepted-long-head".toUTF8 ex.body
      let trailOk ← checkEqBytes "long-head: no extra bytes follow the response"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat "long-head: the handler ran once"
        s!"got {entries.toList}" (entries.toList == ["enter:/long-head"])
      pure (routeOk && statusOk && bodyOk && trailOk && logOk)

def row3 : IO Bool := do
  let a ← maxHeadersOverLimitScenario
  let b ← maxHeadersAtLimitControl
  let c ← longHeadBytesScenario
  pure (a && b && c)

/-! ## Row 4 — Expect: 100-continue automatic and application policies -/

def automaticContinueScenario : IO Bool := do
  let log ← newLog
  let handler := echoBodyHandler log
  let headOnly := requestBytes "POST" "/auto" "HTTP/1.1"
    ["Host: 127.0.0.1", "Expect: 100-continue", "Content-Length: 5",
     "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port => do
    let c ← clientConnect port
    clientSend c headOnly
    let (interimRaw, interimHead) ← clientReadHead c
    clientSend c "hello".toUTF8
    let (finalRawHead, finalHead, finalBody, _finalRawBody) ← clientReadResponse c
    let trailing ← clientReadAll c
    pure (interimRaw, interimHead, finalRawHead, finalHead, finalBody, trailing)
  let routeOk ← checkRouteOk "continue-automatic: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "continue-automatic: the check client completes" detail
      pure false
  | .ok (interimRaw, interimHead, _finalRawHead, finalHead, finalBody, trailing) => do
      let interimOk ← checkEqBytes
        "continue-automatic: the driver writes the exact interim 100 before the body is sent"
        HttpServerLeanin.H1.continueBytes interimRaw
      let interimCode ← checkEq
        "continue-automatic: the interim head parses as status 100" 100 interimHead.code
      let finalOk ← checkEq
        "continue-automatic: the final response status is 200" 200 finalHead.code
      let bodyOk ← checkEqBytes
        "continue-automatic: the final response body is the body sent after the interim"
        "hello".toUTF8 finalBody
      let trailOk ← checkEqBytes
        "continue-automatic: no extra bytes follow the final response"
        ByteArray.empty trailing
      let entries ← log.get
      let logOk ← checkThat
        "continue-automatic: the handler ran once and read the body after the interim"
        s!"got {entries.toList}"
        (entries.toList == ["enter:/auto", "body:hello", "drained:true", "leftover:"])
      pure (routeOk && interimOk && interimCode && finalOk && bodyOk && trailOk && logOk)

/-- Application continue policy: no driver 100; the handler's writer sends the sole interim. -/
def applicationContinueScenario (label : String) (config : H1Config) : IO Bool := do
  let log ← newLog
  let handler : H1StreamHandler := fun head reader writer => do
    pushLogVm log s!"enter:{head.targetString}"
    writer.sendContinue
    pushLogVm log "continue-sent"
    let (body, _sizes) ← readBodyAllVm reader
    let drained ← reader.drained
    let left ← reader.leftover
    pushLogVm log s!"body:{textOfBytes body}"
    pushLogVm log s!"drained:{drained}"
    pushLogVm log s!"leftover:{textOfBytes left}"
    HttpServerLeanin.H1.respond writer
      ({ status := 200, reason := "OK" } : H1ResponseHead) body
  let headOnly := requestBytes "POST" "/app" "HTTP/1.1"
    ["Host: 127.0.0.1", "Expect: 100-continue", "Content-Length: 5",
     "Connection: close"]
  let (served, result) ← withH1Route config handler fun port => do
    let c ← clientConnect port
    clientSend c headOnly
    let (interimRaw, interimHead) ← clientReadHead c
    clientSend c "hello".toUTF8
    let (finalRawHead, finalHead, finalBody, _finalRawBody) ← clientReadResponse c
    let trailing ← clientReadAll c
    pure (interimRaw, interimHead, finalRawHead, finalHead, finalBody, trailing)
  let routeOk ← checkRouteOk s!"{label}: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure s!"{label}: the check client completes" detail
      pure false
  | .ok (interimRaw, interimHead, _finalRawHead, finalHead, finalBody, trailing) => do
      let interimOk ← checkEqBytes
        s!"{label}: the handler's writer sent the exact sole interim 100"
        HttpServerLeanin.H1.continueBytes interimRaw
      let interimCode ← checkEq s!"{label}: the interim head parses as status 100"
        100 interimHead.code
      let finalOk ← checkEq s!"{label}: the next head is the final 200 response, not a driver interim"
        200 finalHead.code
      let bodyOk ← checkEqBytes s!"{label}: the final body is the body sent after the interim"
        "hello".toUTF8 finalBody
      let trailOk ← checkEqBytes s!"{label}: no extra bytes follow the final response"
        ByteArray.empty trailing
      let entries ← log.get
      let logOk ← checkThat s!"{label}: the handler sent continue and then read the body"
        s!"got {entries.toList}"
        (entries.toList ==
          ["enter:/app", "continue-sent", "body:hello", "drained:true", "leftover:"])
      pure (routeOk && interimOk && interimCode && finalOk && bodyOk && trailOk && logOk)

def row4 : IO Bool := do
  let control ← automaticContinueScenario
  let application :=
    { defaultConfig with continuePolicy := .application }
  let a ← applicationContinueScenario "continue-application" application
  let noAuto :=
    { defaultConfig with limits := { autoContinue := false } }
  let b ← applicationContinueScenario "continue-auto-false" noAuto
  pure (control && a && b)

/-! ## Row 5 — streamed request/response bodies and status/body policy -/

def streamedRequestBodyScenario : IO Bool := do
  let log ← newLog
  let sizesRef ← IO.mkRef (#[] : Array Nat)
  let handler : H1StreamHandler := fun head reader writer => do
    pushLogVm log s!"enter:{head.targetString}"
    let mut body := ByteArray.empty
    let mut sizes : Array Nat := #[]
    let mut reading := true
    while reading do
      match ← reader.recv 65536 with
      | some piece =>
          body := body ++ piece
          sizes := sizes.push piece.size
      | none => reading := false
    let drained ← reader.drained
    let left ← reader.leftover
    monadLift (sizesRef.set sizes : IO Unit)
    pushLogVm log s!"body:{textOfBytes body}"
    pushLogVm log s!"drained:{drained}"
    pushLogVm log s!"leftover:{textOfBytes left}"
    HttpServerLeanin.H1.respond writer
      ({ status := 200, reason := "OK" } : H1ResponseHead) body
  let head := requestBytes "POST" "/stream-body" "HTTP/1.1"
    ["Host: 127.0.0.1", "Content-Length: 13", "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port => do
    let c ← clientConnect port
    clientSend c head
    clientSend c "stream".toUTF8
    clientSend c "ed-body".toUTF8
    let (rawHead, rhead, body, rawBody) ← clientReadResponse c
    let trailing ← clientReadAll c
    pure (rawHead, rhead, body, rawBody, trailing)
  let routeOk ← checkRouteOk "streamed-request: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "streamed-request: the check client completes" detail
      pure false
  | .ok (_rawHead, rhead, body, _rawBody, trailing) => do
      let statusOk ← checkEq "streamed-request: response status is 200" 200 rhead.code
      let bodyOk ← checkEqBytes "streamed-request: the echoed response body is the streamed body"
        "streamed-body".toUTF8 body
      let trailOk ← checkEqBytes "streamed-request: no extra bytes follow the response"
        ByteArray.empty trailing
      let sizes ← sizesRef.get
      let sizesOk ← checkThat
        "streamed-request: the handler received at least one body piece and the pieces sum to the body"
        s!"pieces {sizes.toList} do not sum to 13"
        (!sizes.isEmpty && sizes.all (fun n => n != 0) && sizes.foldl (· + ·) 0 == 13)
      let entries ← log.get
      let logOk ← checkThat "streamed-request: the handler read the whole streamed body"
        s!"got {entries.toList}"
        (entries.toList ==
          ["enter:/stream-body", "body:streamed-body", "drained:true", "leftover:"])
      pure (routeOk && statusOk && bodyOk && trailOk && sizesOk && logOk)

def pipelinedLeftoverScenario : IO Bool := do
  let log ← newLog
  let secondRequest := requestBytes "GET" "/next" "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let secondText := textOfBytes secondRequest
  let handler : H1StreamHandler := fun head reader writer => do
    pushLogVm log s!"enter:{head.targetString}"
    if head.targetString == "/pipeline-body" then
      let (body, _sizes) ← readBodyAllVm reader
      let drained ← reader.drained
      let left ← reader.leftover
      pushLogVm log s!"body:{textOfBytes body}"
      pushLogVm log s!"drained:{drained}"
      pushLogVm log s!"leftover:{textOfBytes left}"
      HttpServerLeanin.H1.respond writer
        ({ status := 200, reason := "OK" } : H1ResponseHead) body
    else
      HttpServerLeanin.H1.respond writer
        ({ status := 200, reason := "OK" } : H1ResponseHead)
        (("ok:" ++ head.targetString).toUTF8)
  let firstHead := requestBytes "POST" "/pipeline-body" "HTTP/1.1"
    ["Host: 127.0.0.1", "Content-Length: 5"]
  let combined := firstHead ++ "hello".toUTF8 ++ secondRequest
  let (served, result) ← withH1Route defaultConfig handler fun port => do
    let c ← clientConnect port
    clientSend c combined
    let (r1Head, r1, b1, _rb1) ← clientReadResponse c
    let (r2Head, r2, b2, _rb2) ← clientReadResponse c
    let trailing ← clientReadAll c
    pure (r1, b1, r2, b2, trailing)
  let routeOk ← checkRouteOk "pipelined-leftover: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "pipelined-leftover: the check client completes" detail
      pure false
  | .ok (r1, b1, r2, b2, trailing) => do
      let s1Ok ← checkEq "pipelined-leftover: the first response status is 200" 200 r1.code
      let b1Ok ← checkEqBytes "pipelined-leftover: the first response body is the request body"
        "hello".toUTF8 b1
      let s2Ok ← checkEq "pipelined-leftover: the second response status is 200" 200 r2.code
      let b2Ok ← checkEqBytes "pipelined-leftover: the second response is bound to the pipelined request"
        "ok:/next".toUTF8 b2
      let trailOk ← checkEqBytes "pipelined-leftover: no extra bytes follow the two responses"
        ByteArray.empty trailing
      let entries ← log.get
      let logOk ← checkThat
        "pipelined-leftover: the leftover bytes were handed back as the next request"
        s!"got {entries.toList}"
        (entries.toList ==
          ["enter:/pipeline-body", "body:hello", "drained:true",
           "leftover:" ++ secondText, "enter:/next"])
      pure (routeOk && s1Ok && b1Ok && s2Ok && b2Ok && trailOk && logOk)

def chunkedResponseScenario : IO Bool := do
  let log ← newLog
  let handler : H1StreamHandler := fun head _reader writer => do
    pushLogVm log s!"enter:{head.targetString}"
    writer.start ({ status := 200, reason := "OK" } : H1ResponseHead)
    writer.write "abc".toUTF8
    writer.write "def".toUTF8
    writer.finish
  let request := requestBytes "GET" "/chunked-resp" "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "chunked-response: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "chunked-response: the check client completes" detail
      pure false
  | .ok ex => do
      let headOk ← checkEqBytes "chunked-response: the HTTP/1.1 head declares chunked framing"
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".toUTF8 ex.rawHead
      let rawOk ← checkEqBytes "chunked-response: the body is written with chunk framing"
        "3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n".toUTF8 ex.rawBody
      let bodyOk ← checkEqBytes "chunked-response: the decoded body is the concatenated writes"
        "abcdef".toUTF8 ex.body
      let trailOk ← checkEqBytes "chunked-response: no extra bytes follow the response"
        ByteArray.empty ex.trailing
      pure (routeOk && headOk && rawOk && bodyOk && trailOk)

def fixedContentLengthResponseScenario : IO Bool := do
  let handler : H1StreamHandler := fun _head _reader writer => do
    writer.start
      ({ status := 200, reason := "OK", headers := #[("Content-Length", "6")] } : H1ResponseHead)
    writer.write "abcdef".toUTF8
    writer.finish
  let request := requestBytes "GET" "/fixed-resp" "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "fixed-content-length: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "fixed-content-length: the check client completes" detail
      pure false
  | .ok ex => do
      let headOk ← checkEqBytes "fixed-content-length: the head keeps its declared Content-Length"
        "HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\n".toUTF8 ex.rawHead
      let rawOk ← checkEqBytes "fixed-content-length: the body is written without chunk framing"
        "abcdef".toUTF8 ex.rawBody
      let bodyOk ← checkEqBytes "fixed-content-length: the body bytes are the written bytes"
        "abcdef".toUTF8 ex.body
      let trailOk ← checkEqBytes "fixed-content-length: no extra bytes follow the response"
        ByteArray.empty ex.trailing
      pure (routeOk && headOk && rawOk && bodyOk && trailOk)

def headBodySuppressionScenario : IO Bool := do
  let log ← newLog
  let handler := fixedHandler log 200 "OK" "abcdef"
  let request := requestBytes "HEAD" "/head" "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port =>
    exchangeOne port request true
  let routeOk ← checkRouteOk "head-suppression: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "head-suppression: the check client completes" detail
      pure false
  | .ok ex => do
      let headOk ← checkEqBytes "head-suppression: the HEAD response head is framed with Content-Length"
        "HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\n".toUTF8 ex.rawHead
      let bodyOk ← checkEqBytes "head-suppression: the response body is suppressed on the wire"
        ByteArray.empty ex.rawBody
      let trailOk ← checkEqBytes "head-suppression: no body bytes follow the HEAD head"
        ByteArray.empty ex.trailing
      pure (routeOk && headOk && bodyOk && trailOk)

def forbiddenStatusScenario (label : String) (target reason : String) : IO Bool := do
  let log ← newLog
  let handler : H1StreamHandler := fun head _reader writer => do
    pushLogVm log s!"enter:{head.targetString}"
    if head.targetString == "/204" then
      HttpServerLeanin.H1.respond writer
        ({ status := 204, reason := "No Content" } : H1ResponseHead) "denied-204".toUTF8
    else
      HttpServerLeanin.H1.respond writer
        ({ status := 304, reason := "Not Modified" } : H1ResponseHead) "denied-304".toUTF8
  let request := requestBytes "GET" target "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk s!"{label}: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure s!"{label}: the check client completes" detail
      pure false
  | .ok ex => do
      let statusOk ← checkEqString s!"{label}: the response reason phrase is bound" reason ex.head.reason
      let bodyOk ← checkEqBytes s!"{label}: the response body is suppressed"
        ByteArray.empty ex.rawBody
      let trailOk ← checkEqBytes s!"{label}: no body bytes follow the forbidden-status head"
        ByteArray.empty ex.trailing
      pure (routeOk && statusOk && bodyOk && trailOk)

def status205And200Scenario : IO Bool := do
  let log ← newLog
  let handler : H1StreamHandler := fun head _reader writer => do
    pushLogVm log s!"enter:{head.targetString}"
    if head.targetString == "/205" then
      writer.start ({ status := 205, reason := "Reset Content" } : H1ResponseHead)
    else
      writer.start ({ status := 200, reason := "OK" } : H1ResponseHead)
    writer.write "streamedbody".toUTF8
    writer.finish
  let runStatus (label reason target : String) (expectedStatus : Nat) : IO Bool := do
    let request := requestBytes "GET" target "HTTP/1.1"
      ["Host: 127.0.0.1", "Connection: close"]
    let (served, result) ← withH1Route defaultConfig handler fun port =>
      exchangeOne port request
    let routeOk ← checkRouteOk s!"{label}: the public H1 route completes normally" served
    match result with
    | .error detail => do
        reportFailure s!"{label}: the check client completes" detail
        pure false
    | .ok ex => do
        let statusOk ← checkEq s!"{label}: response status is {expectedStatus}"
          expectedStatus ex.head.code
        let reasonOk ← checkEqString s!"{label}: the response reason is bound" reason ex.head.reason
        let rawOk ← checkEqBytes s!"{label}: the streaming body is chunk-framed"
          "c\r\nstreamedbody\r\n0\r\n\r\n".toUTF8 ex.rawBody
        let bodyOk ← checkEqBytes s!"{label}: the streaming body is delivered"
          "streamedbody".toUTF8 ex.body
        let trailOk ← checkEqBytes s!"{label}: no extra bytes follow the response"
          ByteArray.empty ex.trailing
        pure (routeOk && statusOk && reasonOk && rawOk && bodyOk && trailOk)
  let streamed205 ← runStatus "status-205-stream" "Reset Content" "/205" 205
  let control200 ← runStatus "status-200-control" "OK" "/200" 200
  pure (streamed205 && control200)

def row5 : IO Bool := do
  let a ← streamedRequestBodyScenario
  let b ← pipelinedLeftoverScenario
  let c ← chunkedResponseScenario
  let d ← fixedContentLengthResponseScenario
  let e ← headBodySuppressionScenario
  let f ← forbiddenStatusScenario "status-204-suppression" "/204" "No Content"
  let g ← forbiddenStatusScenario "status-304-suppression" "/304" "Not Modified"
  let h ← status205And200Scenario
  pure (a && b && c && d && e && f && g && h)

/-! ## Row 6 — refusals and handler failure mapping -/

def refusalScenario (label : String) (config : H1Config) (request : ByteArray)
    (expectedWire : ByteArray) : IO Bool := do
  let log ← newLog
  let handler := fixedHandler log 200 "OK" "unreachable"
  let (served, result) ← withH1Route config handler fun port => exchangeToEnd port request
  let routeOk ← checkRouteOk s!"{label}: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure s!"{label}: the check client completes" detail
      pure false
  | .ok wire => do
      let wireOk ← checkEqBytes s!"{label}: the exact refusal head and close are written"
        expectedWire wire
      let entries ← log.get
      let logOk ← checkThat s!"{label}: the handler did not run"
        s!"got {entries.toList}" entries.isEmpty
      pure (routeOk && wireOk && logOk)

def malformedRequestLineScenario : IO Bool := do
  let expected :=
    "HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n".toUTF8
  refusalScenario "malformed-request-line" defaultConfig
    "BADREQUEST\r\n\r\n".toUTF8 expected

def malformedFieldScenario : IO Bool := do
  let expected :=
    "HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n".toUTF8
  let request :=
    "GET /malformed HTTP/1.1\r\nHost: 127.0.0.1\r\nBadField\r\n\r\n".toUTF8
  refusalScenario "malformed-field" defaultConfig request expected

def overLimitHeadersRefusalScenario : IO Bool := do
  let config : H1Config :=
    { limits := { maxHeaders := 1 }, stallTimeout := shortStall }
  let expected :=
    "HTTP/1.1 431 Request Header Fields Too Large\r\nConnection: close\r\nContent-Length: 0\r\n\r\n".toUTF8
  let request := requestBytes "GET" "/over" "HTTP/1.1"
    ["Host: 127.0.0.1", "X-Extra: 2"]
  refusalScenario "over-limit-headers" config request expected

def handlerNoResponseScenario : IO Bool := do
  let log ← newLog
  let handler := noResponseHandler log
  let request := requestBytes "GET" "/none" "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "handler-no-response: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "handler-no-response: the check client completes" detail
      pure false
  | .ok ex => do
      let headOk ← checkEqBytes "handler-no-response: the driver answers with the 500 empty response"
        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n".toUTF8 ex.rawHead
      let bodyOk ← checkEqBytes "handler-no-response: the 500 response carries no body"
        ByteArray.empty ex.body
      let trailOk ← checkEqBytes "handler-no-response: the connection closes after the 500"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat "handler-no-response: the handler ran once"
        s!"got {entries.toList}" (entries.toList == ["enter:/none"])
      pure (routeOk && headOk && bodyOk && trailOk && logOk)

def handlerRaisesScenario (label : String) (target : String) (expectedError : IO.Error)
    (expectedHead : ByteArray) : IO Bool := do
  let log ← newLog
  let handler : H1StreamHandler := fun head _reader writer => do
    pushLogVm log s!"enter:{head.targetString}"
    if head.targetString == target then
      throw expectedError
    else
      HttpServerLeanin.H1.respond writer
        ({ status := 200, reason := "OK" } : H1ResponseHead) "unexpected".toUTF8
  let request := requestBytes "GET" target "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteError s!"{label}: the route reports the handler error"
    expectedError served
  match result with
  | .error detail => do
      reportFailure s!"{label}: the check client completes" detail
      pure false
  | .ok ex => do
      let headOk ← checkEqBytes s!"{label}: the session answers with the mapped empty status and closes"
        expectedHead ex.rawHead
      let bodyOk ← checkEqBytes s!"{label}: the mapped response carries no body"
        ByteArray.empty ex.body
      let trailOk ← checkEqBytes s!"{label}: the connection closes after the mapped response"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat s!"{label}: the handler ran once"
        s!"got {entries.toList}" (entries.toList == [s!"enter:{target}"])
      pure (routeOk && headOk && bodyOk && trailOk && logOk)

def handlerControlBindingScenario : IO Bool := do
  let log ← newLog
  let handler := fixedHandler log 201 "Created" "made-it"
  let request := requestBytes "GET" "/made" "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "handler-control: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "handler-control: the check client completes" detail
      pure false
  | .ok ex => do
      let statusOk ← checkEq "handler-control: status is the returned 201" 201 ex.head.code
      let reasonOk ← checkEqString "handler-control: reason is the returned Created"
        "Created" ex.head.reason
      let bodyOk ← checkEqBytes "handler-control: body is the returned body"
        "made-it".toUTF8 ex.body
      let trailOk ← checkEqBytes "handler-control: no extra bytes follow the response"
        ByteArray.empty ex.trailing
      pure (routeOk && statusOk && reasonOk && bodyOk && trailOk)

def row6 : IO Bool := do
  let a ← malformedRequestLineScenario
  let b ← malformedFieldScenario
  let c ← overLimitHeadersRefusalScenario
  let d ← handlerNoResponseScenario
  let e ← handlerRaisesScenario "handler-body-too-large" "/too-large"
    HttpServerLeanin.H1.bodyTooLarge
    "HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\n\r\n".toUTF8
  let f ← handlerRaisesScenario "handler-other-error" "/other-error"
    (IO.userError "check-handler-failure")
    "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n".toUTF8
  let g ← handlerControlBindingScenario
  pure (a && b && c && d && e && f && g)

/-! ## Row 7 — public reader/writer operation errors, writer status, head wire -/

def writeBeforeStartScenario : IO Bool := do
  let log ← newLog
  let handler : H1StreamHandler := fun head _reader writer => do
    pushLogVm log s!"enter:{head.targetString}"
    writer.write "boom".toUTF8
  let request := requestBytes "GET" "/write-before" "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteError
    "write-before-start: the route reports the pinned operation error"
    (IO.userError "Http: a response body was written before its head") served
  match result with
  | .error detail => do
      reportFailure "write-before-start: the check client completes" detail
      pure false
  | .ok ex => do
      let headOk ← checkEqBytes
        "write-before-start: with no response started the session writes the 500 empty response"
        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n".toUTF8 ex.rawHead
      let bodyOk ← checkEqBytes "write-before-start: the 500 response carries no body"
        ByteArray.empty ex.body
      let trailOk ← checkEqBytes "write-before-start: the connection closes"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat "write-before-start: the handler entered once"
        s!"got {entries.toList}" (entries.toList == ["enter:/write-before"])
      pure (routeOk && headOk && bodyOk && trailOk && logOk)

def writeAfterFinishScenario : IO Bool := do
  let log ← newLog
  let handler : H1StreamHandler := fun head _reader writer => do
    pushLogVm log s!"enter:{head.targetString}"
    writer.start
      ({ status := 200, reason := "OK", headers := #[("Content-Length", "3")] } : H1ResponseHead)
    writer.write "abc".toUTF8
    writer.finish
    pushLogVm log "finished"
    writer.write "late".toUTF8
  let request := requestBytes "GET" "/write-after" "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteError
    "write-after-finish: the route reports the pinned operation error"
    (IO.userError "Http: a response body was written after finish") served
  match result with
  | .error detail => do
      reportFailure "write-after-finish: the check client completes" detail
      pure false
  | .ok ex => do
      let headOk ← checkEqBytes
        "write-after-finish: the started response head is already on the wire"
        "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n".toUTF8 ex.rawHead
      let rawOk ← checkEqBytes "write-after-finish: the finished body is on the wire"
        "abc".toUTF8 ex.rawBody
      let trailOk ← checkEqBytes
        "write-after-finish: no 500 or extra response follows the started response"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat "write-after-finish: the handler finished before the late write"
        s!"got {entries.toList}"
        (entries.toList == ["enter:/write-after", "finished"])
      pure (routeOk && headOk && rawOk && trailOk && logOk)

def writerStatusScenario (label : String) (target : String) (declared : Bool) : IO Bool := do
  let log ← newLog
  let handler : H1StreamHandler := fun head _reader writer => do
    pushLogVm log s!"enter:{head.targetString}"
    let (started0, finished0, chunked0) ← writer.status
    pushLogVm log s!"status:{started0},{finished0},{chunked0}"
    if declared then
      writer.start
        ({ status := 200, reason := "OK", headers := #[("Content-Length", "3")] } : H1ResponseHead)
    else
      writer.start ({ status := 200, reason := "OK" } : H1ResponseHead)
    let (started1, finished1, chunked1) ← writer.status
    pushLogVm log s!"status:{started1},{finished1},{chunked1}"
    writer.write "abc".toUTF8
    let (started2, finished2, chunked2) ← writer.status
    pushLogVm log s!"status:{started2},{finished2},{chunked2}"
    writer.finish
    let (started3, finished3, chunked3) ← writer.status
    pushLogVm log s!"status:{started3},{finished3},{chunked3}"
    pure ()
  let request := requestBytes "GET" target "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk s!"{label}: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure s!"{label}: the check client completes" detail
      pure false
  | .ok ex => do
      let bodyOk ← checkEqBytes s!"{label}: the response body is the written body"
        "abc".toUTF8 ex.body
      let trailOk ← checkEqBytes s!"{label}: no extra bytes follow the response"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let chunkedFlag := if declared then "false" else "true"
      let expected : List String :=
        [s!"enter:{target}", "status:false,false,false", s!"status:true,false,{chunkedFlag}",
         s!"status:true,false,{chunkedFlag}", s!"status:true,true,{chunkedFlag}"]
      let logOk ← checkThat s!"{label}: writer.status observes started, finished and chunked"
        s!"got {entries.toList}" (entries.toList == expected)
      pure (routeOk && bodyOk && trailOk && logOk)

def responseHeadWireScenario : IO Bool := do
  let handler : H1StreamHandler := fun _head _reader writer => do
    writer.start
      ({ status := 418, reason := "I'm a Teapot",
         headers := #[("X-First", "alpha"), ("X-Second", "beta"),
                      ("Content-Length", "2")] } : H1ResponseHead)
    writer.write "hi".toUTF8
    writer.finish
  let request := requestBytes "GET" "/teapot" "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "response-head-wire: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "response-head-wire: the check client completes" detail
      pure false
  | .ok ex => do
      let wireHead :=
        "HTTP/1.1 418 I'm a Teapot\r\nX-First: alpha\r\nX-Second: beta\r\nContent-Length: 2\r\n\r\n".toUTF8
      let headOk ← checkEqBytes
        "response-head-wire: the reason phrase and fields appear in supplied order on the wire"
        wireHead ex.rawHead
      let reasonOk ← checkEqString
        "response-head-wire: the parsed reason phrase is the supplied phrase"
        "I'm a Teapot" ex.head.reason
      let fieldsOk ← checkThat
        "response-head-wire: the parsed fields preserve order and names"
        s!"got {ex.head.fields.toList}"
        (ex.head.fields.toList ==
          [("X-First", "alpha"), ("X-Second", "beta"), ("Content-Length", "2")])
      let bodyOk ← checkEqBytes "response-head-wire: the body is the written bytes"
        "hi".toUTF8 ex.body
      let trailOk ← checkEqBytes "response-head-wire: no extra bytes follow the response"
        ByteArray.empty ex.trailing
      pure (routeOk && headOk && reasonOk && fieldsOk && bodyOk && trailOk)

/-- Raw head interpolation preserves crafted reason and field values containing CRLF verbatim,
with a normal-head control. -/
def rawHeadInterpolationScenario : IO Bool := do
  let request := requestBytes "GET" "/raw-head" "HTTP/1.1"
    ["Host: 127.0.0.1", "Connection: close"]
  let runCase (label : String) (handler : H1StreamHandler) (expectedHead : ByteArray) :
      IO Bool := do
    let (served, result) ← withH1Route defaultConfig handler fun port =>
      exchangeOne port request
    let routeOk ← checkRouteOk s!"{label}: the public H1 route completes normally" served
    match result with
    | .error detail => do
        reportFailure s!"{label}: the check client completes" detail
        pure false
    | .ok ex => do
        let headOk ← checkEqBytes s!"{label}: the raw head is exactly the pinned head"
          expectedHead ex.rawHead
        let bodyOk ← checkEqBytes s!"{label}: the response body is the written body"
          "hi".toUTF8 ex.body
        let trailOk ← checkEqBytes s!"{label}: no extra bytes follow the response"
          ByteArray.empty ex.trailing
        pure (routeOk && headOk && bodyOk && trailOk)
  let craftedReason : H1StreamHandler := fun _head _reader writer => do
    writer.start
      ({ status := 200, reason := "OK\r\nX-Reason-Injected: yes",
         headers := #[("Content-Length", "2")] } : H1ResponseHead)
    writer.write "hi".toUTF8
    writer.finish
  let craftedField : H1StreamHandler := fun _head _reader writer => do
    writer.start
      ({ status := 200, reason := "OK",
         headers := #[("X-Crafted", "safe\r\nX-Field-Injected: yes"),
                      ("Content-Length", "2")] } : H1ResponseHead)
    writer.write "hi".toUTF8
    writer.finish
  let normalHead : H1StreamHandler := fun _head _reader writer => do
    writer.start
      ({ status := 200, reason := "OK",
         headers := #[("X-Crafted", "normal"), ("Content-Length", "2")] } : H1ResponseHead)
    writer.write "hi".toUTF8
    writer.finish
  let reasonOk ← runCase "raw-head-reason-injection" craftedReason
    "HTTP/1.1 200 OK\r\nX-Reason-Injected: yes\r\nContent-Length: 2\r\n\r\n".toUTF8
  let fieldOk ← runCase "raw-head-field-injection" craftedField
    "HTTP/1.1 200 OK\r\nX-Crafted: safe\r\nX-Field-Injected: yes\r\nContent-Length: 2\r\n\r\n".toUTF8
  let controlOk ← runCase "raw-head-normal-control" normalHead
    "HTTP/1.1 200 OK\r\nX-Crafted: normal\r\nContent-Length: 2\r\n\r\n".toUTF8
  pure (reasonOk && fieldOk && controlOk)

def row7 : IO Bool := do
  let a ← writeBeforeStartScenario
  let b ← writeAfterFinishScenario
  let c ← writerStatusScenario "writer-status-chunked" "/status-chunked" false
  let d ← writerStatusScenario "writer-status-fixed" "/status-fixed" true
  let e ← responseHeadWireScenario
  let f ← rawHeadInterpolationScenario
  pure (a && b && c && d && e && f)

/-! ## Row 8 — bodyless keep-alive fast path with body-bearing control -/

def fastPathHandler (log : Log) : H1StreamHandler :=
  fun head reader writer => do
    if head.targetString == "/body-control" then
      let body ← recordBodyObservationBodyOnly log head reader
      HttpServerLeanin.H1.respond writer
        ({ status := 200, reason := "OK" } : H1ResponseHead)
        (("received:" ++ textOfBytes body).toUTF8)
    else do
      pushLogVm log s!"enter:{head.targetString}"
      HttpServerLeanin.H1.respond writer
        ({ status := 200, reason := "OK" } : H1ResponseHead)
        (("ok:" ++ head.targetString).toUTF8)

def bodylessFastPathScenario : IO Bool := do
  let log ← newLog
  let handler := fastPathHandler log
  let config : H1Config :=
    { limits := { maxMessages := 6 }, stallTimeout := shortStall }
  let (served, result) ← withH1Route config handler fun port => do
    let c ← clientConnect port
    let mut responses : Array (String × RawHead × ByteArray × ByteArray) := #[]
    for i in [0:6] do
      let target := s!"/fast/{i}"
      clientSend c (requestBytes "GET" target "HTTP/1.1" ["Host: 127.0.0.1"])
      let (_rawHead, head, body, rawBody) ← clientReadResponse c
      responses := responses.push (target, head, body, rawBody)
    let extra := requestBytes "GET" "/fast/extra" "HTTP/1.1" ["Host: 127.0.0.1"]
    try clientSend c extra catch _ => pure ()
    let trailing ← clientReadAll c
    pure (responses, trailing)
  let routeOk ← checkRouteOk "bodyless-fast-path: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "bodyless-fast-path: the check client completes" detail
      pure false
  | .ok (responses, trailing) => do
      let countOk ← checkEq "bodyless-fast-path: six keep-alive responses were served"
        6 responses.size
      let trailOk ← checkEqBytes "bodyless-fast-path: the connection closes after the cap"
        ByteArray.empty trailing
      let mut boundOk := true
      let mut first := true
      for (target, head, body, rawBody) in responses do
        let statusOk ← checkEq s!"bodyless-fast-path: response for {target} status is 200"
          200 head.code
        let expectedBody := ("ok:" ++ target).toUTF8
        let bodyOk ← checkEqBytes s!"bodyless-fast-path: response for {target} body is bound"
          expectedBody body
        let framedOk ← checkEqBytes s!"bodyless-fast-path: response for {target} is framed with Content-Length"
          expectedBody rawBody
        boundOk := statusOk && bodyOk && framedOk && boundOk
        first := false
      let entries ← log.get
      let expected := (List.range 6).map fun i => s!"enter:/fast/{i}"
      let logOk ← checkThat "bodyless-fast-path: each repeated bodyless request ran the handler once in order"
        s!"got {entries.toList}" (entries.toList == expected)
      pure (routeOk && countOk && trailOk && boundOk && logOk)

def bodyBearingControlScenario : IO Bool := do
  let log ← newLog
  let handler := fastPathHandler log
  let request := requestBytes "POST" "/body-control" "HTTP/1.1"
    ["Host: 127.0.0.1", "Content-Length: 12", "Connection: close"] "control-body"
  let (served, result) ← withH1Route defaultConfig handler fun port => exchangeOne port request
  let routeOk ← checkRouteOk "body-bearing-control: the public H1 route completes normally" served
  match result with
  | .error detail => do
      reportFailure "body-bearing-control: the check client completes" detail
      pure false
  | .ok ex => do
      let statusOk ← checkEq "body-bearing-control: response status is 200" 200 ex.head.code
      let bodyOk ← checkEqBytes
        "body-bearing-control: the same handler/reader boundary observes the body bytes"
        "received:control-body".toUTF8 ex.body
      let trailOk ← checkEqBytes "body-bearing-control: no extra bytes follow the response"
        ByteArray.empty ex.trailing
      let entries ← log.get
      let logOk ← checkThat "body-bearing-control: the handler read and drained the body"
        s!"got {entries.toList}"
        (entries.toList ==
          ["enter:/body-control", "body:control-body",
           "drained:true", "leftover:"])
      pure (routeOk && statusOk && bodyOk && trailOk && logOk)

def row8 : IO Bool := do
  let a ← bodylessFastPathScenario
  let b ← bodyBearingControlScenario
  pure (a && b)

/-! ## Entry -/

def run : IO UInt32 := do
  let mut ok := true
  ok := (← row1) && ok
  ok := (← row2) && ok
  ok := (← row3) && ok
  ok := (← row4) && ok
  ok := (← row5) && ok
  ok := (← row6) && ok
  ok := (← row7) && ok
  ok := (← row8) && ok
  LeanIn.Runtime.Io.stop
  if ok then do
    IO.println "http-server-leanin H1 compat fast-path contract: all assertions passed"
    pure 0
  else do
    IO.println "http-server-leanin H1 compat fast-path contract: at least one assertion failed"
    pure 1

end H1CompatFastPathContract

def main : IO UInt32 := H1CompatFastPathContract.run
