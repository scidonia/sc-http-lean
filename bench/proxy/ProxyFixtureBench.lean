/-
  Bench-side streaming proxy consumer fixture and four-cell benchmark driver.

  The fixture composes the public `HttpServerLeanin` streaming response-sink routes with the
  public `TransportLeanin.Client` streaming exchange in bench-local application code, against the
  Node loopback SSE upstream `bench/scripts/proxy-upstream.mjs`. It is not a library route, policy
  or configuration surface, and it reads the shared token workload `fixtures/proxy/sse-tokens.json`.

  Each cell is one downstream protocol (`h1` or `h2` streaming-sink route) × one upstream client
  protocol (`h1` or cleartext `h2`). For each cell the driver opens eight downstream streams in
  batches of four concurrent streams, validates the exact streamed token bytes and trailers, and
  prints one keyed fixture row in fixed cell order (`h1_to_h1`, `h1_to_h2`, `h2_to_h1`, `h2_to_h2`),
  followed by one summary row:

    proxy-streaming-bench scenario=proxy-streaming-fixture kind=fixture cell=<cell>
      downstream=<h1|h2> upstream=<h1|h2> streams=8 tokens_per_stream=4 concurrency=4 status=ok
      token_p50_ms=<ms> token_p99_ms=<ms> ttfb_ms=<ms> streams_per_sec=<rate>
      concurrent_streams=4 rss_kb=<kb> source_pulls=<count> client_cpu_s=<s> server_cpu_s=<s>
    proxy-streaming-bench summary scenarios=4 ok=<n> fail=<n>

  Field construction:
    * `token_p50_ms`/`token_p99_ms`: per-token arrival latency from request send to the SSE event
      boundary observed at the downstream client, percentile over all streams' tokens.
    * `ttfb_ms`: median request-send to response-head latency across the cell's streams.
    * `streams_per_sec`: streams divided by the measured cell window wall time.
    * `concurrent_streams`: the fixed batch size of four in-flight streams.
    * `rss_kb`: driver process resident set size (`/proc/self/status` `VmRSS:`) at the end of the
      measured window.
    * `source_pulls`: upstream token data pulls performed by the fixture pumps.
    * `client_cpu_s`: driver process (`/proc/self/stat` utime+stime) CPU over the measured window.
    * `server_cpu_s`: Node upstream child process CPU over the measured window.

  Timings, RSS, CPU and pull counts are measured, never asserted. No real network is used beyond
  loopback. Production Node/hyper comparison rows are not emitted here and never mixed with these
  `kind=fixture` rows.
-/
import Http
import Http.Value
import Http.H1
import Http.H2
import Http.Protocol
import Http.Server
import Http.Session
import Http.Session.Transport
import Http.Wire
import Http.Client.Config
import HttpServerLeanin
import TransportLeanin.Client
import TransportLeanin.Config
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Sync.Mutex
import Lean.Data.Json

open Http
open TransportLeanin.Client

namespace ProxyFixtureBench

/-! ## Shared token workload -/

structure TokenSpec where
  index : Nat
  event : String
  data : String
  sse : String
deriving Repr, BEq

structure TokenWorkload where
  contentType : String
  status : Nat
  headers : Array (String × String)
  trailers : Array (String × String)
  tokens : Array TokenSpec
deriving Repr, BEq

private def parsePairJson (json : Lean.Json) : Except String (String × String) := do
  let arr ← json.getArr?
  match arr[0]?, arr[1]? with
  | some name, some value => pure (← name.getStr?, ← value.getStr?)
  | _, _ => throw "a workload header/trailer pair must be two strings"

def TokenWorkload.ofJsonText (text : String) : Except String TokenWorkload := do
  let json ← Lean.Json.parse text
  let _obj ← json.getObj?
  let status ← json.getObjValAs? Nat "status"
  let contentType ← json.getObjValAs? String "contentType"
  let headersJson ← json.getObjValAs? (Array Lean.Json) "headers"
  let headers ← headersJson.mapM parsePairJson
  let trailersJson ← json.getObjValAs? (Array Lean.Json) "trailers"
  let trailers ← trailersJson.mapM parsePairJson
  let tokensJson ← json.getObjValAs? (Array Lean.Json) "tokens"
  let tokens ← tokensJson.mapM fun tokenJson => do
    let _ ← tokenJson.getObj?
    let index ← tokenJson.getObjValAs? Nat "index"
    let event ← tokenJson.getObjValAs? String "event"
    let data ← tokenJson.getObjValAs? String "data"
    let sse ← tokenJson.getObjValAs? String "sse"
    pure { index := index, event := event, data := data, sse := sse }
  pure { contentType := contentType, status := status, headers := headers,
         trailers := trailers, tokens := tokens }

def TokenWorkload.load (path : String) : IO TokenWorkload := do
  let text ← IO.FS.readFile path
  match TokenWorkload.ofJsonText text with
  | .ok workload => pure workload
  | .error detail => throw (IO.userError s!"the token workload {path} is invalid: {detail}")

/-! ## Async helpers -/

def ioAsync {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

def liftNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

/-! ## Protocol cells -/

inductive DownstreamProtocol where
  | h1
  | h2
deriving Repr, BEq

inductive UpstreamProtocol where
  | h1
  | h2
deriving Repr, BEq

structure Cell where
  downstream : DownstreamProtocol
  upstream : UpstreamProtocol
deriving Repr, BEq

def allCells : Array Cell := #[
  { downstream := .h1, upstream := .h1 },
  { downstream := .h1, upstream := .h2 },
  { downstream := .h2, upstream := .h1 },
  { downstream := .h2, upstream := .h2 }]

def cellLabel (cell : Cell) : String :=
  let downstream := match cell.downstream with | .h1 => "h1" | .h2 => "h2"
  let upstream := match cell.upstream with | .h1 => "h1" | .h2 => "h2"
  s!"{downstream}_to_{upstream}"

abbrev ProxyExecutor := LeanIn.Runtime.Executor 256

/-! ## Header and request mapping helpers -/

def isHopByHop (name : String) : Bool :=
  let lower := name.toLower
  lower == "connection" || lower == "keep-alive" || lower == "proxy-authenticate"
    || lower == "proxy-authorization" || lower == "proxy-connection" || lower == "te"
    || lower == "trailer" || lower == "transfer-encoding" || lower == "upgrade"
    || lower == "content-length" || lower.startsWith "proxy-"

def isRequestHopByHop (name : String) : Bool :=
  isHopByHop name || name.toLower == "host"

def filterResponseHeaders (headers : Array Header) : Array Header :=
  headers.filter fun header => !isHopByHop header.name

def filterRequestHeaders (headers : Array Header) : Array Header :=
  headers.filter fun header => !isRequestHopByHop header.name

def headersOfPairs (pairs : Array (String × String)) : Except String (Array Header) := do
  pairs.mapM fun (name, value) =>
    match Header.of? name value with
    | .ok header => pure header
    | .error error =>
        throw s!"the header field {name}: {value} is invalid: {reprStr error}"

def splitTarget (target : String) : String × Query :=
  match target.splitOn "?" with
  | [path] => (if path.isEmpty then "/" else path, .empty)
  | path :: rest =>
      (if path.isEmpty then "/" else path,
       .raw (String.intercalate "?" rest))
  | [] => ("/", .empty)

def responseHeadOf (response : Http.StreamResponse) : Http.Server.StreamingResponseHead :=
  { version := Http.Version.http11
    status := response.status
    headers := filterResponseHeaders response.headers }

def failureResponse (status : Nat) (detail : String) : Http.Server.Response :=
  { version := Http.Version.http11
    status := { code := status }
    headers := #[]
    body := some (Http.BodySource.ofBytes detail.toUTF8) }

def h2FailureResult (status : Nat) (detail : String) :
    HttpServerLeanin.H2ResponsePlanResult :=
  .finite { head := failureResponse status detail, trailers := #[] }

def mapClientErrorAsync {α : Type}
    (action : LeanIn.Task.Async (Except TransportLeanin.Client.Error α)) :
    LeanIn.Task.Async (Except IO.Error α) :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError error.toString)) ctx') ctx⟩

def mapPolicyErrorAsync {α : Type}
    (action : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α)) :
    LeanIn.Task.Async (Except IO.Error α) :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error failure => .error (.userError (reprStr failure))) ctx') ctx⟩

def awaitClientPinned {α : Type}
    (action : LeanIn.Task.Async (Except TransportLeanin.Client.Error α)) :
    LeanIn.Runtime.Pinned α := do
  match ← LeanIn.Runtime.Pinned.awaitTask (mapClientErrorAsync action) with
  | .ok value => pure value
  | .error error => throw error

def awaitPolicyPinned {α : Type}
    (action : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α)) :
    LeanIn.Runtime.Pinned α := do
  match ← LeanIn.Runtime.Pinned.awaitTask (mapPolicyErrorAsync action) with
  | .ok value => pure value
  | .error error => throw error

def liftClientE {α : Type}
    (action : LeanIn.Task.Async (Except TransportLeanin.Client.Error α)) :
    LeanIn.Task.EAsync IO.Error α :=
  mapClientErrorAsync action

def liftPolicyE {α : Type}
    (action : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α)) :
    LeanIn.Task.EAsync IO.Error α :=
  mapPolicyErrorAsync action

def captureE {α : Type} (action : LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Task.EAsync IO.Error (Except IO.Error α) :=
  ⟨fun k ctx => action.step (fun result ctx' => k (.ok result) ctx') ctx⟩

def describeStreamEvent : Http.Session.StreamEvent → String
  | .head response => s!"head(status={response.status.code})"
  | .data bytes => s!"data({bytes.size} octets)"
  | .trailers fields => s!"trailers({fields.size} fields)"
  | .end => "end"
  | .piece _ => "piece"
  | .message _ => "message"

/-! ## Fixture context and upstream client -/

structure BenchContext where
  executor : ProxyExecutor
  upstream : UpstreamProtocol
  upstreamHost : String
  upstreamPort : Nat
  trailers : Array Header
  controls : IO TransportLeanin.Controls
  maxBodyBytes : Nat
  sourcePulls : IO.Ref Nat

def freshControls (executor : ProxyExecutor) : IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let harnessClock ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake harnessClock
    (LeanIn.Runtime.sharedPush executor)
  let base ← TransportLeanin.Controls.withoutStop hooks clock
  pure (pure { base with deadlineAt := none })

def upstreamRequest (context : BenchContext) (method : Http.Method)
    (path : String) (query : Query) (headers : Array Header) : Request :=
  { method := method
    url := { scheme := "http", host := context.upstreamHost,
             port := some context.upstreamPort, path := path, query := query }
    headers := filterRequestHeaders headers }

def standaloneConfig (context : BenchContext) (url : Url) :
    Except String TransportLeanin.Client.Standalone.Config := do
  let origin ← match Http.Client.Origin.ofUrl? url with
    | some origin => pure origin
    | none => throw "the upstream URL has no canonical origin"
  let protocol : Http.Protocol.Preference :=
    match context.upstream with
    | .h1 => .http1
    | .h2 => .http2
  let retry : Http.Policy.Retry.Policy Nat := { maxAttempts := 1 }
  pure {
    destination := {
      origin := origin
      protocol := protocol
      retry := retry
      maxBodyBytes := context.maxBodyBytes }
    maxConnections := 1
    pendingLimit := 64 }

def openUpstreamE (context : BenchContext)
    (config : TransportLeanin.Client.Standalone.Config) :
    LeanIn.Task.EAsync IO.Error (Except IO.Error Standalone) :=
  captureE (liftClientE (Standalone.new context.executor config context.controls))

def openUpstreamPinned (context : BenchContext)
    (config : TransportLeanin.Client.Standalone.Config) :
    LeanIn.Runtime.Pinned (Except IO.Error Standalone) :=
  LeanIn.Runtime.Pinned.awaitTask
    (mapClientErrorAsync (Standalone.new context.executor config context.controls))

partial def readH1RequestBody (reader : HttpServerLeanin.PinnedStreamingBodyReader)
    (acc : ByteArray) : LeanIn.Runtime.Pinned (Except IO.Error ByteArray) := do
  match ← reader.next with
  | .piece bytes => readH1RequestBody reader (acc ++ bytes)
  | .trailers _ => readH1RequestBody reader acc
  | .end => pure (.ok acc)
  | .error detail => pure (.error (.userError
      s!"the downstream request body failed: {detail}"))

def cancelHandlePinned (handle : StreamHandle) : LeanIn.Runtime.Pinned Unit := do
  try
    let _ ← awaitPolicyPinned (StreamHandle.cancel handle)
    pure ()
  catch _ => pure ()

def cancelHandleE (handle : StreamHandle) : LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← captureE (liftPolicyE (StreamHandle.cancel handle))
  pure ()

def closeStandalonePinned (standalone : Standalone) : LeanIn.Runtime.Pinned Unit := do
  let _ ← LeanIn.Runtime.Pinned.awaitTask
    (mapClientErrorAsync (Standalone.close standalone))
  pure ()

def closeStandaloneE (standalone : Standalone) : LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← captureE (liftClientE (Standalone.close standalone))
  pure ()

/-! ## Pass-through pumps -/

partial def pumpH1Loop (context : BenchContext)
    (sink : HttpServerLeanin.ResponseSink) (handle : StreamHandle)
    (standalone : Standalone) (expectedTrailers : Array Header)
    (seenTrailers : Option (Array Header)) (done : IO.Ref Bool) :
    LeanIn.Runtime.Pinned Unit := do
  let outcome : Except IO.Error (Option Http.Session.StreamEvent) ←
    try
      pure (.ok (← awaitPolicyPinned (StreamHandle.next? handle)))
    catch error => pure (.error error)
  match outcome with
  | .error error => do
      LeanIn.Runtime.Pinned.liftIO (done.set true)
      cancelHandlePinned handle
      closeStandalonePinned standalone
      throw error
  | .ok (some (.data bytes)) => do
      LeanIn.Runtime.Pinned.liftIO (context.sourcePulls.modify fun count => count + 1)
      match ← HttpServerLeanin.ResponseSink.write sink bytes with
      | .ok =>
          pumpH1Loop context sink handle standalone expectedTrailers seenTrailers done
      | .closed => do
          LeanIn.Runtime.Pinned.liftIO (done.set true)
          cancelHandlePinned handle
          closeStandalonePinned standalone
  | .ok (some (.trailers fields)) =>
      if fields != expectedTrailers then do
        LeanIn.Runtime.Pinned.liftIO (done.set true)
        cancelHandlePinned handle
        closeStandalonePinned standalone
        throw (.userError s!"the upstream trailers {reprStr fields} differ from the declared downstream trailers {reprStr expectedTrailers}")
      else
        pumpH1Loop context sink handle standalone expectedTrailers (some fields) done
  | .ok (some .end) => do
      let trailersOk :=
        match seenTrailers, expectedTrailers with
        | none, expected => expected.isEmpty
        | some fields, expected => fields == expected
      LeanIn.Runtime.Pinned.liftIO (done.set true)
      if !trailersOk then do
        cancelHandlePinned handle
        closeStandalonePinned standalone
        throw (.userError s!"the upstream response ended without the declared trailers {reprStr expectedTrailers}")
      else do
        let closeOutcome ← awaitClientPinned (Standalone.close standalone)
        match closeOutcome with
        | some note => throw (.userError s!"closing the upstream client reported {note.toString}")
        | none => pure ()
        let status ← HttpServerLeanin.ResponseSink.«end» sink
        match status with
        | .ok => pure ()
        | .closed => pure ()
  | .ok (some event) => do
      LeanIn.Runtime.Pinned.liftIO (done.set true)
      cancelHandlePinned handle
      closeStandalonePinned standalone
      throw (.userError s!"the upstream stream delivered an unexpected {describeStreamEvent event} event")
  | .ok none => do
      LeanIn.Runtime.Pinned.liftIO (done.set true)
      cancelHandlePinned handle
      closeStandalonePinned standalone
      throw (.userError "the upstream streaming handle completed without an .end event")

def pumpH1 (context : BenchContext) (sink : HttpServerLeanin.ResponseSink)
    (handle : StreamHandle) (standalone : Standalone) (expectedTrailers : Array Header)
    (seenTrailers : Option (Array Header)) : LeanIn.Runtime.Pinned Unit := do
  let done ← LeanIn.Runtime.Pinned.liftIO (IO.mkRef false)
  let cleanup : LeanIn.Runtime.Pinned Unit := do
    let finished ← LeanIn.Runtime.Pinned.liftIO done.get
    if finished then pure ()
    else do
      LeanIn.Runtime.Pinned.liftIO (done.set true)
      cancelHandlePinned handle
      closeStandalonePinned standalone
  LeanIn.Runtime.Pinned.finally
    (pumpH1Loop context sink handle standalone expectedTrailers seenTrailers done)
    cleanup

partial def pumpH2Loop (context : BenchContext)
    (sink : HttpServerLeanin.H2ResponseSink) (handle : StreamHandle)
    (standalone : Standalone) (expectedTrailers : Array Header)
    (seenTrailers : Option (Array Header)) (done : IO.Ref Bool) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let outcome : Except IO.Error (Option Http.Session.StreamEvent) ←
    try
      pure (.ok (← liftPolicyE (StreamHandle.next? handle)))
    catch error => pure (.error error)
  match outcome with
  | .error error => do
      ioAsync (done.set true)
      cancelHandleE handle
      closeStandaloneE standalone
      throw error
  | .ok (some (.data bytes)) => do
      ioAsync (context.sourcePulls.modify fun count => count + 1)
      let status ← HttpServerLeanin.H2ResponseSink.write sink bytes
      match status with
      | .ok =>
          pumpH2Loop context sink handle standalone expectedTrailers seenTrailers done
      | .closed => do
          ioAsync (done.set true)
          cancelHandleE handle
          closeStandaloneE standalone
  | .ok (some (.trailers fields)) =>
      if fields != expectedTrailers then do
        ioAsync (done.set true)
        cancelHandleE handle
        closeStandaloneE standalone
        throw (.userError s!"the upstream trailers {reprStr fields} differ from the declared downstream trailers {reprStr expectedTrailers}")
      else
        pumpH2Loop context sink handle standalone expectedTrailers (some fields) done
  | .ok (some .end) => do
      let trailersOk :=
        match seenTrailers, expectedTrailers with
        | none, expected => expected.isEmpty
        | some fields, expected => fields == expected
      ioAsync (done.set true)
      if !trailersOk then do
        cancelHandleE handle
        closeStandaloneE standalone
        throw (.userError s!"the upstream response ended without the declared trailers {reprStr expectedTrailers}")
      else do
        let closeOutcome ← liftClientE (Standalone.close standalone)
        match closeOutcome with
        | some note => throw (.userError s!"closing the upstream client reported {note.toString}")
        | none => pure ()
        let status ← HttpServerLeanin.H2ResponseSink.«end» sink
        match status with
        | .ok => pure ()
        | .closed => pure ()
  | .ok (some event) => do
      ioAsync (done.set true)
      cancelHandleE handle
      closeStandaloneE standalone
      throw (.userError s!"the upstream stream delivered an unexpected {describeStreamEvent event} event")
  | .ok none => do
      ioAsync (done.set true)
      cancelHandleE handle
      closeStandaloneE standalone
      throw (.userError "the upstream streaming handle completed without an .end event")

def ignoreErrorsAsync (action : LeanIn.Task.EAsync IO.Error Unit) :
    LeanIn.Task.Async Unit :=
  ⟨fun k ctx => action.step (fun _ ctx' => k () ctx') ctx⟩

def pumpH2 (context : BenchContext) (sink : HttpServerLeanin.H2ResponseSink)
    (handle : StreamHandle) (standalone : Standalone) (expectedTrailers : Array Header)
    (seenTrailers : Option (Array Header)) : LeanIn.Task.EAsync IO.Error Unit := do
  let done ← ioAsync (IO.mkRef false)
  let cleanup : LeanIn.Task.EAsync IO.Error Unit := do
    let finished ← ioAsync done.get
    if finished then pure ()
    else do
      ioAsync (done.set true)
      cancelHandleE handle
      closeStandaloneE standalone
  LeanIn.Task.Async.finally
    (pumpH2Loop context sink handle standalone expectedTrailers seenTrailers done)
    (ignoreErrorsAsync cleanup)

/-! ## P2 route handlers -/

def h1Handler (_context : BenchContext) :
    HttpServerLeanin.PinnedResponsePlanHandler BenchContext :=
  fun ctx request => do
    let (path, query) := splitTarget request.head.target
    let baseRequest := upstreamRequest ctx request.head.method path query request.head.headers
    match ← readH1RequestBody request.body ByteArray.empty with
    | .error error =>
        pure (.finite (failureResponse 400 (toString error)))
    | .ok body => do
        let upstreamReq := { baseRequest with body := body }
        match standaloneConfig ctx upstreamReq.url with
        | .error detail =>
            pure (.finite (failureResponse 502 detail))
        | .ok config => do
            let newOutcome ← openUpstreamPinned ctx config
            match newOutcome with
            | .error error =>
                pure (.finite (failureResponse 502 (toString error)))
            | .ok standalone => do
                let openOutcome : Except IO.Error StreamHandle ←
                  LeanIn.Runtime.Pinned.awaitTask
                    (mapPolicyErrorAsync
                      (Standalone.openStream standalone upstreamReq .streaming))
                match openOutcome with
                | .error error => do
                    closeStandalonePinned standalone
                    pure (.finite (failureResponse 502 (toString error)))
                | .ok handle => do
                    let headOutcome : Except IO.Error (Option Http.Session.StreamEvent) ←
                      LeanIn.Runtime.Pinned.awaitTask
                        (mapPolicyErrorAsync (StreamHandle.next? handle))
                    match headOutcome with
                    | .ok (some (.head response)) =>
                        pure (.streaming (responseHeadOf response) {
                          trailers := ctx.trailers
                          produce := fun sink =>
                            pumpH1 ctx sink handle standalone ctx.trailers none })
                    | outcome => do
                        cancelHandlePinned handle
                        closeStandalonePinned standalone
                        let detail :=
                          match outcome with
                          | .error error => error.toString
                          | .ok (some event) => s!"the upstream stream delivered {describeStreamEvent event} before a head"
                          | .ok none => "the upstream stream completed before a head"
                        pure (.finite (failureResponse 502 detail))

def h2Handler (_context : BenchContext) :
    HttpServerLeanin.H2ResponsePlanHandler BenchContext :=
  fun ctx request => do
    let (path, query) := splitTarget request.head.path
    let upstreamReq := upstreamRequest ctx request.head.method path query request.head.headers
    match standaloneConfig ctx upstreamReq.url with
    | .error detail =>
        pure (h2FailureResult 502 detail)
    | .ok config => do
        let newOutcome ← openUpstreamE ctx config
        match newOutcome with
        | .error error =>
            pure (h2FailureResult 502 (toString error))
        | .ok standalone => do
            let openOutcome ← captureE
              (liftPolicyE (Standalone.openStream standalone upstreamReq .streaming))
            match openOutcome with
            | .error error => do
                closeStandaloneE standalone
                pure (h2FailureResult 502 (toString error))
            | .ok handle => do
                let headOutcome ← captureE (liftPolicyE (StreamHandle.next? handle))
                match headOutcome with
                | .ok (some (.head response)) =>
                    pure (.streaming (responseHeadOf response) {
                      trailers := ctx.trailers
                      produce := fun sink =>
                        pumpH2 ctx sink handle standalone ctx.trailers none })
                | outcome => do
                    cancelHandleE handle
                    closeStandaloneE standalone
                    let detail :=
                      match outcome with
                      | .error error => error.toString
                      | .ok (some event) => s!"the upstream stream delivered {describeStreamEvent event} before a head"
                      | .ok none => "the upstream stream completed without a head"
                    pure (h2FailureResult 502 detail)

/-! ## Server startup and stop -/

structure ProxyServerConfig where
  downstream : DownstreamProtocol
  upstream : UpstreamProtocol
  upstreamPort : Nat
  upstreamHost : String := "127.0.0.1"
  trailers : Array (String × String) := #[]
  connections : Option Nat := some 8
  carriers : Nat := 1
  maxBodyBytes : Nat := 1 <<< 20

structure ProxyServer where
  port : Nat
  executor : ProxyExecutor
  task : _root_.Task (Except IO.Error Unit)
  connections : Option Nat
  failures : Std.Mutex (Array String)
  stopped : Std.Mutex Bool
  sourcePulls : IO.Ref Nat

structure Announce where
  state : Std.Mutex (Option (Except IO.Error Std.Net.SocketAddress))
  cv : Std.Condvar

def Announce.new : IO Announce := do
  pure { state := ← Std.Mutex.new none, cv := ← Std.Condvar.new }

def Announce.publish (announce : Announce) (address : Std.Net.SocketAddress) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.ok address) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.fail (announce : Announce) (error : IO.Error) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.error error) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.watch (announce : Announce)
    (server : _root_.Task (Except IO.Error Unit)) : IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait server with
      | .ok () =>
          Announce.fail announce
            (IO.userError "the proxy fixture route terminated before publishing its bound address")
      | .error error => Announce.fail announce error)
    _root_.Task.Priority.dedicated
  pure ()

def Announce.wait (announce : Announce) :
    IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
          return (Except.error (.userError "the route startup wait woke without a state")))

def portOfAddress (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

def startProxyServer (config : ProxyServerConfig) : IO ProxyServer := do
  let trailers ← match headersOfPairs config.trailers with
    | .ok trailers => pure trailers
    | .error detail => throw (IO.userError detail)
  let executor : ProxyExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControls executor
  let sourcePulls ← IO.mkRef (0 : Nat)
  let context : BenchContext := {
    executor := executor
    upstream := config.upstream
    upstreamHost := config.upstreamHost
    upstreamPort := config.upstreamPort
    trailers := trailers
    controls := controls
    maxBodyBytes := config.maxBodyBytes
    sourcePulls := sourcePulls }
  let announce ← Announce.new
  let failures ← Std.Mutex.new (#[] : Array String)
  let task : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        match config.downstream with
        | .h1 => do
            let (_carriers, outcome) ←
              HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink
                executor context config.carriers (LeanIn.Runtime.loopback 0)
                (h1Handler context)
                (count? := config.connections)
                (announce := fun address _ => Announce.publish announce address)
            match outcome with
            | .ok () => pure ()
            | .error error => throw error
        | .h2 => do
            let (_carriers, outcome) ←
              HttpServerLeanin.serveH2CarrierGroupPinnedStreamingSink
                executor context config.carriers (LeanIn.Runtime.loopback 0)
                (h2Handler context)
                (fun failure =>
                  failures.atomically do
                    set ((← get).push (reprStr failure)))
                (count? := config.connections)
                (announce := fun address _ => Announce.publish announce address)
            match outcome with
            | .ok () => pure ()
            | .error error => throw error
      catch error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce task
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _ => pure ()
      let _ ← IO.wait task
      throw error
  | .ok address =>
      pure {
        port := portOfAddress address
        executor := executor
        task := task
        connections := config.connections
        failures := failures
        stopped := ← Std.Mutex.new (false : Bool)
        sourcePulls := sourcePulls }

def ProxyServer.failureTexts (server : ProxyServer) : IO (Array String) :=
  server.failures.atomically do pure (← get)

def ProxyServer.stop (server : ProxyServer) : IO Unit := do
  let first ← server.stopped.atomically do
    let already ← get
    if already then pure false else do
      set true
      pure true
  if first then do
    let mut routeError? : Option String := none
    match server.connections with
    | some _ =>
        let outcome ← IO.wait server.task
        match outcome with
        | .ok () => pure ()
        | .error error =>
            routeError? := some (toString error)
        try server.executor.stop
        catch error =>
          if routeError?.isNone then
            routeError? := some (toString error)
    | none =>
        try server.executor.stop
        catch error =>
          routeError? := some (toString error)
        let outcome ← IO.wait server.task
        match outcome with
        | .ok () => pure ()
        | .error error =>
            routeError? := some (toString error)
    match routeError? with
    | some detail =>
        server.failures.atomically do set ((← get).push detail)
        throw (IO.userError
          s!"the proxy fixture server route failed: {detail}")
    | none => pure ()

/-! ## Raw downstream clients -/

structure DownstreamHead where
  version : Version
  statusCode : Nat
  headers : Array Header
deriving Repr, BEq

inductive DownstreamEvent where
  | head (head : DownstreamHead)
  | data (bytes : ByteArray)
  | trailers (fields : Array Header)
  | end

structure H1ClientState where
  wire : ByteArray := ByteArray.empty
  decoder : Http.Wire.DecoderState
  fed : Nat := 0
  head? : Option Http.Wire.ResponseHead := none
  trailersPending : Option (Array Header) := none
  trailersEmitted : Bool := false
  endPending : Bool := false
  ended : Bool := false

structure H1Client where
  sock : LeanIn.Net.Tcp.Client
  state : IO.Ref H1ClientState

def H1Client.connect (port : Nat) (method : Http.Method := .get) :
    LeanIn.Task.EAsync IO.Error H1Client := do
  let sock ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let state ← ioAsync (IO.mkRef {
    wire := ByteArray.empty
    decoder := Http.Wire.DecoderState.initialFor method })
  pure { sock := sock, state := state }

def H1Client.sendGet (client : H1Client) (path : String) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let request := s!"GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
  LeanIn.Net.Tcp.send client.sock request.toUTF8

def H1Client.close (client : H1Client) : LeanIn.Task.EAsync IO.Error Unit :=
  LeanIn.Net.Tcp.close client.sock

partial def H1Client.recvMore (client : H1Client) : LeanIn.Task.EAsync IO.Error Bool := do
  match ← LeanIn.Net.Tcp.recv client.sock 65536 with
  | none => pure false
  | some chunk => do
      let st ← ioAsync client.state.get
      ioAsync (client.state.set { st with wire := st.wire ++ chunk })
      pure true

partial def H1Client.nextEvent? (client : H1Client) :
    LeanIn.Task.EAsync IO.Error (Option DownstreamEvent) := do
  let st ← ioAsync client.state.get
  if st.ended then pure none
  else if st.endPending then
    match st.trailersPending with
    | some fields =>
        if !st.trailersEmitted then do
          ioAsync (client.state.set { st with trailersEmitted := true })
          pure (some (.trailers fields))
        else do
          ioAsync (client.state.set { st with ended := true })
          pure (some .end)
    | none => do
        ioAsync (client.state.set { st with ended := true })
        pure (some .end)
  else if st.head?.isNone then
    match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) st.wire with
    | .ok (head, _) => do
        ioAsync (client.state.set { st with head? := some head })
        pure (some (.head {
          version := head.version
          statusCode := head.status.code
          headers := head.headers }))
    | .error .headIncomplete => do
        let more ← H1Client.recvMore client
        if more then H1Client.nextEvent? client
        else throw (.userError "the HTTP/1.1 peer closed before a complete response head arrived")
    | .error error =>
        throw (.userError s!"the served HTTP/1.1 response head does not parse: {reprStr error}")
  else do
    let newBytes := st.wire.extract st.fed st.wire.size
    match Http.Wire.Decoder.step ({} : Http.Wire.Limits) st.decoder newBytes with
    | .data bytes next => do
        ioAsync (client.state.set {
          st with decoder := next, fed := st.wire.size })
        if bytes.size > 0 then
          pure (some (.data bytes))
        else
          H1Client.nextEvent? client
    | .needMore next => do
        ioAsync (client.state.set { st with decoder := next, fed := st.wire.size })
        if newBytes.size > 0 then
          H1Client.nextEvent? client
        else do
          let more ← H1Client.recvMore client
          if more then H1Client.nextEvent? client
          else
            match Http.Wire.Decoder.endOfInput next with
            | .terminal trailers => do
                ioAsync (client.state.set {
                  st with decoder := next, fed := st.wire.size,
                          trailersPending := if trailers.isEmpty then none else some trailers,
                          endPending := true })
                H1Client.nextEvent? client
            | .error error =>
                throw (.userError
                  s!"the served HTTP/1.1 response body ended incomplete: {reprStr error}")
            | _ =>
                throw (.userError
                  "the served HTTP/1.1 response body reached an unexpected end-of-input state")
    | .terminal trailers => do
        ioAsync (client.state.set {
          st with decoder := Http.Wire.DecoderState.terminal, fed := st.wire.size,
                  trailersPending := if trailers.isEmpty then none else some trailers,
                  endPending := true })
        H1Client.nextEvent? client
    | .error error =>
        throw (.userError s!"the served HTTP/1.1 response body does not parse: {reprStr error}")

/-! ## Minimal raw HTTP/2 downstream client -/

def bytesToText (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => text
  | none => s!"<{bytes.size} octets>"

def hpackField (name value : String) : Http.H2.Codec.Hpack.HeaderField :=
  ⟨name.toUTF8, value.toUTF8⟩

def encodeHpackFields (fields : Array Http.H2.Codec.Hpack.HeaderField) : ByteArray :=
  (Http.H2.Codec.Hpack.encodeHeaderList fields Http.H2.Codec.Hpack.DynamicTable.empty
    .withoutIndexing false).1

def decodeHpackFields (block : ByteArray) :
    Except String (Array (String × String)) :=
  match Http.H2.Codec.Hpack.decodeHeaders
      (Http.H2.Codec.Bytes.Slice.ofByteArray block) (1 <<< 20) with
  | .error error => .error s!"the header block was unreadable HPACK: {reprStr error}"
  | .ok (fields, _) =>
      .ok (fields.map fun field => (bytesToText field.name, bytesToText field.value))

def h2HeadersFrame (streamId : UInt32) (fields : Array Http.H2.Codec.Hpack.HeaderField)
    (endStream : Bool := false) : Http.H2.Codec.Frame :=
  let flags := Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
    (if endStream then Http.H2.Codec.Flags.endStream else Http.H2.Codec.Flags.none)
  { frameType := .headers, flags := flags, streamId := streamId,
    payload := encodeHpackFields fields }

def decodeOneFrame (buffer : ByteArray) :
    Except String (Option (Http.H2.Codec.Frame × ByteArray)) :=
  match Http.H2.Codec.decode buffer 0 with
  | .ok (frame, consumed) =>
      .ok (some (frame, buffer.extract consumed buffer.size))
  | .error .incompleteHeader => .ok none
  | .error (.incompletePayload _ _) => .ok none
  | .error error => .error s!"the HTTP/2 peer frame is invalid: {reprStr error}"

structure H2Client where
  sock : LeanIn.Net.Tcp.Client
  buf : IO.Ref ByteArray

partial def H2Client.nextFrame? (client : H2Client) :
    LeanIn.Task.EAsync IO.Error (Option Http.H2.Codec.Frame) := do
  let buffer ← ioAsync client.buf.get
  match decodeOneFrame buffer with
  | .error message => throw (.userError message)
  | .ok (some (frame, rest)) => do
      ioAsync (client.buf.set rest)
      pure (some frame)
  | .ok none =>
      match ← LeanIn.Net.Tcp.recv client.sock 65536 with
      | none => pure none
      | some chunk => do
          ioAsync (client.buf.set (buffer ++ chunk))
          H2Client.nextFrame? client

def H2Client.sendFrame (client : H2Client) (frame : Http.H2.Codec.Frame) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match Http.H2.Codec.encode frame with
  | .error error => throw (.userError s!"the HTTP/2 client frame cannot encode: {reprStr error}")
  | .ok bytes => LeanIn.Net.Tcp.send client.sock bytes

partial def H2Client.awaitServerSettings (client : H2Client) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← H2Client.nextFrame? client with
  | none => throw (.userError "the HTTP/2 server closed before its SETTINGS frame")
  | some frame =>
      if frame.frameType == .settings
          && !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        pure ()
      else if frame.frameType == .settings
          && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        H2Client.awaitServerSettings client
      else
        H2Client.awaitServerSettings client

def H2Client.connect (port : Nat) : LeanIn.Task.EAsync IO.Error H2Client := do
  let sock ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let settingsFrame ← match Http.H2.Codec.Settings.frame Http.H2.clientSettings with
    | .ok frame => pure frame
    | .error error => throw (.userError s!"the HTTP/2 client SETTINGS is invalid: {reprStr error}")
  let settingsBytes ← match Http.H2.Codec.encode settingsFrame with
    | .ok bytes => pure bytes
    | .error error => throw (.userError s!"the HTTP/2 client SETTINGS cannot encode: {reprStr error}")
  let _ ← LeanIn.Net.Tcp.send sock (Http.H2.connectionPreface ++ settingsBytes)
  let buf ← ioAsync (IO.mkRef (ByteArray.empty : ByteArray))
  let client : H2Client := { sock := sock, buf := buf }
  H2Client.awaitServerSettings client
  H2Client.sendFrame client Http.H2.Codec.Settings.ackFrame
  pure client

def H2Client.sendGet (client : H2Client) (streamId : UInt32) (path : String) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let fields :=
    #[hpackField ":method" "GET", hpackField ":scheme" "http",
      hpackField ":authority" "127.0.0.1", hpackField ":path" path]
  H2Client.sendFrame client (h2HeadersFrame streamId fields true)

def H2Client.close (client : H2Client) : LeanIn.Task.EAsync IO.Error Unit :=
  LeanIn.Net.Tcp.close client.sock

/-! ## Per-stream measurement and validation -/

structure StreamSample where
  headLatencyNanos : Option Nat
  tokenLatenciesNanos : Array Nat
  startNanos : Nat
  finishNanos : Nat
  ok : Bool
  detail : String

def countSSEBoundaries (bytes : ByteArray) : Nat :=
  let rec go (index : Nat) (count : Nat) : Nat :=
    if index + 1 >= bytes.size then count
    else if bytes.get! index == 10 && bytes.get! (index + 1) == 10 then
      go (index + 2) (count + 1)
    else go (index + 1) count
  go 0 0

def expectedBodyOf (workload : TokenWorkload) : ByteArray :=
  workload.tokens.foldl (fun acc token => acc ++ token.sse.toUTF8) ByteArray.empty

def headerPairsOfHeaders (headers : Array Header) : Array (String × String) :=
  headers.map fun header => (header.name.toLower, header.value)

def makeSample (workload : TokenWorkload) (start : Nat) (headAt? : Option Nat)
    (tokenTimes : Array Nat) (body : ByteArray) (trailerPairs : Array (String × String))
    (headStatus? : Option Nat) (headHeaders : Array (String × String)) (finish : Nat) : StreamSample :=
  let expectedBody := expectedBodyOf workload
  let bodyOk := body == expectedBody
  let trailersOk :=
    trailerPairs.size == workload.trailers.size &&
      (trailerPairs.zip workload.trailers).all fun ((actualName, actualValue), (expectedName, expectedValue)) =>
        actualName.toLower == expectedName.toLower && actualValue == expectedValue
  let headOk := headStatus? == some workload.status &&
    workload.headers.all fun (name, value) =>
      headHeaders.any fun (actualName, actualValue) =>
        actualName.toLower == name.toLower && actualValue == value
  let tokenCountOk := tokenTimes.size == workload.tokens.size
  let ok := bodyOk && trailersOk && headOk && tokenCountOk
  let detail :=
    if ok then ""
    else if !headOk then s!"head mismatch status={headStatus?}"
    else if !bodyOk then s!"body mismatch got={body.size} expected={expectedBody.size}"
    else if !trailersOk then s!"trailers mismatch {reprStr trailerPairs}"
    else s!"token count {tokenTimes.size} expected {workload.tokens.size}"
  {
    headLatencyNanos := headAt?.map (fun stamp => stamp - start)
    tokenLatenciesNanos := tokenTimes.map (fun stamp => stamp - start)
    startNanos := start
    finishNanos := finish
    ok := ok
    detail := detail }

def h1RequestStream (port : Nat) (workload : TokenWorkload) :
    LeanIn.Task.EAsync IO.Error StreamSample := do
  let client ← H1Client.connect port
  let outcome : Except IO.Error StreamSample ← try
      let start ← ioAsync IO.monoNanosNow
      H1Client.sendGet client "/tokens"
      let mut headAt? : Option Nat := none
      let mut headStatus? : Option Nat := none
      let mut headHeaders : Array (String × String) := #[]
      let mut body := ByteArray.empty
      let mut boundaries := 0
      let mut tokenTimes : Array Nat := #[]
      let mut trailerPairs : Array (String × String) := #[]
      let mut done := false
      while !done do
        let event? ← H1Client.nextEvent? client
        let now ← ioAsync IO.monoNanosNow
        match event? with
        | none => throw (.userError "the H1 downstream stream ended without an end event")
        | some (.head head) =>
            headAt? := some now
            headStatus? := some head.statusCode
            headHeaders := headerPairsOfHeaders head.headers
        | some (.data bytes) => do
            body := body ++ bytes
            let nextBoundaries := countSSEBoundaries body
            let mut added := nextBoundaries - boundaries
            while added > 0 do
              tokenTimes := tokenTimes.push now
              added := added - 1
            boundaries := nextBoundaries
        | some (.trailers fields) =>
            trailerPairs := headerPairsOfHeaders fields
        | some .end =>
            done := true
      let finish ← ioAsync IO.monoNanosNow
      pure (.ok (makeSample workload start headAt? tokenTimes body trailerPairs
        headStatus? headHeaders finish))
    catch error => pure (.error error)
  try
    let _ ← H1Client.recvMore client
    pure ()
  catch _ => pure ()
  try H1Client.close client catch _ => pure ()
  match outcome with
  | .ok sample => pure sample
  | .error error => throw error

def h2RequestStream (port : Nat) (workload : TokenWorkload) :
    LeanIn.Task.EAsync IO.Error StreamSample := do
  let client ← H2Client.connect port
  let outcome : Except IO.Error StreamSample ← try
      let start ← ioAsync IO.monoNanosNow
      H2Client.sendGet client 1 "/tokens"
      let mut headAt? : Option Nat := none
      let mut headStatus? : Option Nat := none
      let mut headHeaders : Array (String × String) := #[]
      let mut body := ByteArray.empty
      let mut boundaries := 0
      let mut tokenTimes : Array Nat := #[]
      let mut trailerPairs : Array (String × String) := #[]
      let mut headSeen := false
      let mut pendingHeaders : Option (Bool × Array ByteArray) := none
      let mut done := false
      while !done do
        match ← H2Client.nextFrame? client with
        | none => throw (.userError "the H2 downstream peer closed before the stream completed")
        | some frame =>
            if frame.streamId != 0 && frame.streamId != 1 then
              pure ()
            else if frame.frameType == .headers || frame.frameType == .continuation then
              let endStream := Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
              let block? ← match frame.frameType with
                | .headers =>
                    match Http.H2.Codec.applicationPayload? frame with
                    | .ok block => pure (some block)
                    | .error error => throw (.userError s!"malformed HEADERS: {reprStr error}")
                | _ => pure none
              let (pendingEnd, fragments) :=
                match pendingHeaders with
                | some (e, fs) => (e, fs)
                | none => (endStream, #[])
              let fragments :=
                match block? with
                | some block => fragments.push block
                | none => fragments
              let endHeaders := Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endHeaders
              if endHeaders then
                let block := fragments.foldl (fun acc fragment => acc ++ fragment) ByteArray.empty
                let fields ← match decodeHpackFields block with
                  | .ok fields => pure fields
                  | .error error => throw (.userError error)
                pendingHeaders := none
                if !headSeen then do
                  let status ← match fields.findSome? (fun (name, value) =>
                      if name == ":status" then value.toNat? else none) with
                    | some status => pure status
                    | none => throw (.userError "the H2 response HEADERS carried no :status")
                  let now ← ioAsync IO.monoNanosNow
                  headSeen := true
                  headAt? := some now
                  headStatus? := some status
                  headHeaders := fields.filterMap fun (name, value) =>
                    if name.startsWith ":" then none else some (name, value)
                  if pendingEnd then done := true
                else do
                  trailerPairs := fields.filterMap fun (name, value) =>
                    if name.startsWith ":" then none else some (name, value)
                  if pendingEnd then done := true
                  else throw (.userError "H2 response trailers did not carry END_STREAM")
              else
                pendingHeaders := some (endStream, fragments)
            else if frame.frameType == .data then do
              let payload ← match Http.H2.Codec.applicationPayload? frame with
                | .ok payload => pure payload
                | .error error => throw (.userError s!"malformed DATA: {reprStr error}")
              let endStream := Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
              body := body ++ payload
              let now ← ioAsync IO.monoNanosNow
              let nextBoundaries := countSSEBoundaries body
              let mut added := nextBoundaries - boundaries
              while added > 0 do
                tokenTimes := tokenTimes.push now
                added := added - 1
              boundaries := nextBoundaries
              if endStream then done := true
            else if frame.frameType == .rstStream then
              throw (.userError "the H2 downstream stream was reset")
            else
              pure ()
      let finish ← ioAsync IO.monoNanosNow
      pure (.ok (makeSample workload start headAt? tokenTimes body trailerPairs
        headStatus? headHeaders finish))
    catch error => pure (.error error)
  try H2Client.close client catch _ => pure ()
  match outcome with
  | .ok sample => pure sample
  | .error error => throw error

def runStreamTask (downstream : DownstreamProtocol) (port : Nat)
    (workload : TokenWorkload) : LeanIn.Task.EAsync IO.Error StreamSample :=
  match downstream with
  | .h1 => h1RequestStream port workload
  | .h2 => h2RequestStream port workload

/-! ## Concurrent batch driver -/

def runSingleClientTask (task : LeanIn.Task.EAsync IO.Error StreamSample) :
    IO (Except IO.Error StreamSample) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let outcome : Except IO.Error StreamSample ← try
      LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error StreamSample ← try
            pure (← LeanIn.Runtime.runOn loop executor task)
          catch error => pure (.error error)
        try executor.stop catch _ => pure ()
        pure result
    catch error => pure (.error error)
  try executor.stop catch _ => pure ()
  pure outcome

def failedSample (detail : String) : StreamSample :=
  { headLatencyNanos := none, tokenLatenciesNanos := #[],
    startNanos := 0, finishNanos := 0, ok := false, detail := detail }

def runStreamsConcurrently (concurrency : Nat)
    (tasks : Array (LeanIn.Task.EAsync IO.Error StreamSample)) :
    IO (Array StreamSample) := do
  let mut results : Array StreamSample := #[]
  let mut index := 0
  while index < tasks.size do
    let batch := tasks.extract index (min (index + concurrency) tasks.size)
    let mut jobs : Array (_root_.Task (Except IO.Error (Except IO.Error StreamSample))) := #[]
    for task in batch do
      let job ← IO.asTask (runSingleClientTask task) _root_.Task.Priority.dedicated
      jobs := jobs.push job
    for job in jobs do
      match ← IO.wait job with
      | .ok (.ok sample) => results := results.push sample
      | .ok (.error error) => results := results.push (failedSample (toString error))
      | .error error => results := results.push (failedSample (toString error))
    index := index + batch.size
  pure results

/-! ## Process measurement helpers -/

def padLeft3 (n : Nat) : String :=
  Id.run do
    let text := toString n
    if text.length >= 3 then
      return text
    else
      match text.length with
      | 1 => return "00" ++ text
      | 2 => return "0" ++ text
      | _ => return text

def formatMillis3 (millis : Nat) : String :=
  s!"{millis / 1000}.{padLeft3 (millis % 1000)}"

def formatNanosMillis3 (nanos : Nat) : String :=
  let milliUnits := (nanos + 500) / 1000
  s!"{milliUnits / 1000}.{padLeft3 (milliUnits % 1000)}"

def formatRate3 (completed measureNanos : Nat) : String :=
  Id.run do
    if measureNanos == 0 then
      return "0.000"
    else
      let scaled := (completed * 1000000000000 + measureNanos / 2) / measureNanos
      return s!"{scaled / 1000}.{padLeft3 (scaled % 1000)}"

def formatCpuTicks (ticks : Nat) : String :=
  formatMillis3 (ticks * 10)

def percentile (sorted : Array Nat) (percent : Nat) : Nat :=
  if sorted.isEmpty then 0
  else
    let n := sorted.size
    let rank := (percent * n + 99) / 100
    let index := if rank == 0 then 0 else rank - 1
    sorted[index.min (n - 1)]!

def parseStatTicks (content : String) : Option Nat :=
  match content.splitOn ") " with
  | [] => none
  | parts =>
      let tail := parts.getLast!
      let fields := ((tail.splitOn " ").filter fun s => !s.isEmpty).toArray
      if fields.size < 13 then
        none
      else
        match fields[11]!.toNat?, fields[12]!.toNat? with
        | some userTicks, some systemTicks => some (userTicks + systemTicks)
        | _, _ => none

def readCpuTicks (path : String) : IO Nat := do
  let content ← IO.FS.readFile path
  match parseStatTicks content with
  | some ticks => pure ticks
  | none => throw (IO.userError s!"could not parse utime/stime ticks from {path}")

def readSelfCpuTicks : IO Nat := readCpuTicks "/proc/self/stat"

def readProcCpuTicks (pid : Nat) : IO Nat := readCpuTicks s!"/proc/{pid}/stat"

def readRssKb : IO Nat := do
  let text ← IO.FS.readFile "/proc/self/status"
  match text.splitOn "\n" |>.find? (fun line => line.startsWith "VmRSS:") with
  | some line =>
      let rest := (line.drop 6).toString.trimAscii.toString
      let fields := (rest.splitOn " ").filter fun part => !part.isEmpty
      match fields.head?.bind String.toNat? with
      | some kb => pure kb
      | none => throw (IO.userError s!"could not parse VmRSS from {reprStr line}")
  | none => throw (IO.userError "VmRSS not present in /proc/self/status")

/-! ## Node loopback upstream peer process -/

structure NodePeer where
  h1Port : Nat
  h2Port : Nat
  pid : Nat
  stop : IO Unit

def readLineFrom (handle : IO.FS.Handle) (limit : Nat) : IO String := do
  let mut bytes : Array UInt8 := #[]
  let mut go := true
  while go && bytes.size < limit do
    let chunk ← handle.read 1
    if chunk.size == 0 then
      go := false
    else if chunk.get! 0 == 10 then
      go := false
    else
      bytes := bytes.push (chunk.get! 0)
  pure (String.fromUTF8? (ByteArray.mk bytes) |>.getD "")

def parsePrefixedNat (tag text : String) : Option Nat :=
  let trimmed := text.trimAscii.toString
  if trimmed.startsWith tag then
    (trimmed.drop tag.length).toString.trimAscii.toString.toNat?
  else
    none

def startNodePeer (node script tokens delayMs : String) : IO NodePeer := do
  let child ← IO.Process.spawn {
    cmd := node
    args := #[script, tokens, "--token-delay-ms", delayMs]
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let mut pid? : Option Nat := none
  let mut h1Port? : Option Nat := none
  let mut h2Port? : Option Nat := none
  let mut index := 0
  while index < 3 do
    let line ← readLineFrom child.stdout 256
    if line.isEmpty then
      try child.kill catch _ => pure ()
      try let _ ← child.wait; pure () catch _ => pure ()
      throw (IO.userError "the Node upstream closed stdout before announcing its pid and loopback ports")
    if let some pid := parsePrefixedNat "PID " line then pid? := some pid
    if let some port := parsePrefixedNat "H1_PORT " line then h1Port? := some port
    if let some port := parsePrefixedNat "H2_PORT " line then h2Port? := some port
    index := index + 1
  match pid?, h1Port?, h2Port? with
  | some pid, some h1Port, some h2Port =>
      let stopped ← IO.mkRef false
      let stop : IO Unit := do
        let first ← stopped.modifyGet fun already => (already, true)
        unless first do
          try child.kill catch _ => pure ()
          try
            let _ ← child.wait
            pure ()
          catch _ => pure ()
      pure { h1Port := h1Port, h2Port := h2Port, pid := pid, stop := stop }
  | _, _, _ => do
      try child.kill catch _ => pure ()
      try let _ ← child.wait; pure () catch _ => pure ()
      throw (IO.userError "the Node upstream did not print PID/H1_PORT/H2_PORT lines")

/-! ## Cell benchmark -/

structure CellResult where
  ok : Bool
  detail : String
  tokenP50Nanos : Nat := 0
  tokenP99Nanos : Nat := 0
  ttfbNanos : Nat := 0
  streamsPerSecNanos : Nat := 1
  windowNanos : Nat := 1
  rssKb : Nat := 0
  sourcePulls : Nat := 0
  clientCpuTicks : Nat := 0
  serverCpuTicks : Nat := 0
  streams : Nat := 0
  concurrency : Nat := 0

def runCell (cell : Cell) (peer : NodePeer) (workload : TokenWorkload) :
    IO CellResult := do
  let streams := 8
  let concurrency := 4
  let upstreamPort := match cell.upstream with
    | .h1 => peer.h1Port
    | .h2 => peer.h2Port
  let server ← startProxyServer {
    downstream := cell.downstream
    upstream := cell.upstream
    upstreamPort := upstreamPort
    trailers := workload.trailers
    connections := some streams }
  let runOutcome : Except IO.Error CellResult ← try
      let selfBefore ← readSelfCpuTicks
      let nodeBefore ← readProcCpuTicks peer.pid
      let windowStart ← IO.monoNanosNow
      let tasks := Array.ofFn (n := streams) fun _ =>
        runStreamTask cell.downstream server.port workload
      let samples ← runStreamsConcurrently concurrency tasks
      let windowEnd ← IO.monoNanosNow
      let nodeAfter ← readProcCpuTicks peer.pid
      let selfAfter ← readSelfCpuTicks
      let rssKb ← readRssKb
      let sourcePulls ← server.sourcePulls.get
      let failures := samples.filter fun sample => !sample.ok
      if !failures.isEmpty then
        let firstDetail := match failures[0]? with
          | some first => first.detail
          | none => ""
        pure (.ok { ok := false,
                    detail := s!"{failures.size} stream(s) failed: {firstDetail}",
                    streams := streams, concurrency := concurrency })
      else do
        let tokenLatencies := samples.foldl (fun acc sample =>
          acc ++ sample.tokenLatenciesNanos) (#[] : Array Nat)
        let sortedTokens := tokenLatencies.qsort (fun a b => a < b)
        let headLatencies := samples.filterMap (fun sample => sample.headLatencyNanos)
        let sortedHeads := headLatencies.qsort (fun a b => a < b)
        let windowNanos := windowEnd - windowStart
        pure (.ok {
          ok := true
          detail := ""
          tokenP50Nanos := percentile sortedTokens 50
          tokenP99Nanos := percentile sortedTokens 99
          ttfbNanos := percentile sortedHeads 50
          streamsPerSecNanos := windowNanos
          windowNanos := windowNanos
          rssKb := rssKb
          sourcePulls := sourcePulls
          clientCpuTicks := selfAfter - selfBefore
          serverCpuTicks := nodeAfter - nodeBefore
          streams := streams
          concurrency := concurrency })
    catch error => pure (.error error)
  let serverStop : Except IO.Error Unit ← try
      server.stop
      pure (.ok ())
    catch error => pure (.error error)
  match runOutcome, serverStop with
  | .ok result, .ok () => pure result
  | .ok result, .error error =>
      pure { result with ok := false, detail := s!"server stop failed: {toString error}" }
  | .error error, _ =>
      pure { ok := false, detail := s!"cell failed: {toString error}",
             streams := streams, concurrency := concurrency }

def downstreamLabel (protocol : DownstreamProtocol) : String :=
  match protocol with | .h1 => "h1" | .h2 => "h2"

def upstreamLabel (protocol : UpstreamProtocol) : String :=
  match protocol with | .h1 => "h1" | .h2 => "h2"

def rowLine (cell : Cell) (result : CellResult) : String :=
  let status := if result.ok then "ok" else "fail"
  let metrics :=
    if result.ok then
      s!"token_p50_ms={formatNanosMillis3 result.tokenP50Nanos}" ++
      s!" token_p99_ms={formatNanosMillis3 result.tokenP99Nanos}" ++
      s!" ttfb_ms={formatNanosMillis3 result.ttfbNanos}" ++
      s!" streams_per_sec={formatRate3 result.streams result.windowNanos}" ++
      s!" concurrent_streams={result.concurrency}" ++
      s!" rss_kb={result.rssKb}" ++
      s!" source_pulls={result.sourcePulls}" ++
      s!" client_cpu_s={formatCpuTicks result.clientCpuTicks}" ++
      s!" server_cpu_s={formatCpuTicks result.serverCpuTicks}"
    else
      s!"token_p50_ms=0.000 token_p99_ms=0.000 ttfb_ms=0.000 streams_per_sec=0.000" ++
      s!" concurrent_streams={result.concurrency} rss_kb={result.rssKb}" ++
      s!" source_pulls={result.sourcePulls} client_cpu_s=0.000 server_cpu_s=0.000"
  s!"proxy-streaming-bench scenario=proxy-streaming-fixture kind=fixture cell={cellLabel cell}" ++
  s!" downstream={downstreamLabel cell.downstream} upstream={upstreamLabel cell.upstream}" ++
  s!" streams={result.streams} tokens_per_stream=4 concurrency={result.concurrency}" ++
  s!" status={status} {metrics}"

def runBench (node script tokens : String) : IO UInt32 := do
  let workload ← TokenWorkload.load tokens
  let peer ← startNodePeer node script tokens "2"
  let results ← try
      let mut collected : Array (Cell × CellResult) := #[]
      for cell in allCells do
        let result ← try
            runCell cell peer workload
          catch error =>
            pure { ok := false, detail := toString error, streams := 8, concurrency := 4 }
        if !result.ok then
          IO.eprintln s!"proxy-streaming-bench detail cell={cellLabel cell} detail={result.detail}"
        collected := collected.push (cell, result)
      pure collected
    catch error => do
      peer.stop
      throw error
  peer.stop
  let mut okCount := 0
  for (cell, result) in results do
    IO.println (rowLine cell result)
    if result.ok then okCount := okCount + 1
  let failCount := results.size - okCount
  IO.println s!"proxy-streaming-bench summary scenarios={results.size} ok={okCount} fail={failCount}"
  pure (if failCount == 0 then 0 else 1)

def runCli (args : List String) : IO UInt32 := do
  match args with
  | node :: script :: tokens :: _ =>
      runBench node script tokens
  | _ => do
      IO.eprintln "usage: proxy-streaming-fixture <node-executable> <upstream-script> <tokens-json>"
      pure 2

end ProxyFixtureBench
