import TransportQuicBench.Support
import TransportQuicBench.Metrics
import TransportQuic
import QuicDriver
import Http.H3
import LeanIn

/-!
# HTTP/3 client benchmark driver

Drives the public `TransportQuic.Client` / `RequestHandle` surface over a real loopback QUIC/TLS
connection to the benchmark-owned peer in `Peer.lean`. Every arm opens its own connection except
`reuse-idle`, which deliberately reuses one connection. Connections use a live
`LeanIn.Runtime.Clock` so QUIC ACK/PTO/pacing timers progress during streaming; explicit request
deadlines and real idle windows are timed on that clock; wall latency and throughput use
`IO.monoNanosNow`; CPU and peak RSS come from `/proc/self`.

Measured values are recorded, never asserted. Each scenario validates response status and body
(content/exact bytes, streamed byte count and additive checksum, or echo byte-count decimal) and
counts failed requests; a nonzero failure count makes the executable exit nonzero.
-/

namespace TransportQuicBench

open TransportQuic

/-- Scenario registry in fixed emission order. -/
def allScenarios : List String :=
  ["handshake", "small-request", "concurrent", "large-body", "paused-backpressure",
   "upload-flow-control", "cancel-deadline-reset", "reuse-idle"]

/-- Client-side benchmark options. -/
structure ClientOptions where
  port : Nat := 0
  host : String := "localhost"
  caFile : String := ""
  clientCert : Option String := none
  clientKey : Option String := none
  scenarios : List String := allScenarios
  requests : Nat := 100
  largeMib : List Nat := [1, 4, 16]
  idleMs : Nat := 100
  round : Nat := 1
  warmup : Nat := 0
  pinStatus : String := "provisional"
  clkTck : Nat := 100

/-- Generous default client limits for the loopback arms; individual arms override the bounds
under test (`maxBufferedResponseBytes`, `sendBufferBytes`). -/
private def baseLimits : Limits :=
  { qpackMaxTableCapacity := 4096
    qpackBlockedStreams := 16
    maxFrameSize := 32768
    maxBufferedResponseBytes := 1048576
    maxPendingRequests := 512
    maxPendingOpens := 128
    sendBufferBytes := 16384
    idleTimeoutMs := 30000
    -- Bound the receive window so a fast server cannot overflow the loopback UDP socket buffer
    -- before the owner lane consumes and acknowledges each flight.
    maxData := 131072
    maxStreamData := 65536
    maxStreamsBidi := 256
    maxStreamsUni := 16 }

private def makeClientConfig (opts : ClientOptions) (clock : LeanIn.Runtime.Clock)
    (limits : Limits) : ClientConfig :=
  { remoteAddr := LeanIn.Runtime.loopback (UInt16.ofNat opts.port)
    clock := clock
    tls :=
      { host := opts.host
        caFile := some opts.caFile
        clientCertFile := opts.clientCert
        clientKeyFile := opts.clientKey }
    limits := limits }

private def requestFor (method path : String) : Request :=
  { method := method, scheme := "https", authority := "localhost", path := path }

private def getRequest (path : String) : Request := requestFor "GET" path

private def newHarnessClock : IOAsync (LeanIn.Runtime.HarnessClock × LeanIn.Runtime.Clock) := do
  let hc ← liftIO LeanIn.Runtime.HarnessClock.new
  pure (hc, LeanIn.Runtime.HarnessClock.clock hc)

/-! ## Response expectations and draining -/

private inductive Expectation where
  | exact (expected : ByteArray)
  | stream (total : Nat)
  | decimal (expected : Nat)
  | any

private def expectationNeedsCollected : Expectation → Bool
  | .exact _ => true
  | .decimal _ => true
  | _ => false

private def validateExpectation (expect : Expectation) (status bytes : Nat)
    (checksum : UInt64) (collected : ByteArray) : Bool :=
  if status != 200 then false
  else
    match expect with
    | .exact expected => collected == expected
    | .stream total => bytes == total && checksum == expectedBodyChecksum total
    | .decimal expected => collected == (toString expected).toUTF8
    | .any => true

/-- Drain one response handle to `.completed`, accumulating status, body octets, additive
checksum and (when requested) the collected body. -/
private partial def drainResponse (handle : RequestHandle) (fuel : Nat)
    (status bytes : Nat) (checksum : UInt64) (collected : ByteArray)
    (collect : Bool) (events : Nat) :
    IOAsync (Except String (Nat × Nat × UInt64 × ByteArray × Nat)) := do
  match fuel with
  | 0 => pure (.error "response event bound exceeded")
  | fuel + 1 =>
      match ← captureTransport (RequestHandle.next? handle) with
      | .error error => pure (.error error.describe)
      | .ok none => pure (.error "response ended before .completed")
      | .ok (some .completed) => pure (.ok (status, bytes, checksum, collected, events))
      | .ok (some (.head head)) =>
          let status := if status == 0 then head.status else status
          drainResponse handle fuel status bytes checksum collected collect (events + 1)
      | .ok (some (.data chunk)) =>
          let checksum := checksumChunk checksum chunk
          let bytes := bytes + chunk.size
          let collected := if collect then collected ++ chunk else collected
          drainResponse handle fuel status bytes checksum collected collect (events + 1)
      | .ok (some (.trailers _)) =>
          drainResponse handle fuel status bytes checksum collected collect (events + 1)

/-- Drain a response and validate it; returns `(valid, receivedBodyBytes)`. -/
private def drainAndCheck (handle : RequestHandle) (expect : Expectation) :
    IOAsync (Bool × Nat) := do
  match ← drainResponse handle 2_000_000 0 0 0 ByteArray.empty
      (expectationNeedsCollected expect) 0 with
  | .error message =>
      liftIO (IO.eprintln s!"diag drain failed: {message}")
      pure (false, 0)
  | .ok (status, bytes, checksum, collected, _events) =>
      let ok := validateExpectation expect status bytes checksum collected
      if !ok then
        liftIO (IO.eprintln s!"diag validation failed status={status} bytes={bytes} checksum={checksum}")
      pure (ok, bytes)

/-- Drain a streamed response while optionally stopping as soon as the first DATA chunk is
seen (`stopAfterFirstData`). Returns status, byte count, checksum, and whether `.completed`
was reached. -/
private partial def drainStreamState (handle : RequestHandle) (fuel : Nat)
    (status bytes : Nat) (checksum : UInt64) (stopAfterFirstData sawData : Bool) :
    IOAsync (Except String (Nat × Nat × UInt64 × Bool)) := do
  match fuel with
  | 0 => pure (.error "response event bound exceeded")
  | fuel + 1 =>
      match ← captureTransport (RequestHandle.next? handle) with
      | .error error =>
          liftIO (IO.eprintln s!"diag stream next failed: {error.describe}")
          pure (.error error.describe)
      | .ok none => pure (.error "response ended before .completed")
      | .ok (some .completed) => pure (.ok (status, bytes, checksum, true))
      | .ok (some (.head head)) =>
          let status := if status == 0 then head.status else status
          drainStreamState handle fuel status bytes checksum stopAfterFirstData sawData
      | .ok (some (.data chunk)) =>
          let checksum := checksumChunk checksum chunk
          let bytes := bytes + chunk.size
          if stopAfterFirstData && !sawData then
            pure (.ok (status, bytes, checksum, false))
          else
            drainStreamState handle fuel status bytes checksum stopAfterFirstData sawData
      | .ok (some (.trailers _)) =>
          drainStreamState handle fuel status bytes checksum stopAfterFirstData sawData

/-- Measure one request from just before `openRequest` until its terminal event. -/
private def timedRequest (client : Client) (request : Request) (options : RequestOptions)
    (expect : Expectation) : IOAsync (Bool × Nat × Nat) := do
  let t0 ← liftIO IO.monoNanosNow
  match ← captureTransport (Client.openRequest client request options) with
  | .error _ =>
      let t1 ← liftIO IO.monoNanosNow
      pure (false, 0, t1 - t0)
  | .ok handle =>
      let (ok, bytes) ← drainAndCheck handle expect
      let t1 ← liftIO IO.monoNanosNow
      pure (ok, bytes, t1 - t0)

/-- Connect and time the connection handshake (wall nanoseconds). -/
private def connectTimed (opts : ClientOptions) (clock : LeanIn.Runtime.Clock)
    (limits : Limits) : IOAsync (Except TransportQuic.Error Client × Nat) := do
  let t0 ← liftIO IO.monoNanosNow
  match ← captureTransport (Client.start (makeClientConfig opts clock limits)) with
  | .ok client =>
      let t1 ← liftIO IO.monoNanosNow
      pure (.ok client, t1 - t0)
  | .error error =>
      let t1 ← liftIO IO.monoNanosNow
      liftIO (IO.eprintln s!"diag connect failed: {error.describe}")
      pure (.error error, t1 - t0)

private def failedConnectionRow (opts : ClientOptions) (scenario arm : String)
    (concurrency requests : Nat) (handshakeNs : Nat) : RowData :=
  { round := opts.round
    scenario := scenario
    arm := arm
    concurrency := concurrency
    requests := requests
    completed := 0
    failed := requests
    wallNs := 0
    p50Us := 0
    p99Us := 0
    handshakeUs := nsToUs handshakeNs
    connections := 0
    handshakes := 0
    clientCpuTicks := 0
    clientRssPeakKib := 0
    pinStatus := opts.pinStatus }

private def finishRow (opts : ClientOptions) (scenario arm : String) (concurrency : Nat)
    (requests completed failed cancelled deadlineExceeded reset : Nat)
    (bodyBytes uploadBytes wallNs : Nat) (durations : List Nat) (handshakeNs : Nat)
    (connections handshakes cpuTicks rssPeak : Nat) : RowData :=
  { round := opts.round
    scenario := scenario
    arm := arm
    concurrency := concurrency
    requests := requests
    completed := completed
    failed := failed
    cancelled := cancelled
    deadlineExceeded := deadlineExceeded
    reset := reset
    bodyBytes := bodyBytes
    uploadBytes := uploadBytes
    wallNs := wallNs
    p50Us := nsToUs (percentile durations 50)
    p99Us := nsToUs (percentile durations 99)
    handshakeUs := nsToUs handshakeNs
    connections := connections
    handshakes := handshakes
    clientCpuTicks := cpuTicks
    clientRssPeakKib := rssPeak
    pinStatus := opts.pinStatus }

/-! ## handshake -/

private def handshakeProgram (opts : ClientOptions) : IOAsync (List RowData) := do
  let (_, clock) ← newHarnessClock
  let cpu0 ← liftIO selfCpuTicks
  let wall0 ← liftIO IO.monoNanosNow
  let mut durations : List Nat := []
  let mut completed := 0
  let mut failed := 0
  for _ in [0:opts.requests] do
    let t0 ← liftIO IO.monoNanosNow
    match ← captureTransport (Client.start (makeClientConfig opts clock baseLimits)) with
    | .ok client =>
        let t1 ← liftIO IO.monoNanosNow
        durations := (t1 - t0) :: durations
        match ← captureTransport (Client.shutdown client) with
        | .ok () => completed := completed + 1
        | .error _ => failed := failed + 1
    | .error error =>
        let t1 ← liftIO IO.monoNanosNow
        durations := (t1 - t0) :: durations
        liftIO (IO.eprintln s!"diag handshake failed: {error.describe}")
        failed := failed + 1
  let wall1 ← liftIO IO.monoNanosNow
  let cpu1 ← liftIO selfCpuTicks
  let rss ← liftIO selfRssPeakKib
  let p50 := nsToUs (percentile durations 50)
  let p99 := nsToUs (percentile durations 99)
  pure [{ round := opts.round
          scenario := "handshake"
          arm := "handshake"
          concurrency := 1
          requests := opts.requests
          completed := completed
          failed := failed
          wallNs := wall1 - wall0
          p50Us := p50
          p99Us := p99
          handshakeUs := p50
          connections := completed
          handshakes := completed
          clientCpuTicks := cpu1 - cpu0
          clientRssPeakKib := rss
          pinStatus := opts.pinStatus }]

/-! ## small-request -/

private def smallProgram (opts : ClientOptions) : IOAsync (List RowData) := do
  let (_, clock) ← newHarnessClock
  let (conn, hsNs) ← connectTimed opts clock baseLimits
  match conn with
  | .error _ =>
      pure [failedConnectionRow opts "small-request" "small" 1 opts.requests hsNs]
  | .ok client =>
      let cpu0 ← liftIO selfCpuTicks
      let wall0 ← liftIO IO.monoNanosNow
      let mut durations : List Nat := []
      let mut completed := 0
      let mut failed := 0
      let mut bodyBytes := 0
      for _ in [0:opts.requests] do
        let (ok, bytes, dur) ← timedRequest client (getRequest "/small") {} (.exact smallBody)
        durations := dur :: durations
        bodyBytes := bodyBytes + bytes
        if ok then completed := completed + 1 else failed := failed + 1
      let wall1 ← liftIO IO.monoNanosNow
      let cpu1 ← liftIO selfCpuTicks
      let rss ← liftIO selfRssPeakKib
      let _ ← captureTransport (Client.shutdown client)
      pure [finishRow opts "small-request" "small" 1 opts.requests completed failed 0 0 0
        bodyBytes 0 (wall1 - wall0) durations hsNs 1 1 (cpu1 - cpu0) rss]

/-! ## concurrent -/

private structure Counter where
  state : Std.Mutex Nat

private def Counter.new : IO Counter := do
  pure { state := ← Std.Mutex.new 0 }

private def Counter.next (counter : Counter) : IO Nat :=
  counter.state.atomically do
    let value ← get
    set (value + 1)
    pure value

private structure TaskResult where
  completed : Nat := 0
  failed : Nat := 0
  bodyBytes : Nat := 0
  durations : List Nat := []

private partial def concurrentLoop (client : Client) (counter : Counter) (total : Nat)
    (result : TaskResult) : IOAsync TaskResult := do
  let index ← liftIO counter.next
  if index >= total then pure result
  else
    let (ok, bytes, dur) ← timedRequest client (getRequest "/small") {} (.exact smallBody)
    let result :=
      { result with
        completed := if ok then result.completed + 1 else result.completed
        failed := if ok then result.failed else result.failed + 1
        bodyBytes := result.bodyBytes + bytes
        durations := dur :: result.durations }
    concurrentLoop client counter total result

private def concurrentArm (opts : ClientOptions) (clock : LeanIn.Runtime.Clock)
    (k : Nat) : IOAsync (List RowData) := do
  let arm := s!"c{k}"
  let (conn, hsNs) ← connectTimed opts clock baseLimits
  match conn with
  | .error _ =>
      pure [failedConnectionRow opts "concurrent" arm k opts.requests hsNs]
  | .ok client =>
      let cpu0 ← liftIO selfCpuTicks
      let wall0 ← liftIO IO.monoNanosNow
      let counter ← liftIO Counter.new
      let mut tasks : List (LeanIn.Task.Task (Except IO.Error TaskResult)) := []
      for _ in [0:k] do
        let task ← spawnAsync (concurrentLoop client counter opts.requests {})
        tasks := task :: tasks
      let mut completed := 0
      let mut failed := 0
      let mut bodyBytes := 0
      let mut durations : List Nat := []
      for task in tasks do
        let result ← awaitAsync task
        completed := completed + result.completed
        failed := failed + result.failed
        bodyBytes := bodyBytes + result.bodyBytes
        durations := result.durations ++ durations
      let wall1 ← liftIO IO.monoNanosNow
      let cpu1 ← liftIO selfCpuTicks
      let rss ← liftIO selfRssPeakKib
      let _ ← captureTransport (Client.shutdown client)
      pure [finishRow opts "concurrent" arm k opts.requests completed failed 0 0 0
        bodyBytes 0 (wall1 - wall0) durations hsNs 1 1 (cpu1 - cpu0) rss]

private def concurrentProgram (opts : ClientOptions) : IOAsync (List RowData) := do
  let (_, clock) ← newHarnessClock
  let mut rows : List RowData := []
  for k in [1, 4, 16, 32] do
    let armRows ← concurrentArm opts clock k
    rows := rows ++ armRows
  pure rows

/-! ## large-body -/

private def largeArm (opts : ClientOptions) (clock : LeanIn.Runtime.Clock)
    (mib : Nat) : IOAsync (List RowData) := do
  let arm := s!"{mib}mib"
  let total := mib * 1024 * 1024
  let (conn, hsNs) ← connectTimed opts clock baseLimits
  match conn with
  | .error _ =>
      pure [failedConnectionRow opts "large-body" arm 1 1 hsNs]
  | .ok client =>
      let cpu0 ← liftIO selfCpuTicks
      let wall0 ← liftIO IO.monoNanosNow
      let path := s!"/stream?bytes={total}&chunk=32760"
      let t0 ← liftIO IO.monoNanosNow
      let openResult ← captureTransport (Client.openRequest client (getRequest path) {})
      let (ok, bytes) ←
        match openResult with
        | .error error =>
            liftIO (IO.eprintln s!"diag large open failed: {error.describe}")
            pure (false, 0)
        | .ok handle =>
            match ← drainResponse handle 2_000_000 0 0 0 ByteArray.empty false 0 with
            | .error message =>
                liftIO (IO.eprintln s!"diag large drain error: {message}")
                pure (false, 0)
            | .ok (status, bytes, checksum, _collected, _events) =>
                pure (validateExpectation (.stream total) status bytes checksum ByteArray.empty,
                  bytes)
      let t1 ← liftIO IO.monoNanosNow
      let cpu1 ← liftIO selfCpuTicks
      let rss ← liftIO selfRssPeakKib
      let _ ← captureTransport (Client.shutdown client)
      pure [finishRow opts "large-body" arm 1 1 (if ok then 1 else 0) (if ok then 0 else 1)
        0 0 0 bytes 0 (t1 - wall0) [t1 - t0] hsNs 1 1 (cpu1 - cpu0) rss]

private def largeProgram (opts : ClientOptions) : IOAsync (List RowData) := do
  let (_, clock) ← newHarnessClock
  let mut rows : List RowData := []
  for mib in opts.largeMib do
    let armRows ← largeArm opts clock mib
    rows := rows ++ armRows
  pure rows

/-! ## paused-backpressure -/

private def pausedProgram (opts : ClientOptions) : IOAsync (List RowData) := do
  let clock ← liftIO newShiftedLiveClock
  let limits :=
    { baseLimits with
      maxBufferedResponseBytes := 98304
      maxStreamData := 65536
      maxData := 131072 }
  let (conn, hsNs) ← connectTimed opts clock limits
  match conn with
  | .error _ =>
      pure [failedConnectionRow opts "paused-backpressure" "paused" 1 2 hsNs]
  | .ok client =>
      let total := 4 * 1024 * 1024
      let path := s!"/stream?bytes={total}&chunk=32760"
      let largeStart ← liftIO IO.monoNanosNow
      match ← captureTransport (Client.openRequest client (getRequest path) {}) with
      | .error _ =>
          let _ ← captureTransport (Client.shutdown client)
          pure [failedConnectionRow opts "paused-backpressure" "paused" 1 2 hsNs]
      | .ok handle =>
          let cpu0 ← liftIO selfCpuTicks
          let wall0 ← liftIO IO.monoNanosNow
          let firstDrain ← drainStreamState handle 2_000_000 0 0 0 true false
          let (largeReadFailed, largeStatus, largeBytes, largeChecksum, largeCompleted) ←
            match firstDrain with
            | .error _ => pure (true, 0, 0, (0 : UInt64), false)
            | .ok (status, bytes, checksum, completed) =>
                pure (false, status, bytes, checksum, completed)
          -- Sibling /small while the large consumer is paused.
          let (sibOk, sibBytes, sibDur) ← timedRequest client (getRequest "/small") {}
            (.exact smallBody)
          -- Keep the consumer paused on the live clock while the driver ingests inbound data
          -- until the bounded response buffer (and QUIC receive credit) stops the peer.
          sleepMilliseconds clock 5
          let obs ← liftIO (Client.observation client)
          let pausedBuffered := obs.bufferedResponseBytes
          let bounded : Bool := decide (pausedBuffered ≤ limits.maxBufferedResponseBytes)
          liftIO (IO.eprintln
            s!"diag paused-backpressure buffered_response_bytes={pausedBuffered} limit={limits.maxBufferedResponseBytes} bounded={if bounded then "true" else "false"}")
          let (largeFailed, largeStatus, largeBytes, largeChecksum, largeCompleted) ←
            if !largeCompleted && !largeReadFailed then
              let resumeDrain ← drainStreamState handle 2_000_000 largeStatus largeBytes
                largeChecksum false false
              match resumeDrain with
              | .error _ => pure (true, largeStatus, largeBytes, largeChecksum, false)
              | .ok (status, bytes, checksum, completed) =>
                  pure (false, status, bytes, checksum, completed)
            else
              pure (largeReadFailed, largeStatus, largeBytes, largeChecksum, largeCompleted)
          let largeEnd ← liftIO IO.monoNanosNow
          let largeOk := !largeFailed && largeCompleted &&
            validateExpectation (.stream total) largeStatus largeBytes largeChecksum ByteArray.empty
          let completed := (if largeOk then 1 else 0) + (if sibOk then 1 else 0)
          let failed := 2 - completed
          let wall1 ← liftIO IO.monoNanosNow
          let cpu1 ← liftIO selfCpuTicks
          let rss ← liftIO selfRssPeakKib
          let _ ← captureTransport (Client.shutdown client)
          pure [finishRow opts "paused-backpressure" "paused" 1 2 completed failed 0 0 0
            (largeBytes + sibBytes) 0 (wall1 - wall0)
            [largeEnd - largeStart, sibDur] hsNs 1 1 (cpu1 - cpu0) rss]

/-! ## upload-flow-control -/

private partial def sendChunkRetry (clock : LeanIn.Runtime.Clock) (handle : RequestHandle)
    (bytes : ByteArray) (attempts : Nat) (retries : Nat) : IOAsync (Except String Nat) := do
  match attempts with
  | 0 =>
      liftIO (IO.eprintln "diag upload send retries exhausted")
      pure (.error "upload send retries exhausted")
  | attempts + 1 =>
      match ← captureTransport (RequestHandle.sendBody handle bytes false) with
      | .ok () => pure (.ok retries)
      | .error (.bodyTooLarge _) =>
          sleepMilliseconds clock 1
          sendChunkRetry clock handle bytes attempts (retries + 1)
      | .error error =>
          liftIO (IO.eprintln s!"diag upload send error: {error.describe}")
          pure (.error error.describe)

private def uploadOne (clock : LeanIn.Runtime.Clock) (client : Client) :
    IOAsync (Bool × Nat × Nat × Nat) := do
  -- returns (ok, uploadBytesAccepted, retries, durationNs)
  let t0 ← liftIO IO.monoNanosNow
  let request := requestFor "POST" "/echo"
  match ← captureTransport (Client.openRequest client
      { request with incrementalBody := true } {}) with
  | .error _ =>
      let t1 ← liftIO IO.monoNanosNow
      pure (false, 0, 0, t1 - t0)
  | .ok handle =>
      let chunkSize := 1024
      let chunkCount := 32
      let mut uploaded := 0
      let mut retries := 0
      let mut ok := true
      let mut index := 0
      while index < chunkCount && ok do
        let chunk := bodyChunk (index * chunkSize) chunkSize
        match ← sendChunkRetry clock handle chunk 4096 0 with
        | .ok used =>
            retries := retries + used
            uploaded := uploaded + chunk.size
        | .error _ => ok := false
        index := index + 1
      if ok then
        match ← captureTransport (RequestHandle.finishBody handle) with
        | .error error =>
            liftIO (IO.eprintln s!"diag upload finish error: {error.describe}")
            ok := false
        | .ok () =>
            let (responseOk, _) ← drainAndCheck handle (.decimal (chunkCount * chunkSize))
            ok := responseOk
      else
        liftIO (IO.eprintln s!"diag upload stopped at chunk={index} uploaded={uploaded} retries={retries}")
      let t1 ← liftIO IO.monoNanosNow
      pure (ok, uploaded, retries, t1 - t0)

private def uploadProgram (opts : ClientOptions) : IOAsync (List RowData) := do
  let clock ← liftIO newShiftedLiveClock
  let limits := { baseLimits with sendBufferBytes := 2048 }
  let (conn, hsNs) ← connectTimed opts clock limits
  match conn with
  | .error _ =>
      pure [failedConnectionRow opts "upload-flow-control" "upload" 1 opts.requests hsNs]
  | .ok client =>
      let cpu0 ← liftIO selfCpuTicks
      let wall0 ← liftIO IO.monoNanosNow
      let mut durations : List Nat := []
      let mut completed := 0
      let mut failed := 0
      let mut uploadBytes := 0
      let mut retries := 0
      for _ in [0:opts.requests] do
        let (ok, uploaded, retried, dur) ← uploadOne clock client
        durations := dur :: durations
        uploadBytes := uploadBytes + uploaded
        retries := retries + retried
        if ok then completed := completed + 1 else failed := failed + 1
      let wall1 ← liftIO IO.monoNanosNow
      let cpu1 ← liftIO selfCpuTicks
      let rss ← liftIO selfRssPeakKib
      liftIO (IO.eprintln s!"diag upload-flow-control upload_retries={retries}")
      let _ ← captureTransport (Client.shutdown client)
      pure [finishRow opts "upload-flow-control" "upload" 1 opts.requests completed failed
        0 0 0 0 uploadBytes (wall1 - wall0) durations hsNs 1 1 (cpu1 - cpu0) rss]

/-! ## cancel-deadline-reset -/

private inductive CancelArm where
  | cancel
  | deadline
  | reset

private def cancelArmName : CancelArm → String
  | .cancel => "cancel"
  | .deadline => "deadline"
  | .reset => "reset"

private def cancelArmProgram (opts : ClientOptions) (arm : CancelArm) :
    IOAsync (List RowData) := do
  let (hc, clock) ← newHarnessClock
  let (conn, hsNs) ← connectTimed opts clock baseLimits
  match conn with
  | .error _ =>
      pure [failedConnectionRow opts "cancel-deadline-reset" (cancelArmName arm) 1
        opts.requests hsNs]
  | .ok client =>
      let cpu0 ← liftIO selfCpuTicks
      let wall0 ← liftIO IO.monoNanosNow
      let mut durations : List Nat := []
      let mut completed := 0
      let mut failed := 0
      let mut cancelled := 0
      let mut deadlineExceeded := 0
      let mut reset := 0
      for _ in [0:opts.requests] do
        let t0 ← liftIO IO.monoNanosNow
        match arm with
        | .cancel =>
            match ← captureTransport (Client.openRequest client (getRequest "/hold") {}) with
            | .error _ =>
                let t1 ← liftIO IO.monoNanosNow
                durations := (t1 - t0) :: durations
                failed := failed + 1
            | .ok handle =>
                let cancelResult ← captureTransport (RequestHandle.cancel handle)
                match cancelResult with
                | .error _ =>
                    let t1 ← liftIO IO.monoNanosNow
                    durations := (t1 - t0) :: durations
                    failed := failed + 1
                | .ok () =>
                    let nextResult ← captureTransport (RequestHandle.next? handle)
                    let t1 ← liftIO IO.monoNanosNow
                    durations := (t1 - t0) :: durations
                    match nextResult with
                    | .error .streamCancelled =>
                        cancelled := cancelled + 1
                        completed := completed + 1
                    | _ => failed := failed + 1
        | .deadline =>
            let now ← liftIO (LeanIn.Runtime.HarnessClock.now hc)
            let deadline := now + 50_000_000
            match ← captureTransport (Client.openRequest client (getRequest "/hold")
                { deadline := some deadline }) with
            | .error _ =>
                let t1 ← liftIO IO.monoNanosNow
                durations := (t1 - t0) :: durations
                failed := failed + 1
            | .ok handle =>
                driveClock hc clock deadline
                let nextResult ← captureTransport (RequestHandle.next? handle)
                let t1 ← liftIO IO.monoNanosNow
                durations := (t1 - t0) :: durations
                match nextResult with
                | .error .deadline =>
                    deadlineExceeded := deadlineExceeded + 1
                    completed := completed + 1
                | _ => failed := failed + 1
        | .reset =>
            match ← captureTransport (Client.openRequest client (getRequest "/reset") {}) with
            | .error _ =>
                let t1 ← liftIO IO.monoNanosNow
                durations := (t1 - t0) :: durations
                failed := failed + 1
            | .ok handle =>
                let nextResult ← captureTransport (RequestHandle.next? handle)
                let t1 ← liftIO IO.monoNanosNow
                durations := (t1 - t0) :: durations
                match nextResult with
                | .error (.streamReset code) =>
                    if code == 0x105 then
                      reset := reset + 1
                      completed := completed + 1
                    else failed := failed + 1
                | _ => failed := failed + 1
      let wall1 ← liftIO IO.monoNanosNow
      let cpu1 ← liftIO selfCpuTicks
      let rss ← liftIO selfRssPeakKib
      let _ ← captureTransport (Client.shutdown client)
      pure [finishRow opts "cancel-deadline-reset" (cancelArmName arm) 1 opts.requests
        completed failed cancelled deadlineExceeded reset 0 0 (wall1 - wall0) durations hsNs
        1 1 (cpu1 - cpu0) rss]

/-! ## reuse-idle -/

private def reuseProgram (opts : ClientOptions) : IOAsync (List RowData) := do
  let (hc, clock) ← newHarnessClock
  let (conn, hsNs) ← connectTimed opts clock baseLimits
  match conn with
  | .error _ =>
      pure [failedConnectionRow opts "reuse-idle" "reuse" 1 opts.requests hsNs]
  | .ok client =>
      let cpu0 ← liftIO selfCpuTicks
      let wall0 ← liftIO IO.monoNanosNow
      let mut durations : List Nat := []
      let mut completed := 0
      let mut failed := 0
      let mut bodyBytes := 0
      let firstCount := if opts.requests > 1 then opts.requests / 2 else 0
      for _ in [0:firstCount] do
        let (ok, bytes, dur) ← timedRequest client (getRequest "/small") {} (.exact smallBody)
        durations := dur :: durations
        bodyBytes := bodyBytes + bytes
        if ok then completed := completed + 1 else failed := failed + 1
      let now ← liftIO (LeanIn.Runtime.HarnessClock.now hc)
      let target := now + opts.idleMs * 1_000_000
      let _ ← liftIO (BaseIO.toIO (LeanIn.Runtime.HarnessClock.schedule hc target (pure ())))
      driveClock hc clock target
      for _ in [0:opts.requests - firstCount] do
        let (ok, bytes, dur) ← timedRequest client (getRequest "/small") {} (.exact smallBody)
        durations := dur :: durations
        bodyBytes := bodyBytes + bytes
        if ok then completed := completed + 1 else failed := failed + 1
      let wall1 ← liftIO IO.monoNanosNow
      let cpu1 ← liftIO selfCpuTicks
      let rss ← liftIO selfRssPeakKib
      let _ ← captureTransport (Client.shutdown client)
      pure [finishRow opts "reuse-idle" "reuse" 1 opts.requests completed failed 0 0 0
        bodyBytes 0 (wall1 - wall0) durations hsNs 1 1 (cpu1 - cpu0) rss]

/-! ## Scenario dispatch -/

private def runRowProgram (name : String) (program : IOAsync (List RowData))
    (fallback : List RowData) : IO (List RowData) := do
  match ← runScenarioIO name program with
  | .ok rows => pure rows
  | .error message =>
      IO.eprintln s!"diag {name}: {message}"
      pure fallback

private def fallbackRows (opts : ClientOptions) (scenario : String) :
    List RowData :=
  match scenario with
  | "handshake" =>
      [failedConnectionRow opts "handshake" "handshake" 1 opts.requests 0]
  | "small-request" =>
      [failedConnectionRow opts "small-request" "small" 1 opts.requests 0]
  | "concurrent" =>
      [1, 4, 16, 32].map fun k =>
        failedConnectionRow opts "concurrent" s!"c{k}" k opts.requests 0
  | "large-body" =>
      opts.largeMib.map fun mib =>
        failedConnectionRow opts "large-body" s!"{mib}mib" 1 1 0
  | "paused-backpressure" =>
      [failedConnectionRow opts "paused-backpressure" "paused" 1 2 0]
  | "upload-flow-control" =>
      [failedConnectionRow opts "upload-flow-control" "upload" 1 opts.requests 0]
  | "cancel-deadline-reset" =>
      ["cancel", "deadline", "reset"].map fun arm =>
        failedConnectionRow opts "cancel-deadline-reset" arm 1 opts.requests 0
  | "reuse-idle" =>
      [failedConnectionRow opts "reuse-idle" "reuse" 1 opts.requests 0]
  | _ => []

/-- Run one selected scenario and return its rows (one per arm). -/
def runScenario (opts : ClientOptions) (scenario : String) : IO (List RowData) := do
  match scenario with
  | "handshake" =>
      runRowProgram scenario (handshakeProgram opts) (fallbackRows opts scenario)
  | "small-request" =>
      runRowProgram scenario (smallProgram opts) (fallbackRows opts scenario)
  | "concurrent" =>
      runRowProgram scenario (concurrentProgram opts) (fallbackRows opts scenario)
  | "large-body" =>
      runRowProgram scenario (largeProgram opts) (fallbackRows opts scenario)
  | "paused-backpressure" =>
      runRowProgram scenario (pausedProgram opts) (fallbackRows opts scenario)
  | "upload-flow-control" =>
      runRowProgram scenario (uploadProgram opts) (fallbackRows opts scenario)
  | "cancel-deadline-reset" =>
      let mut rows : List RowData := []
      for arm in [CancelArm.cancel, CancelArm.deadline, CancelArm.reset] do
        let armRows ← runRowProgram s!"cancel-deadline-reset:{cancelArmName arm}"
          (cancelArmProgram opts arm)
          [failedConnectionRow opts "cancel-deadline-reset" (cancelArmName arm) 1
            opts.requests 0]
        rows := rows ++ armRows
      pure rows
  | "reuse-idle" =>
      runRowProgram scenario (reuseProgram opts) (fallbackRows opts scenario)
  | _ => pure []

/-- Run every selected scenario once and render its rows. The returned failure count is the
sum of every row's `failed` field. -/
def runClientPass (opts : ClientOptions) : IO (List String × Nat) := do
  let mut rows : List RowData := []
  for scenario in opts.scenarios do
    let scenarioRows ← runScenario opts scenario
    rows := rows ++ scenarioRows
  let lines := rows.map (fun row => renderRow row opts.clkTck)
  let failures := rows.foldl (fun acc row => acc + row.failed) 0
  pure (lines, failures)

end TransportQuicBench
