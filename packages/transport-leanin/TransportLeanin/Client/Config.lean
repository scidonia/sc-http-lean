/-
  Connection and client configuration for the LeanIn client facade.

  `ConnectionConfig` and `PoolKey` live in `Client.Connection` so both this module and
  `Client.OriginPool` can share them without an import cycle. The standalone connection
  configuration lives in `Client.Standalone`; this module carries the multi-worker `Config`.
-/
import Http.Client.Profile
import Http.Client.Signer
import Http.Policy.Redirect
import Http.Policy.Retry
import Http.Telemetry
import Http.Wire.Types
import TransportLeanin.Client.Connection
import TransportLeanin.Client.OriginPool

namespace TransportLeanin.Client

open Http

/-- Configuration shared by the multi-worker client and its per-worker pools. -/
structure Config where
  /-- Connection-level configuration. -/
  connection : ConnectionConfig := {}
  /-- Retry policy applied by the session. -/
  retry : Http.Policy.Retry.Policy Nat := {}
  /-- Redirect hop limits. -/
  redirectLimits : Http.Policy.Redirect.Limits := {}
  /-- Whole-response body bound in octets. -/
  maxBodyBytes : Nat := Http.Wire.defaultMaxBodyBytes
  /-- The most HTTP/1.1 connections one worker opens per destination (the h2 connection is
  always one). -/
  maxConnections : Nat := 1
  /-- The bounded pending queue length per worker and destination. -/
  pendingLimit : Nat := 64
  /-- The finite drain deadline in milliseconds. -/
  drainDeadlineMs : Nat := 5000
  /-- Optional defaults/profile view applied per attempt and hop. -/
  profile : Option Http.Client.Profile := none
  /-- Optional destination-, body- and replay-aware request signer. -/
  signer : Option Http.Client.RequestSigner := none
  /-- Injected timestamp source for the signer context. -/
  now : IO Nat := pure 0
  /-- Optional shared origin pool. `none` keeps private per-worker state that is closed with
  this client; `some pool` shares refcounted per-worker entries keyed by `PoolKey`. -/
  pool : Option OriginPool := none
  /-- Observer-agnostic telemetry seam. The default is inert: no headers are prepared or
  injected, no callback has an effect, and the client's behavior and connection identity are
  unchanged. -/
  telemetry : Http.Telemetry.Observer := {}

end TransportLeanin.Client
