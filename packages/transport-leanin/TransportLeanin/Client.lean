/-
  The LeanIn adapter client facade.

  Importing this module exposes the client error and configuration vocabulary
  (`TransportLeanin.Client.Error`, `TransportLeanin.Client.Config`), the multi-worker
  `Client` (`TransportLeanin.Client.Client`), the opt-in shared `OriginPool`
  (`TransportLeanin.Client.OriginPool`), the worker-bound standalone client
  (`TransportLeanin.Client.Standalone` and its `Config`) and the owner-bound
  `StreamHandle` (`TransportLeanin.Client.StreamHandle`). No `Subclient` declaration exists.
  The package root does not re-export this module; callers import `TransportLeanin.Client`
  directly.
-/
import TransportLeanin.Client.Error
import TransportLeanin.Client.Config
import TransportLeanin.Client.CallOptions
import TransportLeanin.Client.OriginPool
import TransportLeanin.Client.Stream
import TransportLeanin.Client.Standalone
import TransportLeanin.Client.Facade
