/-
  The LeanIn adapter client facade.

  Importing this module exposes the client error and configuration vocabulary
  (`TransportLeanin.Client.Error`, `TransportLeanin.Client.Config`) and the worker-bound
  standalone client (`TransportLeanin.Client.Standalone` and its `Config`, `StreamHandle`).
  No `Subclient` declaration exists. The package root does not re-export this module; callers
  import `TransportLeanin.Client` directly.
-/
import TransportLeanin.Client.Error
import TransportLeanin.Client.Config
import TransportLeanin.Client.Standalone
