/-
  The pure `Http.Client` surface.

  This facade collects the client core that is a value rather than an effect: canonical-origin
  destination configuration with connection-level TLS/mTLS/verification settings and protocol
  strategy, the request builder, deterministic header merge with cross-origin credential
  stripping, and the lightweight defaults/profile view with pure destination-bound signing.

  It imports only pure modules; no runtime, socket, clock, or effect module is taken with it. The
  per-worker client adapters and `TransportStd` consume this surface, while connection and
  lifecycle state stay in those adapters.
-/
import Http.Client.Config
import Http.Client.Request
import Http.Client.HeaderPolicy
import Http.Client.Profile
import Http.Client.Signer
