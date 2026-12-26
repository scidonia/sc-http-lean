/-
  # `TransportQuic` — client-side HTTP/3 over leanin-quic's `QuicDriver`

  This facade exposes the public surface of the standalone HTTP/3 client adapter:

  * `TransportQuic.Error` — typed, secret-free failures for configuration, owner-lane misuse,
    TLS/ALPN/certificate/handshake refusals, protocol refusals, cancellation, deadline, GOAWAY,
    stream reset/STOP_SENDING, connection close/loss, idle timeout, body bounds and unsupported
    requests.
  * `TransportQuic.TlsConfig`, `Limits`, `ClientConfig`, `RequestOptions`, `Request`,
    `RequestField` — configuration, limits, validation, and the small request value (plus
    `Request.ofHttp` for `Http.Request`, refusing `bodySource` typed).
  * `TransportQuic.ResponseHead`, `ResponseEvent`, `Observation` — response events and the
    read-only connection observation.
  * `TransportQuic.Client` — opaque owner-lane-bound client (`start`/`connect`, `openRequest`,
    `openHttpRequest`, `close`, `drain`, `shutdown`, `observation`).
  * `TransportQuic.RequestHandle` — per-request handle (`sendBody`, `finishBody`, `next?`,
    `cancel`, `setDeadline`).

  The adapter drives the pure `Http.H3.Connection` engine from `QuicDriver.SessionOptions.liveHook`
  over real QUIC/TLS 1.3 connections. It is not integrated into `Http.Client`, and
  `Http.Protocol.decide .http3` remains reserved.
-/
import TransportQuic.Error
import TransportQuic.Config
import TransportQuic.Client
