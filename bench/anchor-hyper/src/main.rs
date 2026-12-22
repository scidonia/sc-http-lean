// Anchor HTTP server and client anchor in hyper 1.x on Tokio.
//
// Server role (default): serves the fixed 200-byte body on loopback with http1
// or cleartext h2c (prior knowledge), prints `PORT <n>` and one
// `serve-server runtime=<single|multi> workers=<n> declared_workers=<n|auto>`
// line before serving, and exits 0 when stdin reaches EOF. The default request
// handling and default unsized multi-thread Tokio runtime are unchanged.
// `--runtime single` selects the current-thread runtime; `--runtime multi
// --tokio-workers <n>` selects an explicit multi-thread worker count.
// Behind `--workload` the peer also serves the focused client-performance
// workloads; `--max-streams` sets the H2 advertised SETTINGS_MAX_CONCURRENT_STREAMS.
//
// Client role (`--role client`): explicit single-thread (current_thread) or
// multi-thread Tokio runtime, fixed-duration same-process warmup and measured
// windows, connection/stream caps, and one keyed `cperf-client` row on stdout.
//
// Workload definitions (shared with bench/anchor-node/client.mjs):
//   fixed/default : GET `/` -> 200 fixed 200-byte body (reference body)
//   bodyless      : GET `/` -> 200 with Content-Length 0
//   small         : GET `/` -> 200 fixed 200-byte body
//   upload        : POST `/` body is 4096 bytes, byte k = k % 251; peer
//                   validates the body and returns 200 fixed 200-byte body
//   streaming     : GET `/` -> 8 x 512 B chunks, chunk i is 512 copies of
//                   0x41+i (offset k -> 0x41 + floor(k/512)); H1 chunked/H2 DATA
//   duplex (h2)   : POST `/` request body is 8 x 512 B chunks, chunk i is 512
//                   copies of 0x31+i; response is 8 x 512 B chunks, chunk i is
//                   512 copies of 0x71+i; both sides stream and validate
//   subscription  : (h2) GET `/` -> 8 x 512 B message chunks, chunk i is 512
//                   copies of 0x61+i
//   backpressure  : GET `/` -> 262144 bytes in 512 B chunks, byte k = k % 251
//                   (H1 chunked reads and H2 flow control)
//   handshake     : client workload only; bodyless request with `--handshake
//                   cold` opening a fresh connection/session per operation or
//                   `reuse` over retained connections
//
// Row schema (one line, shared with bench/anchor-node/client.mjs):
//   cperf-client client=hyper|node protocol=<h1|h2> workload=<name>
//     runtime=<single|multi> workers=<n> declared_workers=<n>
//     connections=<n> max_connections=<default|n> m=<n> concurrency=<n>
//     pending_limit=<n> handshake=<cold|reuse|none>
//     warmup_s=<f.3> measure_s=<f.3> wall_s=<f.3>
//     completed=<n> failed=<n> busy=0 req_s=<f.3> p50_ns=<n> p99_ns=<n>
// `wall_s` is the measured-window wall seconds (warmup end through the end of
// the measured loops). When `ANCHOR_METRICS_DIR` is set non-empty, the client
// writes `<dir>/<pid>.metrics` with window_cpu_s, pre_window_cpu_s,
// total_cpu_s, total_wall_s and measure_wall_s before printing the row.
// The row is printed after the measured window; the process then waits for
// stdin EOF before exiting (nonzero when any operation failed) so the
// orchestrator can sample process CPU before releasing stdin.
use std::convert::Infallible;
use std::io::Write;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use http_body_util::BodyExt as _;
use hyper::body::{Body, Bytes, Frame, Incoming, SizeHint};
use hyper::client::conn::{http1 as client_http1, http2 as client_http2};
use hyper::header::{HeaderValue, CONTENT_LENGTH};
use hyper::server::conn::{http1 as server_http1, http2 as server_http2};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Semaphore};

const FIXED_BODY_SIZE: usize = 200;
const BODY_PREFIX: &str = "sc-http-lean bench-serving fixed 200-byte response body ";
const CHUNK_SIZE: usize = 512;
const CHUNK_COUNT: usize = 8;
const UPLOAD_SIZE: usize = 4096;
const BACKPRESSURE_SIZE: usize = 256 * 1024;
const PATTERN_MOD: usize = 251;

const STREAMING_BASE: u8 = 0x41; // 'A'..'H'
const SUBSCRIPTION_BASE: u8 = 0x61; // 'a'..'h'
const DUPLEX_REQUEST_BASE: u8 = 0x31; // '1'..'8'
const DUPLEX_RESPONSE_BASE: u8 = 0x71; // 'q'..'x'

#[derive(Clone, Copy, PartialEq, Eq)]
enum Proto {
    H1,
    H2,
}

impl Proto {
    fn as_str(self) -> &'static str {
        match self {
            Proto::H1 => "h1",
            Proto::H2 => "h2",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Server,
    Client,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ServerWorkload {
    Fixed,
    Bodyless,
    Small,
    Upload,
    Streaming,
    Duplex,
    Subscription,
    Backpressure,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ClientWorkload {
    Bodyless,
    Small,
    Upload,
    Streaming,
    Duplex,
    Subscription,
    Handshake,
    Backpressure,
}

impl ClientWorkload {
    fn as_str(self) -> &'static str {
        match self {
            ClientWorkload::Bodyless => "bodyless",
            ClientWorkload::Small => "small",
            ClientWorkload::Upload => "upload",
            ClientWorkload::Streaming => "streaming",
            ClientWorkload::Duplex => "duplex",
            ClientWorkload::Subscription => "subscription",
            ClientWorkload::Handshake => "handshake",
            ClientWorkload::Backpressure => "backpressure",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HandshakeMode {
    None,
    Cold,
    Reuse,
}

impl HandshakeMode {
    fn as_str(self) -> &'static str {
        match self {
            HandshakeMode::None => "none",
            HandshakeMode::Cold => "cold",
            HandshakeMode::Reuse => "reuse",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RuntimeKind {
    Single,
    Multi,
}

impl RuntimeKind {
    fn as_str(self) -> &'static str {
        match self {
            RuntimeKind::Single => "single",
            RuntimeKind::Multi => "multi",
        }
    }
}

struct ServerConfig {
    proto: Proto,
    workload: ServerWorkload,
    max_streams: Option<u32>,
    runtime: RuntimeKind,
    workers: Option<usize>,
}

#[derive(Clone)]
struct ClientConfig {
    proto: Proto,
    host: String,
    port: u16,
    runtime: RuntimeKind,
    workers: usize,
    declared_workers: usize,
    workload: ClientWorkload,
    warmup: Duration,
    measure: Duration,
    connections: usize,
    max_connections: Option<usize>,
    m: usize,
    concurrency: usize,
    handshake: HandshakeMode,
}

fn fixed_body() -> Bytes {
    let mut body = String::from(BODY_PREFIX);
    body.extend(std::iter::repeat('x').take(FIXED_BODY_SIZE - BODY_PREFIX.len()));
    assert_eq!(body.len(), FIXED_BODY_SIZE);
    Bytes::from(body)
}

fn pattern_body(len: usize) -> Bytes {
    let bytes: Vec<u8> = (0..len).map(|i| (i % PATTERN_MOD) as u8).collect();
    Bytes::from(bytes)
}

fn chunked_pattern(len: usize, chunk_size: usize, base: u8) -> Bytes {
    let bytes: Vec<u8> = (0..len).map(|i| base + (i / chunk_size) as u8).collect();
    Bytes::from(bytes)
}

fn repeated_chunks(base: u8) -> Arc<[Bytes]> {
    let chunks: Vec<Bytes> = (0..CHUNK_COUNT)
        .map(|i| Bytes::from(vec![base + i as u8; CHUNK_SIZE]))
        .collect();
    chunks.into()
}

fn sliced_chunks(full: &Bytes, total: usize, chunk_size: usize) -> Arc<[Bytes]> {
    let mut chunks = Vec::with_capacity(total / chunk_size);
    for i in 0..(total / chunk_size) {
        chunks.push(full.slice(i * chunk_size..(i + 1) * chunk_size));
    }
    chunks.into()
}

// ---------------------------------------------------------------------------
// Server role
// ---------------------------------------------------------------------------

struct ServerState {
    fixed: Bytes,
    streaming_chunks: Arc<[Bytes]>,
    subscription_chunks: Arc<[Bytes]>,
    duplex_response_chunks: Arc<[Bytes]>,
    backpressure_chunks: Arc<[Bytes]>,
    upload_expected: Bytes,
    duplex_request_expected: Bytes,
}

impl ServerState {
    fn new() -> Self {
        let backpressure_full = pattern_body(BACKPRESSURE_SIZE);
        ServerState {
            fixed: fixed_body(),
            streaming_chunks: repeated_chunks(STREAMING_BASE),
            subscription_chunks: repeated_chunks(SUBSCRIPTION_BASE),
            duplex_response_chunks: repeated_chunks(DUPLEX_RESPONSE_BASE),
            backpressure_chunks: sliced_chunks(&backpressure_full, BACKPRESSURE_SIZE, CHUNK_SIZE),
            upload_expected: pattern_body(UPLOAD_SIZE),
            duplex_request_expected: chunked_pattern(
                CHUNK_COUNT * CHUNK_SIZE,
                CHUNK_SIZE,
                DUPLEX_REQUEST_BASE,
            ),
        }
    }
}

enum BenchBody {
    Single(Option<Bytes>),
    Stream { chunks: Arc<[Bytes]>, next: usize },
    Duplex {
        request_body: Pin<Box<Incoming>>,
        response_chunks: Arc<[Bytes]>,
        expected: Bytes,
        received: usize,
        next_chunk: usize,
        request_ended: bool,
    },
}

impl Body for BenchBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        match this {
            BenchBody::Single(bytes) => {
                Poll::Ready(bytes.take().map(|body| Ok(Frame::data(body))))
            }
            BenchBody::Stream { chunks, next } => {
                if *next >= chunks.len() {
                    Poll::Ready(None)
                } else {
                    let chunk = chunks[*next].clone();
                    *next += 1;
                    Poll::Ready(Some(Ok(Frame::data(chunk))))
                }
            }
            BenchBody::Duplex {
                request_body,
                response_chunks,
                expected,
                received,
                next_chunk,
                request_ended,
            } => loop {
                if *next_chunk < CHUNK_COUNT {
                    let boundary = (*next_chunk + 1) * CHUNK_SIZE;
                    if *received >= boundary {
                        let chunk = response_chunks[*next_chunk].clone();
                        *next_chunk += 1;
                        return Poll::Ready(Some(Ok(Frame::data(chunk))));
                    }
                } else if *request_ended {
                    return Poll::Ready(None);
                }
                match request_body.as_mut().poll_frame(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(None) => {
                        *request_ended = true;
                        if *received != expected.len() {
                            return Poll::Ready(Some(Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "duplex request body ended before all bytes arrived",
                            ))));
                        }
                    }
                    Poll::Ready(Some(Err(error))) => {
                        return Poll::Ready(Some(Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("duplex request body read failed: {error}"),
                        ))));
                    }
                    Poll::Ready(Some(Ok(frame))) => {
                        if let Some(data) = frame.data_ref() {
                            if !data.is_empty() {
                                let end = *received + data.len();
                                if end > expected.len() {
                                    return Poll::Ready(Some(Err(std::io::Error::new(
                                        std::io::ErrorKind::InvalidData,
                                        "duplex request body exceeds expected length",
                                    ))));
                                }
                                if data.as_ref() != &expected[*received..end] {
                                    return Poll::Ready(Some(Err(std::io::Error::new(
                                        std::io::ErrorKind::InvalidData,
                                        "duplex request body bytes mismatch",
                                    ))));
                                }
                                *received = end;
                            }
                        }
                    }
                }
            },
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            BenchBody::Single(bytes) => {
                SizeHint::with_exact(bytes.as_ref().map_or(0, |b| b.len() as u64))
            }
            // Unknown length lets HTTP/1 use chunked framing; H2 sends DATA frames.
            BenchBody::Stream { .. } | BenchBody::Duplex { .. } => SizeHint::default(),
        }
    }
}

fn build_response(
    status: StatusCode,
    body: BenchBody,
    content_length: Option<usize>,
) -> Response<BenchBody> {
    let mut response = Response::new(body);
    *response.status_mut() = status;
    if let Some(length) = content_length {
        response
            .headers_mut()
            .insert(CONTENT_LENGTH, HeaderValue::from(length));
    }
    response
}

fn fixed_response(status: StatusCode, body: &Bytes) -> Response<BenchBody> {
    build_response(status, BenchBody::Single(Some(body.clone())), Some(body.len()))
}

fn empty_response() -> Response<BenchBody> {
    build_response(StatusCode::OK, BenchBody::Single(None), Some(0))
}

fn error_response(detail: &'static str) -> Response<BenchBody> {
    let body = Bytes::from_static(detail.as_bytes());
    build_response(
        StatusCode::BAD_REQUEST,
        BenchBody::Single(Some(body.clone())),
        Some(body.len()),
    )
}

fn stream_response(chunks: Arc<[Bytes]>) -> Response<BenchBody> {
    build_response(StatusCode::OK, BenchBody::Stream { chunks, next: 0 }, None)
}

async fn handle_server(
    request: Request<Incoming>,
    state: Arc<ServerState>,
    proto: Proto,
    workload: ServerWorkload,
) -> Result<Response<BenchBody>, Infallible> {
    let response = match workload {
        ServerWorkload::Fixed | ServerWorkload::Small => fixed_response(StatusCode::OK, &state.fixed),
        ServerWorkload::Bodyless => empty_response(),
        ServerWorkload::Upload => match request.into_body().collect().await {
            Ok(collected) => {
                if collected.to_bytes() == state.upload_expected {
                    fixed_response(StatusCode::OK, &state.fixed)
                } else {
                    eprintln!("anchor-hyper upload validation failed");
                    error_response("bad upload")
                }
            }
            Err(error) => {
                eprintln!("anchor-hyper upload read failed: {error}");
                error_response("bad upload")
            }
        },
        ServerWorkload::Streaming => stream_response(state.streaming_chunks.clone()),
        ServerWorkload::Backpressure => stream_response(state.backpressure_chunks.clone()),
        ServerWorkload::Subscription => {
            if proto != Proto::H2 {
                error_response("subscription requires h2")
            } else {
                let request_body = request.into_body();
                tokio::spawn(async move {
                    let _ = request_body.collect().await;
                });
                stream_response(state.subscription_chunks.clone())
            }
        }
        ServerWorkload::Duplex => {
            if proto != Proto::H2 {
                error_response("duplex requires h2")
            } else {
                let expected = state.duplex_request_expected.clone();
                let content_length_bad = match request.headers().get(CONTENT_LENGTH) {
                    Some(value) => match value.to_str().ok().and_then(|text| text.parse::<usize>().ok()) {
                        Some(length) => length != expected.len(),
                        None => true,
                    },
                    None => false,
                };
                let mut body = Box::pin(request.into_body());
                let received = loop {
                    match std::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await {
                        None => {
                            eprintln!("anchor-hyper duplex request validation failed");
                            return Ok(error_response("bad duplex"));
                        }
                        Some(Err(error)) => {
                            eprintln!("anchor-hyper duplex request read failed: {error}");
                            return Ok(error_response("bad duplex"));
                        }
                        Some(Ok(frame)) => {
                            if let Some(data) = frame.data_ref() {
                                if data.is_empty() {
                                    continue;
                                }
                                if data.len() > expected.len()
                                    || data.as_ref() != &expected[..data.len()]
                                {
                                    eprintln!("anchor-hyper duplex request validation failed");
                                    return Ok(error_response("bad duplex"));
                                }
                                break data.len();
                            }
                        }
                    }
                };
                if content_length_bad {
                    eprintln!("anchor-hyper duplex request validation failed");
                    return Ok(error_response("bad duplex"));
                }
                build_response(
                    StatusCode::OK,
                    BenchBody::Duplex {
                        request_body: body,
                        response_chunks: state.duplex_response_chunks.clone(),
                        expected,
                        received,
                        next_chunk: 0,
                        request_ended: false,
                    },
                    None,
                )
            }
        }
    };
    Ok(response)
}

async fn serve_connection(
    stream: TcpStream,
    proto: Proto,
    state: Arc<ServerState>,
    max_streams: Option<u32>,
    workload: ServerWorkload,
) {
    if let Err(error) = stream.set_nodelay(true) {
        eprintln!("anchor-hyper set_nodelay failed: {error}");
    }
    let io = TokioIo::new(stream);
    let service = service_fn(move |request| {
        handle_server(request, state.clone(), proto, workload)
    });
    let result = match proto {
        Proto::H1 => server_http1::Builder::new().serve_connection(io, service).await,
        Proto::H2 => {
            let mut builder = server_http2::Builder::new(TokioExecutor::new());
            if let Some(max) = max_streams {
                builder.max_concurrent_streams(max);
            }
            builder.serve_connection(io, service).await
        }
    };
    if let Err(error) = result {
        eprintln!("anchor-hyper connection error: {error}");
    }
}

async fn server_main(cfg: ServerConfig) {
    let state = Arc::new(ServerState::new());

    let listener = match TcpListener::bind("127.0.0.1:0").await {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("anchor-hyper bind failed: {error}");
            std::process::exit(1);
        }
    };
    let port = match listener.local_addr() {
        Ok(address) => address.port(),
        Err(error) => {
            eprintln!("anchor-hyper local_addr failed: {error}");
            std::process::exit(1);
        }
    };
    println!("PORT {port}");
    let (workers, declared_workers) = match (cfg.runtime, cfg.workers) {
        (RuntimeKind::Single, _) => (1, "1".to_string()),
        (RuntimeKind::Multi, Some(workers)) => (workers, workers.to_string()),
        (RuntimeKind::Multi, None) => (
            std::thread::available_parallelism()
                .map(|value| value.get())
                .unwrap_or(1),
            "auto".to_string(),
        ),
    };
    println!(
        "serve-server runtime={} workers={} declared_workers={}",
        cfg.runtime.as_str(),
        workers,
        declared_workers
    );
    if let Err(error) = std::io::stdout().flush() {
        eprintln!("anchor-hyper stdout flush failed: {error}");
        std::process::exit(1);
    }

    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let mut stdin = tokio::io::stdin();
        let mut buf = [0u8; 4096];
        loop {
            match tokio::io::AsyncReadExt::read(&mut stdin, &mut buf).await {
                Ok(0) => break,
                Ok(_) => {}
                Err(error) => {
                    eprintln!("anchor-hyper stdin read failed: {error}");
                    break;
                }
            }
        }
        let _ = shutdown_tx.send(());
    });

    loop {
        tokio::select! {
            _ = &mut shutdown_rx => break,
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _addr)) => {
                        let state = state.clone();
                        tokio::spawn(serve_connection(
                            stream,
                            cfg.proto,
                            state,
                            cfg.max_streams,
                            cfg.workload,
                        ));
                    }
                    Err(error) => {
                        eprintln!("anchor-hyper accept failed: {error}");
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Client role
// ---------------------------------------------------------------------------

enum ReqBody {
    Full(Option<Bytes>),
    Stream {
        chunks: Arc<[Bytes]>,
        next: usize,
        done: Option<oneshot::Sender<()>>,
    },
}

impl Body for ReqBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        match this {
            ReqBody::Full(bytes) => {
                Poll::Ready(bytes.take().map(|body| Ok(Frame::data(body))))
            }
            ReqBody::Stream { chunks, next, done } => {
                if *next < chunks.len() {
                    let chunk = chunks[*next].clone();
                    *next += 1;
                    Poll::Ready(Some(Ok(Frame::data(chunk))))
                } else {
                    if let Some(tx) = done.take() {
                        let _ = tx.send(());
                    }
                    Poll::Ready(None)
                }
            }
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            ReqBody::Full(bytes) => {
                SizeHint::with_exact(bytes.as_ref().map_or(0, |b| b.len() as u64))
            }
            ReqBody::Stream { chunks, .. } => {
                let total: usize = chunks.iter().map(|chunk| chunk.len()).sum();
                SizeHint::with_exact(total as u64)
            }
        }
    }
}

struct WorkloadData {
    fixed: Bytes,
    upload_request: Bytes,
    duplex_request_chunks: Arc<[Bytes]>,
    expected_bodyless: Bytes,
    expected_streaming: Bytes,
    expected_subscription: Bytes,
    expected_duplex_response: Bytes,
    expected_backpressure: Bytes,
}

impl WorkloadData {
    fn new() -> Self {
        WorkloadData {
            fixed: fixed_body(),
            upload_request: pattern_body(UPLOAD_SIZE),
            duplex_request_chunks: repeated_chunks(DUPLEX_REQUEST_BASE),
            expected_bodyless: Bytes::new(),
            expected_streaming: chunked_pattern(
                CHUNK_COUNT * CHUNK_SIZE,
                CHUNK_SIZE,
                STREAMING_BASE,
            ),
            expected_subscription: chunked_pattern(
                CHUNK_COUNT * CHUNK_SIZE,
                CHUNK_SIZE,
                SUBSCRIPTION_BASE,
            ),
            expected_duplex_response: chunked_pattern(
                CHUNK_COUNT * CHUNK_SIZE,
                CHUNK_SIZE,
                DUPLEX_RESPONSE_BASE,
            ),
            expected_backpressure: pattern_body(BACKPRESSURE_SIZE),
        }
    }
}

fn expected_body_for(workload: ClientWorkload, data: &WorkloadData) -> &Bytes {
    match workload {
        ClientWorkload::Bodyless | ClientWorkload::Handshake => &data.expected_bodyless,
        ClientWorkload::Small | ClientWorkload::Upload => &data.fixed,
        ClientWorkload::Streaming => &data.expected_streaming,
        ClientWorkload::Subscription => &data.expected_subscription,
        ClientWorkload::Duplex => &data.expected_duplex_response,
        ClientWorkload::Backpressure => &data.expected_backpressure,
    }
}

fn build_request(
    cfg: &ClientConfig,
    data: &WorkloadData,
) -> (Request<ReqBody>, Option<oneshot::Receiver<()>>) {
    let workload = cfg.workload;
    let authority = format!("{}:{}", cfg.host, cfg.port);
    let method = match workload {
        ClientWorkload::Upload | ClientWorkload::Duplex => Method::POST,
        _ => Method::GET,
    };
    let (body, done_rx) = match workload {
        ClientWorkload::Upload => (ReqBody::Full(Some(data.upload_request.clone())), None),
        ClientWorkload::Duplex => {
            let (done_tx, done_rx) = oneshot::channel();
            (
                ReqBody::Stream {
                    chunks: data.duplex_request_chunks.clone(),
                    next: 0,
                    done: Some(done_tx),
                },
                Some(done_rx),
            )
        }
        _ => (ReqBody::Full(None), None),
    };
    let mut builder = Request::builder()
        .method(method)
        .uri("/")
        .header("host", authority);
    match workload {
        ClientWorkload::Upload => builder = builder.header(CONTENT_LENGTH, UPLOAD_SIZE),
        ClientWorkload::Duplex => {
            builder = builder.header(CONTENT_LENGTH, CHUNK_COUNT * CHUNK_SIZE)
        }
        _ => {}
    }
    (builder.body(body).expect("valid request"), done_rx)
}

async fn validate_response(response: Response<Incoming>, expected: &Bytes) -> Result<(), String> {
    if response.status() != StatusCode::OK {
        return Err(format!("unexpected status {}", response.status()));
    }
    if let Some(value) = response.headers().get(CONTENT_LENGTH) {
        let text = value
            .to_str()
            .map_err(|error| format!("invalid content-length header: {error}"))?;
        let length: usize = text
            .parse()
            .map_err(|error| format!("invalid content-length {text:?}: {error}"))?;
        if length != expected.len() {
            return Err(format!(
                "content-length {length} != expected body length {}",
                expected.len()
            ));
        }
    }
    let mut body = response.into_body();
    let mut offset = 0usize;
    loop {
        match body.frame().await {
            None => break,
            Some(Err(error)) => return Err(format!("response body read failed: {error}")),
            Some(Ok(frame)) => {
                if let Some(data) = frame.data_ref() {
                    let bytes: &[u8] = data.as_ref();
                    let end = offset
                        .checked_add(bytes.len())
                        .ok_or_else(|| "response body length overflow".to_string())?;
                    if end > expected.len() {
                        return Err(format!(
                            "response body exceeds expected length {}: got at least {end}",
                            expected.len()
                        ));
                    }
                    if &expected[offset..end] != bytes {
                        return Err(format!("response body mismatch at offset {offset}"));
                    }
                    offset = end;
                }
            }
        }
    }
    if offset != expected.len() {
        return Err(format!(
            "response body length {offset} != expected {}",
            expected.len()
        ));
    }
    Ok(())
}

enum ConnSender {
    H1(tokio::sync::Mutex<client_http1::SendRequest<ReqBody>>),
    H2(client_http2::SendRequest<ReqBody>),
}

struct PooledConn {
    sender: ConnSender,
    permits: Semaphore,
}

async fn connect_stream(host: &str, port: u16) -> Result<TcpStream, String> {
    let stream = TcpStream::connect((host, port))
        .await
        .map_err(|error| format!("connect {host}:{port}: {error}"))?;
    if let Err(error) = stream.set_nodelay(true) {
        return Err(format!("set_nodelay {host}:{port}: {error}"));
    }
    Ok(stream)
}

async fn open_pooled_conn(cfg: &ClientConfig) -> Result<PooledConn, String> {
    let stream = connect_stream(&cfg.host, cfg.port).await?;
    let io = TokioIo::new(stream);
    match cfg.proto {
        Proto::H1 => {
            let (sender, connection): (client_http1::SendRequest<ReqBody>, _) =
                client_http1::handshake(io).await.map_err(|error| {
                    format!("h1 handshake {}:{}: {error}", cfg.host, cfg.port)
                })?;
            tokio::spawn(async move {
                let _ = connection.await;
            });
            Ok(PooledConn {
                sender: ConnSender::H1(tokio::sync::Mutex::new(sender)),
                permits: Semaphore::new(1),
            })
        }
        Proto::H2 => {
            let (sender, connection): (client_http2::SendRequest<ReqBody>, _) =
                client_http2::handshake(TokioExecutor::new(), io)
                    .await
                    .map_err(|error| {
                        format!("h2 handshake {}:{}: {error}", cfg.host, cfg.port)
                    })?;
            tokio::spawn(async move {
                let _ = connection.await;
            });
            Ok(PooledConn {
                sender: ConnSender::H2(sender),
                permits: Semaphore::new(cfg.m),
            })
        }
    }
}

async fn finish_request(
    response: Response<Incoming>,
    expected: &Bytes,
    done_rx: Option<oneshot::Receiver<()>>,
) -> Result<(), String> {
    validate_response(response, expected).await?;
    if let Some(rx) = done_rx {
        rx.await
            .map_err(|_| "request body was not fully sent".to_string())?;
    }
    Ok(())
}

async fn run_pooled_operation(
    cfg: &ClientConfig,
    data: &WorkloadData,
    conn: &PooledConn,
) -> Result<(), String> {
    let expected = expected_body_for(cfg.workload, data);
    let (request, done_rx) = build_request(cfg, data);
    let response = match &conn.sender {
        ConnSender::H1(mutex) => {
            let mut sender = mutex.lock().await;
            sender
                .send_request(request)
                .await
                .map_err(|error| format!("h1 request: {error}"))?
        }
        ConnSender::H2(sender) => {
            let mut sender = sender.clone();
            sender
                .send_request(request)
                .await
                .map_err(|error| format!("h2 request: {error}"))?
        }
    };
    finish_request(response, expected, done_rx).await
}

async fn run_cold_operation(cfg: &ClientConfig, data: &WorkloadData) -> Result<(), String> {
    let expected = expected_body_for(cfg.workload, data);
    let stream = connect_stream(&cfg.host, cfg.port).await?;
    let io = TokioIo::new(stream);
    let (request, done_rx) = build_request(cfg, data);
    match cfg.proto {
        Proto::H1 => {
            let (mut sender, connection): (client_http1::SendRequest<ReqBody>, _) =
                client_http1::handshake(io).await.map_err(|error| {
                    format!("h1 handshake {}:{}: {error}", cfg.host, cfg.port)
                })?;
            let driver = tokio::spawn(async move {
                let _ = connection.await;
            });
            let response = sender
                .send_request(request)
                .await
                .map_err(|error| format!("h1 request: {error}"))?;
            finish_request(response, expected, done_rx).await?;
            drop(sender);
            let _ = driver.await;
            Ok(())
        }
        Proto::H2 => {
            let (mut sender, connection): (client_http2::SendRequest<ReqBody>, _) =
                client_http2::handshake(TokioExecutor::new(), io)
                    .await
                    .map_err(|error| {
                        format!("h2 handshake {}:{}: {error}", cfg.host, cfg.port)
                    })?;
            let driver = tokio::spawn(async move {
                let _ = connection.await;
            });
            let response = sender
                .send_request(request)
                .await
                .map_err(|error| format!("h2 request: {error}"))?;
            finish_request(response, expected, done_rx).await?;
            drop(sender);
            let _ = driver.await;
            Ok(())
        }
    }
}

struct WorkerStats {
    completed: u64,
    failed: u64,
    latencies: Vec<u64>,
    errors: Vec<String>,
}

async fn run_worker(
    cfg: Arc<ClientConfig>,
    data: Arc<WorkloadData>,
    pool: Arc<Vec<PooledConn>>,
    next_conn: Arc<AtomicUsize>,
    warmup_end: Instant,
    measure_end: Instant,
) -> WorkerStats {
    let mut stats = WorkerStats {
        completed: 0,
        failed: 0,
        latencies: Vec::new(),
        errors: Vec::new(),
    };
    let cold = cfg.handshake == HandshakeMode::Cold;
    loop {
        let now = Instant::now();
        if now >= measure_end {
            break;
        }
        let counting = now >= warmup_end;
        let start = Instant::now();
        let result = if cold {
            run_cold_operation(&cfg, &data).await
        } else {
            let index = next_conn.fetch_add(1, Ordering::Relaxed) % pool.len();
            let conn = &pool[index];
            let _permit = conn
                .permits
                .acquire()
                .await
                .expect("connection semaphore closed");
            run_pooled_operation(&cfg, &data, conn).await
        };
        match result {
            Ok(()) => {
                if counting {
                    stats.completed += 1;
                    stats.latencies.push(start.elapsed().as_nanos() as u64);
                }
            }
            Err(error) => {
                stats.failed += 1;
                if stats.errors.len() < 5 {
                    stats.errors.push(error);
                }
            }
        }
    }
    stats
}

fn percentile(sorted: &[u64], percentile: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = (sorted.len() * percentile + 99) / 100;
    let index = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted[index]
}

fn read_self_cpu_ticks() -> u64 {
    // /proc/self/stat utime and stime are fields 14 and 15 (1-based); after the
    // comm field's closing ") " the remaining whitespace-split fields start at
    // state (field 3), so utime is index 11 and stime is index 12.
    let text = match std::fs::read_to_string("/proc/self/stat") {
        Ok(text) => text,
        Err(_) => return 0,
    };
    let after = match text.rfind(") ") {
        Some(index) => &text[index + 2..],
        None => return 0,
    };
    let fields: Vec<&str> = after.split_whitespace().collect();
    if fields.len() < 13 {
        return 0;
    }
    let utime = fields[11].parse::<u64>().unwrap_or(0);
    let stime = fields[12].parse::<u64>().unwrap_or(0);
    utime.saturating_add(stime)
}

async fn client_main(cfg: ClientConfig) -> i32 {
    let process_start = Instant::now();
    let cfg = Arc::new(cfg);
    let data = Arc::new(WorkloadData::new());
    let pool = if cfg.handshake == HandshakeMode::Cold {
        Arc::new(Vec::new())
    } else {
        let mut connections = Vec::with_capacity(cfg.connections);
        for _ in 0..cfg.connections {
            match open_pooled_conn(&cfg).await {
                Ok(conn) => connections.push(conn),
                Err(error) => {
                    eprintln!("anchor-hyper client connection failed: {error}");
                    return 1;
                }
            }
        }
        Arc::new(connections)
    };
    let next_conn = Arc::new(AtomicUsize::new(0));
    let t0 = Instant::now();
    let warmup_end = t0 + cfg.warmup;
    let measure_end = warmup_end + cfg.measure;
    let pre_ticks = Arc::new(AtomicU64::new(0));
    let pre_ticks_warmup = pre_ticks.clone();
    let warmup_duration = cfg.warmup;
    let warmup_handle = std::thread::spawn(move || {
        if !warmup_duration.is_zero() {
            std::thread::sleep(warmup_duration);
        }
        pre_ticks_warmup.store(read_self_cpu_ticks(), Ordering::SeqCst);
    });
    let mut handles = Vec::with_capacity(cfg.concurrency);
    for _ in 0..cfg.concurrency {
        handles.push(tokio::spawn(run_worker(
            cfg.clone(),
            data.clone(),
            pool.clone(),
            next_conn.clone(),
            warmup_end,
            measure_end,
        )));
    }
    let mut completed = 0u64;
    let mut failed = 0u64;
    let mut latencies: Vec<u64> = Vec::new();
    let mut errors: Vec<String> = Vec::new();
    for handle in handles {
        match handle.await {
            Ok(stats) => {
                completed += stats.completed;
                failed += stats.failed;
                latencies.extend(stats.latencies);
                for error in stats.errors.into_iter().take(5) {
                    if errors.len() < 5 {
                        errors.push(error);
                    }
                }
            }
            Err(error) => {
                eprintln!("anchor-hyper client worker failed: {error}");
                failed += 1;
            }
        }
    }
    let _ = warmup_handle.join();
    let end_ticks = read_self_cpu_ticks();
    let wall = (t0 + cfg.warmup).elapsed();
    let total_wall = process_start.elapsed();
    let pre_ticks_val = pre_ticks.load(Ordering::SeqCst);
    let window_ticks = end_ticks.saturating_sub(pre_ticks_val);
    let cpu_scale = 100.0f64;
    let window_cpu_s = window_ticks as f64 / cpu_scale;
    let pre_window_cpu_s = pre_ticks_val as f64 / cpu_scale;
    let total_cpu_s = end_ticks as f64 / cpu_scale;
    let measure_s = cfg.measure.as_secs_f64();
    let warmup_s = cfg.warmup.as_secs_f64();
    let req_s = if measure_s > 0.0 {
        completed as f64 / measure_s
    } else {
        0.0
    };
    latencies.sort_unstable();
    let p50 = percentile(&latencies, 50);
    let p99 = percentile(&latencies, 99);
    let max_connections = match cfg.max_connections {
        Some(value) => value.to_string(),
        None => "default".to_string(),
    };
    let endpoint = format!("{}:{}", cfg.host, cfg.port);
    if let Ok(metrics_dir) = std::env::var("ANCHOR_METRICS_DIR") {
        if !metrics_dir.is_empty() {
            if let Err(error) = std::fs::create_dir_all(&metrics_dir) {
                eprintln!("anchor-hyper client metrics directory failed ({endpoint}): {error}");
                return 1;
            }
            let metrics_path = std::path::Path::new(&metrics_dir)
                .join(format!("{}.metrics", std::process::id()));
            let metrics_text = format!(
                "window_cpu_s={:.3}\npre_window_cpu_s={:.3}\ntotal_cpu_s={:.3}\ntotal_wall_s={:.3}\nmeasure_wall_s={:.3}\n",
                window_cpu_s,
                pre_window_cpu_s,
                total_cpu_s,
                total_wall.as_secs_f64(),
                wall.as_secs_f64()
            );
            if let Err(error) = std::fs::write(&metrics_path, metrics_text) {
                eprintln!("anchor-hyper client metrics write failed ({endpoint}): {error}");
                return 1;
            }
        }
    }
    let row = format!(
        "cperf-client client=hyper protocol={} workload={} runtime={} workers={} declared_workers={} connections={} max_connections={} m={} concurrency={} pending_limit={} handshake={} warmup_s={:.3} measure_s={:.3} wall_s={:.3} completed={} failed={} busy=0 req_s={:.3} p50_ns={} p99_ns={}",
        cfg.proto.as_str(),
        cfg.workload.as_str(),
        cfg.runtime.as_str(),
        cfg.workers,
        cfg.declared_workers,
        cfg.connections,
        max_connections,
        cfg.m,
        cfg.concurrency,
        cfg.concurrency,
        cfg.handshake.as_str(),
        warmup_s,
        measure_s,
        wall.as_secs_f64(),
        completed,
        failed,
        req_s,
        p50,
        p99
    );
    let stdout = std::io::stdout();
    let mut handle = stdout.lock();
    if let Err(error) = writeln!(handle, "{row}") {
        eprintln!("anchor-hyper client row stdout write failed ({endpoint}): {error}");
        return 1;
    }
    if let Err(error) = handle.flush() {
        eprintln!("anchor-hyper client row stdout flush failed ({endpoint}): {error}");
        return 1;
    }
    drop(handle);
    for error in errors.iter().take(5) {
        eprintln!("anchor-hyper client failure: {error}");
    }

    // Hold the process open after printing the row until stdin reaches EOF so
    // the orchestrator can sample process CPU before the client exits.
    let mut hold_failed = false;
    let mut stdin = tokio::io::stdin();
    let mut buf = [0u8; 4096];
    loop {
        match tokio::io::AsyncReadExt::read(&mut stdin, &mut buf).await {
            Ok(0) => break,
            Ok(_) => {}
            Err(error) => {
                eprintln!("anchor-hyper client stdin read failed ({endpoint}): {error}");
                hold_failed = true;
                break;
            }
        }
    }
    if failed > 0 || hold_failed {
        1
    } else {
        0
    }
}

// ---------------------------------------------------------------------------
// Argument parsing
// ---------------------------------------------------------------------------

const USAGE: &str = "\
usage:
  anchor-hyper --proto <h1|h2> [--role server] [--runtime <single|multi>] [--tokio-workers <n>] [--workload <fixed|bodyless|small|upload|streaming|duplex|subscription|backpressure>] [--max-streams <n>]
  anchor-hyper --role client --proto <h1|h2> --port <n> [--host <addr>] [--runtime <single|multi>] [--tokio-workers <n>] [--workload <bodyless|small|upload|streaming|duplex|subscription|handshake|backpressure>] [--warmup-ms <n>|--warmup-seconds <s>] [--duration-ms <n>|--measure-seconds <s>] [--connections <n>] [--max-connections <n>] [--m <n>] [--concurrency <n>] [--handshake <cold|reuse|none>]

workloads: bodyless, small, upload, streaming, duplex (h2), subscription (h2),
handshake (client, --handshake cold|reuse), backpressure
--tokio-workers requires an explicit --runtime multi on both roles.
The server prints `PORT <n>` then one `serve-server ...` metadata row before
serving. The client prints one `cperf-client ...` keyed row after the measured
window, then waits for stdin EOF before exiting (nonzero on any failure).";

fn usage_error(message: &str) -> ! {
    eprintln!("{message}");
    eprintln!("{USAGE}");
    std::process::exit(2);
}

fn next_value(args: &[String], index: &mut usize, flag: &str) -> String {
    *index += 1;
    match args.get(*index) {
        Some(value) => value.clone(),
        None => usage_error(&format!("{flag} requires a value")),
    }
}

fn parse_proto_value(value: &str) -> Proto {
    match value {
        "h1" => Proto::H1,
        "h2" => Proto::H2,
        other => usage_error(&format!("unknown protocol {other:?} (expected h1 or h2)")),
    }
}

fn detect_role(args: &[String]) -> Role {
    let mut index = 0;
    while index < args.len() {
        if args[index] == "--role" {
            index += 1;
            let value = match args.get(index) {
                Some(value) => value.as_str(),
                None => usage_error("--role requires a value"),
            };
            return match value {
                "server" => Role::Server,
                "client" => Role::Client,
                other => usage_error(&format!(
                    "unknown role {other:?} (expected server or client)"
                )),
            };
        }
        index += 1;
    }
    Role::Server
}

fn parse_server_workload(value: &str) -> ServerWorkload {
    match value {
        "fixed" => ServerWorkload::Fixed,
        "bodyless" => ServerWorkload::Bodyless,
        "small" => ServerWorkload::Small,
        "upload" => ServerWorkload::Upload,
        "streaming" => ServerWorkload::Streaming,
        "duplex" => ServerWorkload::Duplex,
        "subscription" => ServerWorkload::Subscription,
        "backpressure" => ServerWorkload::Backpressure,
        "handshake" => usage_error("--workload handshake is client-only"),
        other => usage_error(&format!("unknown workload {other:?}")),
    }
}

fn parse_client_workload(value: &str) -> ClientWorkload {
    match value {
        "bodyless" => ClientWorkload::Bodyless,
        "small" => ClientWorkload::Small,
        "upload" => ClientWorkload::Upload,
        "streaming" => ClientWorkload::Streaming,
        "duplex" => ClientWorkload::Duplex,
        "subscription" => ClientWorkload::Subscription,
        "handshake" => ClientWorkload::Handshake,
        "backpressure" => ClientWorkload::Backpressure,
        other => usage_error(&format!("unknown workload {other:?}")),
    }
}

fn parse_positive_usize(value: &str, flag: &str) -> usize {
    match value.parse::<usize>() {
        Ok(number) if number >= 1 => number,
        _ => usage_error(&format!(
            "{flag} expects a positive integer, got {value:?}"
        )),
    }
}

fn parse_nonnegative_seconds(value: &str, flag: &str) -> f64 {
    match value.parse::<f64>() {
        Ok(number) if number.is_finite() && number >= 0.0 => number,
        _ => usage_error(&format!(
            "{flag} expects a non-negative number, got {value:?}"
        )),
    }
}

fn parse_positive_seconds(value: &str, flag: &str) -> f64 {
    match value.parse::<f64>() {
        Ok(number) if number.is_finite() && number > 0.0 => number,
        _ => usage_error(&format!(
            "{flag} expects a positive number, got {value:?}"
        )),
    }
}

fn parse_ms_seconds(value: &str, flag: &str, positive: bool) -> f64 {
    let ms = if positive {
        match value.parse::<f64>() {
            Ok(number) if number.is_finite() && number > 0.0 => number,
            _ => usage_error(&format!("{flag} expects a positive number of ms, got {value:?}")),
        }
    } else {
        match value.parse::<f64>() {
            Ok(number) if number.is_finite() && number >= 0.0 => number,
            _ => usage_error(&format!(
                "{flag} expects a non-negative number of ms, got {value:?}"
            )),
        }
    };
    ms / 1000.0
}

fn parse_server(args: &[String]) -> ServerConfig {
    let mut proto: Option<Proto> = None;
    let mut workload = ServerWorkload::Fixed;
    let mut max_streams: Option<u32> = None;
    let mut runtime: Option<RuntimeKind> = None;
    let mut tokio_workers: Option<usize> = None;
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--role" => {
                let value = next_value(args, &mut index, "--role");
                if value != "server" {
                    usage_error(&format!("unexpected role {value:?} for server"));
                }
            }
            "--proto" => {
                let value = next_value(args, &mut index, "--proto");
                proto = Some(parse_proto_value(&value));
            }
            "--workload" => {
                let value = next_value(args, &mut index, "--workload");
                workload = parse_server_workload(&value);
            }
            "--max-streams" => {
                let value = next_value(args, &mut index, "--max-streams");
                let parsed = parse_positive_usize(&value, "--max-streams");
                if parsed > u32::MAX as usize {
                    usage_error("--max-streams exceeds u32 range");
                }
                max_streams = Some(parsed as u32);
            }
            "--runtime" => {
                let value = next_value(args, &mut index, "--runtime");
                runtime = Some(match value.as_str() {
                    "single" => RuntimeKind::Single,
                    "multi" => RuntimeKind::Multi,
                    other => usage_error(&format!(
                        "unknown runtime {other:?} (expected single or multi)"
                    )),
                });
            }
            "--tokio-workers" => {
                let value = next_value(args, &mut index, "--tokio-workers");
                tokio_workers = Some(parse_positive_usize(&value, "--tokio-workers"));
            }
            other => {
                eprintln!("unexpected argument {other:?}");
                eprintln!("{USAGE}");
                std::process::exit(2);
            }
        }
        index += 1;
    }
    let proto = match proto {
        Some(proto) => proto,
        None => {
            eprintln!("usage: anchor-hyper --proto <h1|h2>");
            std::process::exit(2);
        }
    };
    if proto == Proto::H1
        && matches!(
            workload,
            ServerWorkload::Duplex | ServerWorkload::Subscription
        )
    {
        usage_error("--workload duplex/subscription requires --proto h2");
    }
    if tokio_workers.is_some() && runtime != Some(RuntimeKind::Multi) {
        usage_error("--tokio-workers requires --runtime multi");
    }
    let runtime = runtime.unwrap_or(RuntimeKind::Multi);
    ServerConfig {
        proto,
        workload,
        max_streams,
        runtime,
        workers: tokio_workers,
    }
}

fn parse_client(args: &[String]) -> ClientConfig {
    let mut proto: Option<Proto> = None;
    let mut host = String::from("127.0.0.1");
    let mut port: Option<u16> = None;
    let mut runtime: Option<RuntimeKind> = None;
    let mut tokio_workers: Option<usize> = None;
    let mut workload: Option<ClientWorkload> = None;
    let mut warmup_seconds = 2.0f64;
    let mut measure_seconds = 5.0f64;
    let mut connections: Option<usize> = None;
    let mut max_connections: Option<usize> = None;
    let mut m = 8usize;
    let mut concurrency = 1usize;
    let mut handshake: Option<HandshakeMode> = None;
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--role" => {
                let value = next_value(args, &mut index, "--role");
                if value != "client" {
                    usage_error(&format!("unexpected role {value:?} for client"));
                }
            }
            "--proto" => {
                let value = next_value(args, &mut index, "--proto");
                proto = Some(parse_proto_value(&value));
            }
            "--host" => {
                host = next_value(args, &mut index, "--host");
                if host.is_empty() {
                    usage_error("--host must not be empty");
                }
            }
            "--port" => {
                let value = next_value(args, &mut index, "--port");
                let parsed = parse_positive_usize(&value, "--port");
                if parsed > u16::MAX as usize {
                    usage_error("--port exceeds u16 range");
                }
                port = Some(parsed as u16);
            }
            "--runtime" => {
                let value = next_value(args, &mut index, "--runtime");
                runtime = Some(match value.as_str() {
                    "single" => RuntimeKind::Single,
                    "multi" => RuntimeKind::Multi,
                    other => usage_error(&format!(
                        "unknown runtime {other:?} (expected single or multi)"
                    )),
                });
            }
            "--tokio-workers" => {
                let value = next_value(args, &mut index, "--tokio-workers");
                tokio_workers = Some(parse_positive_usize(&value, "--tokio-workers"));
            }
            "--workload" => {
                let value = next_value(args, &mut index, "--workload");
                workload = Some(parse_client_workload(&value));
            }
            "--warmup-ms" => {
                let value = next_value(args, &mut index, "--warmup-ms");
                warmup_seconds = parse_ms_seconds(&value, "--warmup-ms", false);
            }
            "--warmup-seconds" => {
                let value = next_value(args, &mut index, "--warmup-seconds");
                warmup_seconds = parse_nonnegative_seconds(&value, "--warmup-seconds");
            }
            "--duration-ms" => {
                let value = next_value(args, &mut index, "--duration-ms");
                measure_seconds = parse_ms_seconds(&value, "--duration-ms", true);
            }
            "--measure-seconds" => {
                let value = next_value(args, &mut index, "--measure-seconds");
                measure_seconds = parse_positive_seconds(&value, "--measure-seconds");
            }
            "--connections" => {
                let value = next_value(args, &mut index, "--connections");
                connections = Some(parse_positive_usize(&value, "--connections"));
            }
            "--max-connections" => {
                let value = next_value(args, &mut index, "--max-connections");
                max_connections = if value == "default" {
                    None
                } else {
                    Some(parse_positive_usize(&value, "--max-connections"))
                };
            }
            "--m" => {
                let value = next_value(args, &mut index, "--m");
                m = parse_positive_usize(&value, "--m");
            }
            "--concurrency" => {
                let value = next_value(args, &mut index, "--concurrency");
                concurrency = parse_positive_usize(&value, "--concurrency");
            }
            "--handshake" => {
                let value = next_value(args, &mut index, "--handshake");
                handshake = Some(match value.as_str() {
                    "cold" => HandshakeMode::Cold,
                    "reuse" => HandshakeMode::Reuse,
                    "none" => HandshakeMode::None,
                    other => usage_error(&format!(
                        "unknown handshake mode {other:?} (expected cold, reuse or none)"
                    )),
                });
            }
            other => usage_error(&format!("unexpected argument {other:?}")),
        }
        index += 1;
    }
    let proto = match proto {
        Some(proto) => proto,
        None => usage_error("--proto is required for the client role"),
    };
    let port = match port {
        Some(port) => port,
        None => usage_error("--port is required for the client role"),
    };
    let runtime = runtime.unwrap_or(RuntimeKind::Single);
    let (workers, declared_workers) = match runtime {
        RuntimeKind::Single => {
            if tokio_workers.is_some() {
                usage_error("--tokio-workers requires --runtime multi");
            }
            (1, 1)
        }
        RuntimeKind::Multi => {
            let declared = tokio_workers.unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|value| value.get())
                    .unwrap_or(1)
            });
            (declared, declared)
        }
    };
    let workload = workload.unwrap_or(ClientWorkload::Bodyless);
    let handshake = match (handshake, workload) {
        (Some(mode), _) => mode,
        (None, ClientWorkload::Handshake) => HandshakeMode::Cold,
        (None, _) => HandshakeMode::None,
    };
    if workload == ClientWorkload::Handshake && handshake == HandshakeMode::None {
        usage_error("--workload handshake requires --handshake cold|reuse");
    }
    if proto == Proto::H1
        && matches!(
            workload,
            ClientWorkload::Duplex | ClientWorkload::Subscription
        )
    {
        usage_error("--workload duplex/subscription requires --proto h2");
    }
    let effective_connections = match (connections, max_connections) {
        (Some(conns), Some(max)) => {
            if conns > max {
                usage_error("--connections must not exceed --max-connections");
            }
            conns
        }
        (Some(conns), None) => conns,
        (None, Some(max)) => max,
        (None, None) => 1,
    };
    if warmup_seconds < 0.0 || !warmup_seconds.is_finite() {
        usage_error("warmup seconds must be a non-negative finite number");
    }
    if measure_seconds <= 0.0 || !measure_seconds.is_finite() {
        usage_error("measure seconds must be a positive finite number");
    }
    ClientConfig {
        proto,
        host,
        port,
        runtime,
        workers,
        declared_workers,
        workload,
        warmup: Duration::from_secs_f64(warmup_seconds),
        measure: Duration::from_secs_f64(measure_seconds),
        connections: effective_connections,
        max_connections,
        m,
        concurrency,
        handshake,
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        println!("{USAGE}");
        return;
    }
    match detect_role(&args) {
        Role::Server => {
            let cfg = parse_server(&args);
            let runtime = match cfg.runtime {
                RuntimeKind::Single => tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build(),
                RuntimeKind::Multi => match cfg.workers {
                    Some(workers) => tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(workers)
                        .enable_all()
                        .build(),
                    None => tokio::runtime::Builder::new_multi_thread()
                        .enable_all()
                        .build(),
                },
            };
            let runtime = match runtime {
                Ok(runtime) => runtime,
                Err(error) => {
                    eprintln!("anchor-hyper runtime failed: {error}");
                    std::process::exit(1);
                }
            };
            runtime.block_on(server_main(cfg));
        }
        Role::Client => {
            let cfg = parse_client(&args);
            let runtime = match cfg.runtime {
                RuntimeKind::Single => tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build(),
                RuntimeKind::Multi => tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(cfg.workers)
                    .enable_all()
                    .build(),
            };
            let runtime = match runtime {
                Ok(runtime) => runtime,
                Err(error) => {
                    eprintln!("anchor-hyper runtime failed: {error}");
                    std::process::exit(1);
                }
            };
            let code = runtime.block_on(client_main(cfg));
            drop(runtime);
            if code != 0 {
                std::process::exit(code);
            }
        }
    }
}
