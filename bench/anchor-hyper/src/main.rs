// Anchor HTTP server in hyper 1.x on Tokio: serves the fixed 200-byte body on
// loopback with http1 or cleartext h2c (prior knowledge). Prints `PORT <n>`
// before serving and exits 0 when stdin reaches EOF.
use std::convert::Infallible;
use std::io::Write;

use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::header::{HeaderValue, CONTENT_LENGTH};
use hyper::server::conn::{http1, http2};
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

const FIXED_BODY_SIZE: usize = 200;
const BODY_PREFIX: &str = "sc-http-lean bench-serving fixed 200-byte response body ";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Proto {
    H1,
    H2,
}

fn parse_proto() -> Proto {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut proto = None;
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--proto" {
            i += 1;
            proto = args.get(i).cloned();
        } else {
            eprintln!("unexpected argument {:?}", args[i]);
            std::process::exit(2);
        }
        i += 1;
    }
    match proto.as_deref() {
        Some("h1") => Proto::H1,
        Some("h2") => Proto::H2,
        _ => {
            eprintln!("usage: anchor-hyper --proto <h1|h2>");
            std::process::exit(2);
        }
    }
}

fn fixed_body() -> Bytes {
    let mut body = String::from(BODY_PREFIX);
    body.extend(std::iter::repeat('x').take(FIXED_BODY_SIZE - BODY_PREFIX.len()));
    assert_eq!(body.len(), FIXED_BODY_SIZE);
    Bytes::from(body)
}

async fn handle(
    _request: Request<Incoming>,
    body: Bytes,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let mut response = Response::new(Full::new(body.clone()));
    response
        .headers_mut()
        .insert(CONTENT_LENGTH, HeaderValue::from(body.len()));
    Ok(response)
}

async fn serve_connection(stream: TcpStream, proto: Proto, body: Bytes) {
    if let Err(error) = stream.set_nodelay(true) {
        eprintln!("anchor-hyper set_nodelay failed: {error}");
    }
    let io = TokioIo::new(stream);
    let service = service_fn(move |request| handle(request, body.clone()));
    let result = match proto {
        Proto::H1 => http1::Builder::new().serve_connection(io, service).await,
        Proto::H2 => http2::Builder::new(TokioExecutor::new())
            .serve_connection(io, service)
            .await,
    };
    if let Err(error) = result {
        eprintln!("anchor-hyper connection error: {error}");
    }
}

#[tokio::main]
async fn main() {
    let proto = parse_proto();
    let body = fixed_body();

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
                        let body = body.clone();
                        tokio::spawn(serve_connection(stream, proto, body));
                    }
                    Err(error) => {
                        eprintln!("anchor-hyper accept failed: {error}");
                    }
                }
            }
        }
    }
}
