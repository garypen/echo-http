use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::SinkExt as _;
use futures_util::StreamExt as _;
use futures_util::stream;
use http_body_util::BodyExt;
use http_body_util::Full;
use http_body_util::StreamBody;
use http_body_util::combinators::BoxBody;
use hyper::Method;
use hyper::Request;
use hyper::Response;
use hyper::StatusCode;
use hyper::body::Body;
use hyper::body::Bytes;
use hyper::body::Frame;
use hyper::body::Incoming;
use hyper_tungstenite::HyperWebsocket;
use hyper_tungstenite::tungstenite::Message;
use hyper_util::rt::TokioExecutor;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio_stream::wrappers::IntervalStream;

/// Per-request knobs for the streaming endpoints, taken from the query string
/// (`?ttft_ms=<u64>&interval_ms=<u64>&chunks=<u64>`; `chunk_interval_ms` is an
/// accepted alias for `interval_ms`) and, with the same names prefixed
/// `x-`-style, from request headers (`x-ttft-ms`, `x-interval-ms`,
/// `x-chunks`). Headers suit a translating gateway that rewrites the path and
/// so drops the query; a header wins over the query string.
///
/// Two fault knobs exercise a gateway's timeout and stall handling:
/// `x-header-delay-ms` holds the response headers back (a model that takes
/// minutes to its first byte), and `x-stall-after` + `x-stall-ms` freeze the
/// stream mid-flight after that many events, then resume.
///
/// The defaults reproduce the original endpoints exactly: no prefill delay,
/// one event per second, and a stream that runs until the client disconnects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct StreamParams {
    /// Delay before the first event, modelling model prefill / time-to-first-token.
    ttft_ms: u64,
    /// Gap between events. Floored at 1ms, since a zero period panics the timer.
    interval_ms: u64,
    /// Number of events to emit; `None` streams indefinitely.
    chunks: Option<u64>,
    /// Delay before the response headers are sent at all.
    header_delay_ms: u64,
    /// Freeze the stream after this many events; `None` never stalls.
    stall_after: Option<u64>,
    /// How long the mid-stream stall lasts, in ms.
    stall_ms: u64,
}

impl Default for StreamParams {
    fn default() -> Self {
        Self {
            ttft_ms: 0,
            interval_ms: 1000,
            chunks: None,
            header_delay_ms: 0,
            stall_after: None,
            stall_ms: 0,
        }
    }
}

impl StreamParams {
    fn from_query(query: Option<&str>) -> Self {
        let get = |keys: &[&str]| -> Option<u64> {
            query?.split('&').find_map(|pair| {
                let (key, value) = pair.split_once('=')?;
                if keys.contains(&key) {
                    value.parse().ok()
                } else {
                    None
                }
            })
        };

        let defaults = Self::default();
        Self {
            ttft_ms: get(&["ttft_ms"]).unwrap_or(defaults.ttft_ms),
            interval_ms: get(&["interval_ms", "chunk_interval_ms"])
                .unwrap_or(defaults.interval_ms)
                .max(1),
            chunks: get(&["chunks"]),
            header_delay_ms: defaults.header_delay_ms,
            stall_after: defaults.stall_after,
            stall_ms: defaults.stall_ms,
        }
    }

    /// The same knobs, read from `x-ttft-ms`, `x-interval-ms` and `x-chunks`
    /// headers; each wins over the query string, and `None` keeps the query's
    /// value.
    fn with_headers(self, headers: &hyper::HeaderMap) -> Self {
        let read =
            |name: &str| -> Option<u64> { headers.get(name)?.to_str().ok()?.trim().parse().ok() };
        Self {
            ttft_ms: read("x-ttft-ms").unwrap_or(self.ttft_ms),
            interval_ms: read("x-interval-ms").map_or(self.interval_ms, |ms| ms.max(1)),
            chunks: read("x-chunks").or(self.chunks),
            header_delay_ms: read("x-header-delay-ms").unwrap_or(self.header_delay_ms),
            stall_after: read("x-stall-after").or(self.stall_after),
            stall_ms: read("x-stall-ms").unwrap_or(self.stall_ms),
        }
    }

    /// An interval whose first tick lands after `ttft_ms`, then repeats every
    /// `interval_ms`. With the default `ttft_ms == 0` the first tick is
    /// immediate, matching `tokio::time::interval`.
    fn interval(&self) -> tokio::time::Interval {
        tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_millis(self.ttft_ms),
            Duration::from_millis(self.interval_ms),
        )
    }
}

/// Wrap a stream of SSE frames in a `text/event-stream` response.
fn sse_response<S>(events: S) -> Response<BoxBody<Bytes, hyper::Error>>
where
    S: futures_util::Stream<Item = Result<Frame<Bytes>, Infallible>> + Send + Sync + 'static,
{
    let mut resp = Response::new(
        StreamBody::new(events)
            .map_err(|never| match never {})
            .boxed(),
    );
    resp.headers_mut().insert(
        hyper::header::CONTENT_TYPE,
        "text/event-stream".parse().expect("valid header value"),
    );
    resp.headers_mut().insert(
        hyper::header::CACHE_CONTROL,
        "no-cache".parse().expect("valid header value"),
    );
    resp
}

/// Freeze a stream mid-flight: after `stall_after` items, nothing flows for
/// `stall_ms`, then the stream resumes. A gateway under test must keep the
/// connection and preserve the remaining events across the stall.
fn stall_after<S>(
    events: S,
    stall_after: u64,
    stall_ms: u64,
) -> std::pin::Pin<
    Box<dyn futures_util::Stream<Item = Result<Frame<Bytes>, Infallible>> + Send + Sync + 'static>,
>
where
    S: futures_util::Stream<Item = Result<Frame<Bytes>, Infallible>> + Send + Sync + 'static,
{
    use futures_util::StreamExt as _;
    let seen = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    Box::pin(events.then(move |item| {
        let seen = std::sync::Arc::clone(&seen);
        let n = seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        async move {
            if n == stall_after {
                tokio::time::sleep(Duration::from_millis(stall_ms)).await;
            }
            item
        }
    }))
}

/// One OpenAI-style `chat.completion.chunk` frame. The extra top-level `seq`
/// field makes lost or reordered frames detectable by a benchmark client.
fn chat_chunk_json(id: &str, model: &str, created: u64, seq: u64) -> String {
    let chunk = serde_json::json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "seq": seq,
        "choices": [{
            "index": 0,
            "delta": { "content": format!("tok{seq} ") },
            "finish_reason": null,
        }],
    });
    format!("data: {chunk}\n\n")
}

/// The final `chat.completion.chunk` frame of a bounded stream, the one a real
/// provider sends before `[DONE]`: an empty delta carrying the finish reason,
/// so a translating consumer sees a properly terminated turn.
fn chat_finish_chunk_json(id: &str, model: &str, created: u64) -> String {
    let chunk = serde_json::json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [{
            "index": 0,
            "delta": {},
            "finish_reason": "stop",
        }],
    });
    format!("data: {chunk}\n\n")
}

/// One buffered OpenAI-style `chat.completion`: the same `tok<seq>` payload a
/// stream would deliver, concatenated, with usage fields a translation layer
/// can read.
fn chat_completion_json(id: &str, model: &str, created: u64, chunks: u64) -> String {
    let text: String = (0..chunks).map(|seq| format!("tok{seq} ")).collect();
    let completion = serde_json::json!({
        "id": id,
        "object": "chat.completion",
        "created": created,
        "model": model,
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": text },
            "finish_reason": "stop",
        }],
        "usage": {
            "prompt_tokens": 0,
            "completion_tokens": chunks,
            "total_tokens": chunks,
        },
    });
    completion.to_string()
}

/// Pull `model` out of a request body so a gateway that routes on the body can
/// be exercised; falls back to `echo` when the body is absent or unparseable.
fn extract_model(body: &[u8]) -> String {
    serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|value| value.get("model")?.as_str().map(str::to_owned))
        .unwrap_or_else(|| "echo".to_owned())
}

/// Whether the request body asks for a stream. A missing or unparseable stream field means
/// `false`: the OpenAI API's documented default for `stream`.
fn extract_stream(body: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|value| value.get("stream")?.as_bool())
        .unwrap_or(false)
}

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn unix_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

/// This is our service handler. It receives a Request, routes on its
/// path, and returns a Future of a Response.
async fn echo(
    mut req: Request<Incoming>,
) -> Result<Response<BoxBody<Bytes, hyper::Error>>, hyper::Error> {
    #[cfg(debug_assertions)]
    println!("req: {req:?}");
    match (req.method(), req.uri().path()) {
        // Serve some instructions at /
        (&Method::GET, "/") => {
            // tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            Ok(Response::new(
                Full::new(Bytes::from(
                    "Try GETting data to /echo such as: `curl localhost:1234/echo`\n\
                     Try streaming SSE from /sse such as: `curl -N localhost:1234/sse`\n\
                     Try an OpenAI-shaped stream from /v1/chat/completions such as: \
                     `curl -N localhost:1234/v1/chat/completions -d '{\"model\":\"gpt-4o\"}'`\n\
                     Try a WebSocket at /ws such as: `websocat ws://localhost:1234/ws`\n\
                     Streaming endpoints honour `?ttft_ms=<ms>&interval_ms=<ms>&chunks=<n>` \
                     (defaults: 0ms, 1000ms, unbounded)",
                ))
                .map_err(|never| match never {})
                .boxed(),
            ))
        }

        // Serve some instructions at /
        (&Method::POST, "/") => {
            // tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            Ok(Response::new(Full::new(Bytes::from(
            "Try POSTing data to /echo such as: `curl localhost:1234/echo -XPOST -d 'hello world'`",
        )).map_err(|never| match never {})
        .boxed()))
        }

        // Simply echo the body back to the client.
        (&Method::GET, "/echo") => Ok(Response::new(req.into_body().boxed())),

        // Simply echo the body back to the client.
        (&Method::POST, "/echo") => Ok(Response::new(req.into_body().boxed())),

        // Convert to uppercase before sending back to client using a stream.
        (&Method::POST, "/echo/uppercase") => {
            // Map this body's frame to a different type
            let frame_stream = req.into_body().map_frame(|frame| {
                let frame = if let Ok(data) = frame.into_data() {
                    // Convert every byte in every Data frame to uppercase
                    data.iter()
                        .map(|byte| byte.to_ascii_uppercase())
                        .collect::<Bytes>()
                } else {
                    Bytes::new()
                };

                Frame::data(frame)
            });

            Ok(Response::new(frame_stream.boxed()))
        }

        // Stream Server-Sent Events so a caller can exercise SSE proxying.
        // Each event's `data` is a small JSON object carrying a sequence
        // number, e.g. `{"seq":0}`. Defaults to one event per second,
        // indefinitely, but the cadence and count are overridable per request
        // via [`StreamParams`].
        (&Method::GET, "/sse") => {
            let params = StreamParams::from_query(req.uri().query()).with_headers(req.headers());
            tokio::time::sleep(Duration::from_millis(params.header_delay_ms)).await;
            let mut seq: u64 = 0;
            let events = IntervalStream::new(params.interval()).map(move |_| {
                let event = format!("id: {seq}\nevent: message\ndata: {{\"seq\":{seq}}}\n\n");
                seq += 1;
                Ok::<_, Infallible>(Frame::data(Bytes::from(event)))
            });
            let events: std::pin::Pin<
                Box<
                    dyn futures_util::Stream<Item = Result<Frame<Bytes>, Infallible>> + Send + Sync,
                >,
            > = match params.stall_after {
                Some(after) => stall_after(events, after, params.stall_ms),
                None => Box::pin(events),
            };

            Ok(match params.chunks {
                Some(n) => sse_response(events.take(n as usize)),
                None => sse_response(events),
            })
        }

        // OpenAI-compatible chat completions. Reads `model` and `stream` from
        // the JSON body (so a gateway that routes on the body can be
        // exercised): `stream: false` answers one buffered `chat.completion`,
        // the endpoint's default streams `chat.completion.chunk` frames,
        // terminated by `[DONE]` when `chunks` bounds the stream. Honours the
        // same knobs as /sse, from the query string or the `x-*` headers.
        (&Method::POST, "/v1/chat/completions") => {
            let params = StreamParams::from_query(req.uri().query()).with_headers(req.headers());
            let body = req.into_body().collect().await?.to_bytes();
            let model = extract_model(&body);
            let id = format!("chatcmpl-{}", unix_nanos());
            let created = unix_secs();
            if !extract_stream(&body) {
                tokio::time::sleep(Duration::from_millis(params.header_delay_ms)).await;
                let chunks = params.chunks.unwrap_or(1);
                return Ok(Response::new(
                    Full::new(Bytes::from(chat_completion_json(
                        &id, &model, created, chunks,
                    )))
                    .map_err(|never| match never {})
                    .boxed(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(params.header_delay_ms)).await;
            let mut seq: u64 = 0;
            let finish = Bytes::from(chat_finish_chunk_json(&id, &model, created));
            let done = Bytes::from_static(b"data: [DONE]\n\n");
            let deltas = IntervalStream::new(params.interval()).map(move |_| {
                let chunk = chat_chunk_json(&id, &model, created, seq);
                seq += 1;
                Ok::<_, Infallible>(Frame::data(Bytes::from(chunk)))
            });
            let deltas: std::pin::Pin<
                Box<
                    dyn futures_util::Stream<Item = Result<Frame<Bytes>, Infallible>> + Send + Sync,
                >,
            > = match params.stall_after {
                Some(after) => stall_after(deltas, after, params.stall_ms),
                None => Box::pin(deltas),
            };

            Ok(match params.chunks {
                Some(n) => sse_response(deltas.take(n as usize).chain(stream::iter([
                    Ok::<_, Infallible>(Frame::data(finish)),
                    Ok::<_, Infallible>(Frame::data(done)),
                ]))),
                None => sse_response(deltas),
            })
        }

        // Upgrade to a WebSocket connection. Echoes back whatever the client
        // sends, and separately pushes a server-initiated event (like /sse's),
        // by default once a second, so a caller can exercise both directions.
        (&Method::GET, "/ws") => {
            let params = StreamParams::from_query(req.uri().query()).with_headers(req.headers());
            if !hyper_tungstenite::is_upgrade_request(&req) {
                let mut resp = Response::new(
                    Full::new(Bytes::from("expected a websocket upgrade request"))
                        .map_err(|never| match never {})
                        .boxed(),
                );
                *resp.status_mut() = StatusCode::BAD_REQUEST;
                return Ok(resp);
            }

            let (response, websocket) = match hyper_tungstenite::upgrade(&mut req, None) {
                Ok(v) => v,
                Err(e) => {
                    eprintln!("websocket upgrade error: {e}");
                    let mut resp = Response::new(
                        Full::new(Bytes::from("bad websocket upgrade request"))
                            .map_err(|never| match never {})
                            .boxed(),
                    );
                    *resp.status_mut() = StatusCode::BAD_REQUEST;
                    return Ok(resp);
                }
            };

            tokio::spawn(async move {
                if let Err(e) = serve_websocket(websocket, params).await {
                    eprintln!("websocket error: {e}");
                }
            });

            Ok(response.map(|body| body.map_err(|never| match never {}).boxed()))
        }

        // Reverse the entire body before sending back to the client.
        //
        // Since we don't know the end yet, we can't simply stream
        // the chunks as they arrive as we did with the above uppercase endpoint.
        // So here we do `.await` on the future, waiting on concatenating the full body,
        // then afterwards the content can be reversed. Only then can we return a `Response`.
        (&Method::POST, "/echo/reversed") => {
            // Protect our server from massive bodies.
            let upper = req.body().size_hint().upper().unwrap_or(u64::MAX);
            if upper > 1024 * 64 {
                let mut resp = Response::new(
                    Full::new("Body too big".into())
                        .map_err(|never| match never {})
                        .boxed(),
                );
                *resp.status_mut() = hyper::StatusCode::PAYLOAD_TOO_LARGE;
                return Ok(resp);
            }

            // Await the whole body to be collected into a single `Bytes`...
            let whole_body = req.collect().await?.to_bytes();

            // Iterate the whole body in reverse order and collect into a new Vec.
            let reversed_body = whole_body.iter().rev().cloned().collect::<Vec<u8>>();

            Ok(Response::new(
                Full::new(reversed_body.into())
                    .map_err(|never| match never {})
                    .boxed(),
            ))
        }
        // Return the 404 Not Found for other routes.
        _ => {
            let mut not_found = Response::default();
            *not_found.status_mut() = StatusCode::NOT_FOUND;
            Ok(not_found)
        }
    }
}

/// Drive one accepted WebSocket connection: echo back whatever the client
/// sends, and separately push a server-initiated event, by default once a
/// second, so a caller can exercise both the client-to-server and
/// server-to-client directions. The push cadence and count come from
/// [`StreamParams`]; echoing always continues, even once pushes stop.
async fn serve_websocket(
    websocket: HyperWebsocket,
    params: StreamParams,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut websocket = websocket.await?;
    let mut ticker = params.interval();
    let mut seq: u64 = 0;
    let mut pushed: u64 = 0;

    loop {
        let pushing_done = params.chunks.is_some_and(|limit| pushed >= limit);
        tokio::select! {
            message = websocket.next() => {
                match message {
                    Some(Ok(Message::Text(text))) => websocket.send(Message::Text(text)).await?,
                    Some(Ok(Message::Binary(data))) => websocket.send(Message::Binary(data)).await?,
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(Message::Frame(_))) => unreachable!("only received on the read side"),
                    Some(Err(e)) => return Err(e.into()),
                }
            }
            _ = async {
                if pushing_done {
                    std::future::pending::<()>().await;
                } else {
                    ticker.tick().await;
                }
            } => {
                // A pseudo-random field, so the pushed event is visibly
                // different each time rather than just an incrementing count.
                let random = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.subsec_nanos())
                    .unwrap_or(0);
                let event = format!("{{\"seq\":{seq},\"random\":{random}}}");
                seq += 1;
                pushed += 1;
                websocket.send(Message::text(event)).await?;
            }
        }
    }

    Ok(())
}

fn load_tls_acceptor(
    cert: &str,
    key: &str,
) -> Result<tokio_rustls::TlsAcceptor, Box<dyn std::error::Error + Send + Sync>> {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .ok();

    let cert_file = std::fs::File::open(cert)?;
    let certs: Vec<_> =
        rustls_pemfile::certs(&mut std::io::BufReader::new(cert_file)).collect::<Result<_, _>>()?;

    let key_file = std::fs::File::open(key)?;
    let key = rustls_pemfile::private_key(&mut std::io::BufReader::new(key_file))?
        .ok_or("no private key found")?;

    let mut server_cfg = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
    server_cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(server_cfg)))
}

async fn serve(listener: TcpListener, acceptor: Option<tokio_rustls::TlsAcceptor>) {
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(v) => v,
            Err(e) => {
                eprintln!("accept error: {e}");
                continue;
            }
        };
        let acceptor = acceptor.clone();
        tokio::spawn(async move {
            let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
            let svc = hyper::service::service_fn(echo);
            let result = match acceptor {
                Some(a) => match a.accept(stream).await {
                    Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return,
                    Err(e) => {
                        eprintln!("TLS error: {e}");
                        return;
                    }
                    Ok(tls) => {
                        builder
                            .serve_connection_with_upgrades(TokioIo::new(tls), svc)
                            .await
                    }
                },
                None => {
                    builder
                        .serve_connection_with_upgrades(TokioIo::new(stream), svc)
                        .await
                }
            };
            if let Err(e) = result {
                let s = e.to_string();
                if !s.contains("close_notify") && !s.contains("Connection reset") {
                    eprintln!("server error: {e}");
                }
            }
        });
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let default_addr = "0.0.0.0:1234";
    let name = env!("CARGO_PKG_NAME");
    let args: Vec<String> = std::env::args().collect();

    let addr: SocketAddr = args
        .get(1)
        .cloned()
        .unwrap_or(default_addr.to_string())
        .parse()
        .unwrap_or_else(|_| panic!("usage: {name} [addr [cert key]]"));

    let acceptor = match (args.get(2), args.get(3)) {
        (Some(cert), Some(key)) => Some(load_tls_acceptor(cert, key)?),
        _ => None,
    };

    let listener = TcpListener::bind(addr).await?;
    match &acceptor {
        Some(_) => println!("Listening on https://{}", addr),
        None => println!("Listening on http://{}", addr),
    }

    serve(listener, acceptor).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_params_preserve_original_defaults() {
        assert_eq!(StreamParams::from_query(None), StreamParams::default());
        assert_eq!(StreamParams::default().interval_ms, 1000);
        assert_eq!(StreamParams::default().chunks, None);
        assert_eq!(StreamParams::default().ttft_ms, 0);
    }

    #[test]
    fn stream_params_parse_query_and_interval_alias() {
        let params = StreamParams::from_query(Some("ttft_ms=250&chunk_interval_ms=20&chunks=5"));
        assert_eq!(params.ttft_ms, 250);
        assert_eq!(params.interval_ms, 20);
        assert_eq!(params.chunks, Some(5));

        let params = StreamParams::from_query(Some("interval_ms=10"));
        assert_eq!(params.interval_ms, 10);
    }

    #[test]
    fn stream_params_floor_interval_and_ignore_junk() {
        assert_eq!(
            StreamParams::from_query(Some("interval_ms=0")).interval_ms,
            1
        );
        assert_eq!(
            StreamParams::from_query(Some("chunks=abc&ttft_ms=-1")).chunks,
            None
        );
    }

    #[test]
    fn header_knobs_win_over_the_query_string() {
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-ttft-ms", "250".parse().unwrap());
        headers.insert("x-interval-ms", "30".parse().unwrap());
        headers.insert("x-chunks", "7".parse().unwrap());
        let params = StreamParams::from_query(Some("ttft_ms=100&interval_ms=20&chunks=5"))
            .with_headers(&headers);
        assert_eq!(params.ttft_ms, 250);
        assert_eq!(params.interval_ms, 30);
        assert_eq!(params.chunks, Some(7));
    }

    #[test]
    fn header_knobs_floor_interval_and_ignore_junk() {
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-interval-ms", "0".parse().unwrap());
        headers.insert("x-chunks", "abc".parse().unwrap());
        let params = StreamParams::from_query(None).with_headers(&headers);
        assert_eq!(params.interval_ms, 1);
        assert_eq!(params.chunks, None);
        assert_eq!(params.ttft_ms, StreamParams::default().ttft_ms);
    }

    #[test]
    fn fault_knobs_default_off_and_read_headers() {
        let params = StreamParams::from_query(None).with_headers(&hyper::HeaderMap::new());
        assert_eq!(params.header_delay_ms, 0);
        assert_eq!(params.stall_after, None);
        assert_eq!(params.stall_ms, 0);

        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-header-delay-ms", "5000".parse().unwrap());
        headers.insert("x-stall-after", "3".parse().unwrap());
        headers.insert("x-stall-ms", "20000".parse().unwrap());
        let params = StreamParams::from_query(None).with_headers(&headers);
        assert_eq!(params.header_delay_ms, 5000);
        assert_eq!(params.stall_after, Some(3));
        assert_eq!(params.stall_ms, 20000);
    }

    #[test]
    fn extract_stream_reads_body_and_defaults_to_buffered() {
        assert!(extract_stream(br#"{"stream":true}"#));
        assert!(!extract_stream(br#"{"stream":false}"#));
        assert!(!extract_stream(b"not json"));
        assert!(!extract_stream(b"{}"));
        assert!(!extract_stream(b""));
    }

    #[test]
    fn chat_completion_is_buffered_json_with_usage() {
        let completion = chat_completion_json("chatcmpl-1", "gpt-4o", 0, 3);
        assert!(completion.starts_with('{'));
        assert!(completion.contains(r#""object":"chat.completion""#));
        assert!(completion.contains("tok0 tok1 tok2 "));
        assert!(completion.contains(r#""completion_tokens":3"#));
    }

    #[test]
    fn chat_finish_chunk_carries_the_stop_reason() {
        let frame = chat_finish_chunk_json("chatcmpl-1", "gpt-4o", 0);
        assert!(frame.starts_with("data: "));
        assert!(frame.ends_with("\n\n"));
        assert!(frame.contains(r#""finish_reason":"stop""#));
    }

    #[test]
    fn extract_model_reads_body_and_falls_back() {
        assert_eq!(extract_model(br#"{"model":"gpt-4o"}"#), "gpt-4o");
        assert_eq!(extract_model(b"not json"), "echo");
        assert_eq!(extract_model(b"{}"), "echo");
    }

    #[test]
    fn chat_chunk_is_an_sse_frame_carrying_model_and_seq() {
        let frame = chat_chunk_json("chatcmpl-1", "gpt-4o", 0, 7);
        assert!(frame.starts_with("data: "));
        assert!(frame.ends_with("\n\n"));
        assert!(frame.contains(r#""model":"gpt-4o""#));
        assert!(frame.contains(r#""seq":7"#));
        assert!(frame.contains(r#""object":"chat.completion.chunk""#));
    }
}
