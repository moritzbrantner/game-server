//! The read-only HTTP status surface of a host: its routes, its JSON and its listener.
//! [`crate::MatchHostServer`] runs it beside the transport and tells it when serving starts
//! and draining begins.

use super::host::MatchId;
use crate::LiveMatchHost;
use crate::simulation::GameSimulation;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode, header};
use hyper_util::rt::{TokioIo, TokioTimer};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;

pub const HOST_STATUS_CONTRACT_VERSION: u16 = 1;
pub const DEFAULT_HOST_STATUS_PORT: u16 = 8080;

const MAX_REQUEST_HEADER_BYTES: usize = 4 * 1024;
const MAX_CONCURRENT_STATUS_CONNECTIONS: usize = 64;
const REQUEST_HEADER_TIMEOUT: Duration = Duration::from_secs(2);
/// hyper's smallest read buffer; `MAX_REQUEST_HEADER_BYTES` is checked on the parsed head.
const HTTP_READ_BUFFER_BYTES: usize = 8 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MatchHostStatusConfig {
    pub port: u16,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct MatchFacts {
    id: MatchId,
    draining: bool,
    frozen: bool,
    max_players: usize,
}

#[derive(Debug)]
struct ProcessFacts {
    hosted_matches: usize,
    max_matches: usize,
    player_capacity: usize,
    matches: Vec<MatchFacts>,
}

#[derive(Debug)]
pub(super) struct StatusState {
    process: ProcessFacts,
    serving: AtomicBool,
    draining: AtomicBool,
    accepts_placement: bool,
}

impl StatusState {
    pub(super) fn starting(max_matches: usize, accepts_placement: bool) -> Self {
        Self {
            process: ProcessFacts {
                hosted_matches: 0,
                max_matches,
                player_capacity: 0,
                matches: Vec::new(),
            },
            serving: AtomicBool::new(false),
            draining: AtomicBool::new(false),
            accepts_placement,
        }
    }

    async fn snapshot<S: GameSimulation>(&self, host: &LiveMatchHost<S>) -> Self {
        let matches: Vec<_> = host
            .statuses()
            .await
            .into_iter()
            .map(|status| MatchFacts {
                id: status.id,
                draining: status.draining,
                frozen: status.frozen,
                max_players: status.max_players,
            })
            .collect();
        Self {
            process: ProcessFacts {
                hosted_matches: matches.len(),
                max_matches: host.max_matches(),
                player_capacity: matches.iter().map(|facts| facts.max_players).sum(),
                matches,
            },
            serving: AtomicBool::new(self.serving() && host.is_serving()),
            draining: AtomicBool::new(self.process_draining() || host.is_draining().await),
            accepts_placement: self.accepts_placement,
        }
    }

    pub(super) fn mark_serving(&self) {
        self.serving.store(true, Ordering::Release);
    }

    fn serving(&self) -> bool {
        self.serving.load(Ordering::Acquire)
    }

    pub(super) fn begin_process_drain(&self) {
        self.draining.store(true, Ordering::Release);
    }

    fn process_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    fn match_facts(&self, id: &str) -> Option<&MatchFacts> {
        self.process
            .matches
            .iter()
            .find(|facts| facts.id.as_str() == id)
    }

    fn match_draining(&self, facts: &MatchFacts) -> bool {
        self.process_draining() || facts.draining
    }

    fn match_ready(&self, facts: &MatchFacts) -> bool {
        self.serving() && !self.match_draining(facts) && !facts.frozen
    }

    fn process_ready(&self) -> bool {
        self.serving()
            && !self.process_draining()
            && ((self.accepts_placement && self.process.hosted_matches == 0)
                || self
                    .process
                    .matches
                    .iter()
                    .any(|facts| self.match_ready(facts)))
    }

    fn process_status_json(&self) -> String {
        let matches = self
            .process
            .matches
            .iter()
            .map(|facts| self.match_status_json(facts))
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "{{\"version\":{HOST_STATUS_CONTRACT_VERSION},\"healthy\":true,\"ready\":{},\"draining\":{},\"capacity\":{{\"hostedMatches\":{},\"maxMatches\":{},\"remainingMatches\":{},\"playerCapacity\":{}}},\"matches\":[{matches}]}}",
            self.process_ready(),
            self.process_draining(),
            self.process.hosted_matches,
            self.process.max_matches,
            self.process
                .max_matches
                .saturating_sub(self.process.hosted_matches),
            self.process.player_capacity,
        )
    }

    fn match_status_json(&self, facts: &MatchFacts) -> String {
        format!(
            "{{\"id\":\"{}\",\"healthy\":true,\"ready\":{},\"draining\":{},\"frozen\":{},\"maxPlayers\":{}}}",
            facts.id,
            self.match_ready(facts),
            self.match_draining(facts),
            facts.frozen,
            facts.max_players,
        )
    }
}

/// Answers status requests until `stop` receives a message.
pub(super) async fn serve_status_listener<S: GameSimulation>(
    listener: TcpListener,
    state: Arc<StatusState>,
    host: LiveMatchHost<S>,
    mut stop: mpsc::Receiver<()>,
) -> std::io::Result<()> {
    let connections = Arc::new(Semaphore::new(MAX_CONCURRENT_STATUS_CONNECTIONS));
    let mut http = http1::Builder::new();
    http.timer(TokioTimer::new())
        .header_read_timeout(REQUEST_HEADER_TIMEOUT)
        .max_buf_size(HTTP_READ_BUFFER_BYTES);
    let mut requests = JoinSet::new();
    loop {
        tokio::select! {
            _ = stop.recv() => return Ok(()),
            _ = requests.join_next(), if !requests.is_empty() => {},
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
                    continue;
                };
                let state = Arc::clone(&state);
                let host = host.clone();
                let service = service_fn(move |request| {
                    let state = Arc::clone(&state);
                    let host = host.clone();
                    async move { respond(&request, &state, &host).await }
                });
                let connection = http.serve_connection(TokioIo::new(stream), service);
                requests.spawn(async move {
                    let _permit = permit;
                    if let Err(error) = connection.await {
                        eprintln!("host status request failed: {error}");
                    }
                });
            }
        }
    }
}

async fn respond<S: GameSimulation>(
    request: &Request<Incoming>,
    state: &StatusState,
    host: &LiveMatchHost<S>,
) -> Result<Response<String>, hyper::http::Error> {
    let response = if request_head_bytes(request) > MAX_REQUEST_HEADER_BYTES {
        HttpResponse {
            status: StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
            body: "{\"error\":\"request-header-too-large\"}".to_owned(),
            extra_headers: &[],
        }
    } else {
        let snapshot = state.snapshot(host).await;
        route_request(request.method(), request.uri().path(), &snapshot)
    };
    let mut builder = Response::builder()
        .status(response.status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        // One request per connection, as before, so the connection limit bounds requests.
        .header(header::CONNECTION, "close");
    for (name, value) in response.extra_headers {
        builder = builder.header(*name, *value);
    }
    builder.body(response.body)
}

/// The request line and header block as sent. hyper's read buffer cannot be smaller
/// than 8 KiB, so the status server's own 4 KiB head limit is checked here.
fn request_head_bytes<B>(request: &Request<B>) -> usize {
    let request_line = request.method().as_str().len()
        + " ".len()
        + request.uri().to_string().len()
        + " HTTP/1.1\r\n".len();
    let headers: usize = request
        .headers()
        .iter()
        .map(|(name, value)| name.as_str().len() + ": ".len() + value.len() + "\r\n".len())
        .sum();
    request_line + headers + "\r\n".len()
}

struct HttpResponse {
    status: StatusCode,
    body: String,
    extra_headers: &'static [(&'static str, &'static str)],
}

fn route_request(method: &Method, path: &str, state: &StatusState) -> HttpResponse {
    if method != Method::GET {
        return HttpResponse {
            status: StatusCode::METHOD_NOT_ALLOWED,
            body: "{\"error\":\"method-not-allowed\"}".to_owned(),
            extra_headers: &[("Allow", "GET")],
        };
    }

    match path {
        "/healthz" => ok("{\"healthy\":true}".to_owned()),
        "/readyz" => readiness_response(state.process_ready(), state.process_draining()),
        "/status" => ok(state.process_status_json()),
        _ => route_match_request(path, state).unwrap_or_else(not_found),
    }
}

fn route_match_request(path: &str, state: &StatusState) -> Option<HttpResponse> {
    let rest = path.strip_prefix("/matches/")?;
    let (id, endpoint) = rest.split_once('/')?;
    if id.is_empty() || endpoint.contains('/') {
        return None;
    }
    let facts = state.match_facts(id)?;
    match endpoint {
        "healthz" => Some(ok(format!("{{\"id\":\"{}\",\"healthy\":true}}", facts.id))),
        "readyz" => Some(match_readiness_response(state, facts)),
        "status" => Some(ok(state.match_status_json(facts))),
        _ => None,
    }
}

fn match_readiness_response(state: &StatusState, facts: &MatchFacts) -> HttpResponse {
    let ready = state.match_ready(facts);
    let body = format!(
        "{{\"id\":\"{}\",\"ready\":{ready},\"draining\":{},\"frozen\":{}}}",
        facts.id,
        state.match_draining(facts),
        facts.frozen,
    );
    response_for_readiness(ready, body)
}

fn readiness_response(ready: bool, draining: bool) -> HttpResponse {
    response_for_readiness(
        ready,
        format!("{{\"ready\":{ready},\"draining\":{draining}}}"),
    )
}

fn response_for_readiness(ready: bool, body: String) -> HttpResponse {
    if ready {
        ok(body)
    } else {
        HttpResponse {
            status: StatusCode::SERVICE_UNAVAILABLE,
            body,
            extra_headers: &[],
        }
    }
}

fn ok(body: String) -> HttpResponse {
    HttpResponse {
        status: StatusCode::OK,
        body,
        extra_headers: &[],
    }
}

fn not_found() -> HttpResponse {
    HttpResponse {
        status: StatusCode::NOT_FOUND,
        body: "{\"error\":\"not-found\"}".to_owned(),
        extra_headers: &[],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::tests::test_support::http_get as http;
    use crate::{DemoSimulation, MatchHost};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    fn state() -> StatusState {
        StatusState {
            process: ProcessFacts {
                hosted_matches: 2,
                max_matches: 2,
                player_capacity: 8,
                matches: vec![
                    MatchFacts {
                        id: MatchId::new("alpha").unwrap(),
                        draining: false,
                        frozen: false,
                        max_players: 4,
                    },
                    MatchFacts {
                        id: MatchId::new("beta").unwrap(),
                        draining: false,
                        frozen: true,
                        max_players: 4,
                    },
                ],
            },
            serving: AtomicBool::new(true),
            draining: AtomicBool::new(false),
            accepts_placement: false,
        }
    }

    #[test]
    fn startup_is_unready_until_transport_signals_serving() {
        let state = state();
        state.serving.store(false, Ordering::Release);

        let starting = route_request(&Method::GET, "/readyz", &state);
        assert_eq!(starting.status, 503);
        assert!(!state.process_ready());

        state.mark_serving();
        let ready = route_request(&Method::GET, "/readyz", &state);
        assert_eq!(ready.status, 200);
    }

    #[test]
    fn status_separates_service_readiness_from_match_placement_capacity() {
        let state = state();
        assert!(state.process_ready());
        let response = route_request(&Method::GET, "/readyz", &state);
        assert_eq!(response.status, 200);
        assert_eq!(state.process.max_matches, state.process.hosted_matches);
    }

    #[test]
    fn process_drain_makes_process_and_matches_unready_without_failing_health() {
        let state = state();
        state.begin_process_drain();

        let process_ready = route_request(&Method::GET, "/readyz", &state);
        assert_eq!(process_ready.status, 503);
        assert!(process_ready.body.contains("\"draining\":true"));

        let match_ready = route_request(&Method::GET, "/matches/alpha/readyz", &state);
        assert_eq!(match_ready.status, 503);
        assert!(match_ready.body.contains("\"draining\":true"));

        let health = route_request(&Method::GET, "/healthz", &state);
        assert_eq!(health.status, 200);
    }

    #[test]
    fn frozen_match_is_unready_while_other_match_keeps_process_ready() {
        let state = state();
        let frozen = route_request(&Method::GET, "/matches/beta/readyz", &state);
        assert_eq!(frozen.status, 503);
        assert!(frozen.body.contains("\"frozen\":true"));

        let process = route_request(&Method::GET, "/readyz", &state);
        assert_eq!(process.status, 200);
    }

    #[test]
    fn status_routes_fail_closed_for_unknown_matches_and_mutating_methods() {
        let state = state();
        let missing = route_request(&Method::GET, "/matches/missing/status", &state);
        assert_eq!(missing.status, 404);

        let post = route_request(&Method::POST, "/status", &state);
        assert_eq!(post.status, 405);
        assert_eq!(post.extra_headers, &[("Allow", "GET")]);
    }

    async fn raw(port: u16, request: &[u8]) -> String {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        stream.write_all(request).await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        response
    }

    #[tokio::test]
    async fn listener_keeps_the_wire_contract_and_its_header_limits() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(StatusState::starting(1, true));
        let host = LiveMatchHost::new(MatchHost::<DemoSimulation>::new(1).unwrap());
        let (stop, stop_receiver) = mpsc::channel(1);
        let server = tokio::spawn(serve_status_listener(listener, state, host, stop_receiver));

        let health = http(port, "/healthz?probe=1").await;
        assert!(health.starts_with("HTTP/1.1 200 OK\r\n"), "{health}");
        assert!(health.contains("content-type: application/json\r\n"));
        assert!(health.contains("cache-control: no-store\r\n"));
        assert!(health.contains("connection: close\r\n"));
        assert!(health.ends_with("\r\n\r\n{\"healthy\":true}"), "{health}");

        // No transport is serving, so the process is not ready yet.
        let ready = http(port, "/readyz").await;
        assert!(ready.starts_with("HTTP/1.1 503 Service Unavailable\r\n"));
        assert!(
            ready.ends_with("{\"ready\":false,\"draining\":false}"),
            "{ready}"
        );
        let missing = http(port, "/matches/missing/status").await;
        assert!(missing.starts_with("HTTP/1.1 404 Not Found\r\n"));
        assert!(missing.ends_with("{\"error\":\"not-found\"}"));

        let post = raw(port, b"POST /status HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(post.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"));
        assert!(post.contains("allow: GET\r\n"));
        assert!(post.ends_with("{\"error\":\"method-not-allowed\"}"));

        let padding = "a".repeat(MAX_REQUEST_HEADER_BYTES);
        let large = raw(
            port,
            format!("GET /status HTTP/1.1\r\nHost: localhost\r\nX-Pad: {padding}\r\n\r\n")
                .as_bytes(),
        )
        .await;
        assert!(large.starts_with("HTTP/1.1 431 Request Header Fields Too Large\r\n"));
        assert!(large.ends_with("{\"error\":\"request-header-too-large\"}"));

        // A client that never finishes its header is closed after the header timeout.
        let mut idle = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        idle.write_all(b"GET /status HTTP/1.1\r\n").await.unwrap();
        let mut rest = Vec::new();
        tokio::time::timeout(REQUEST_HEADER_TIMEOUT * 5, idle.read_to_end(&mut rest))
            .await
            .expect("an incomplete header must be cut off")
            .unwrap();

        stop.send(()).await.unwrap();
        server.await.unwrap().unwrap();
    }
}
