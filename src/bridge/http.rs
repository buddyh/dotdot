use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::header::{AUTHORIZATION, CONTENT_TYPE};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, oneshot};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::handshake::server::create_response_with_body;
use tokio_tungstenite::tungstenite::protocol::Role;
use tracing::{debug, warn};

use crate::bridge::server::{Bridge, ProactiveCallError, verify_bearer_header};

pub(crate) const MAX_HTTP_BODY_BYTES: usize = 64 * 1024;

type HttpResponse = Response<Full<Bytes>>;

/// Limits that keep a LAN client from holding HTTP connections open forever.
#[derive(Debug, Clone, Copy)]
pub(crate) struct HttpLimits {
    /// Time a client has to send a full request head. Hyper also applies it to
    /// idle keep-alive connections waiting for the next request.
    pub header_read_timeout: Duration,
    /// Time a client has to send a full request body.
    pub body_read_timeout: Duration,
    /// Connections served at once, not counting upgraded WebSockets.
    pub max_connections: usize,
}

impl Default for HttpLimits {
    fn default() -> Self {
        Self {
            header_read_timeout: Duration::from_secs(10),
            body_read_timeout: Duration::from_secs(10),
            max_connections: 64,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StartCallRequest {
    device_id: String,
    prompt: Option<String>,
}

pub(crate) async fn serve_connection(
    stream: TcpStream,
    peer_addr: SocketAddr,
    bridge: Arc<Bridge>,
    _permit: OwnedSemaphorePermit,
) {
    let header_read_timeout = bridge.http_limits().header_read_timeout;
    let shutdown_bridge = Arc::clone(&bridge);
    let service = service_fn(move |req| {
        // Route on a tracked task so bridge shutdown waits for it.
        let (tx, rx) = oneshot::channel();
        let route_bridge = Arc::clone(&bridge);
        bridge.spawn_tracked(async move {
            let _ = tx.send(route(req, peer_addr, route_bridge).await);
        });
        rx
    });
    // The header timeout stops once a WebSocket upgrade hands the socket off.
    let connection = hyper::server::conn::http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(header_read_timeout)
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades();
    let mut connection = std::pin::pin!(connection);
    let result = tokio::select! {
        result = connection.as_mut() => result,
        _ = shutdown_bridge.shutting_down() => {
            // Answer a request already in flight, then close.
            connection.as_mut().graceful_shutdown();
            connection.await
        }
    };
    if let Err(err) = result {
        debug!(%peer_addr, %err, "HTTP connection ended with error");
    }
}

async fn route(req: Request<Incoming>, peer_addr: SocketAddr, bridge: Arc<Bridge>) -> HttpResponse {
    let auth = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    let path = req.uri().path();
    let is_api = path == "/api" || path.starts_with("/api/");
    // The control API has its own token so a satellite's token cannot start calls.
    let expected = if is_api {
        match bridge.api_token() {
            Some(token) => token,
            None => {
                return error_response(
                    StatusCode::FORBIDDEN,
                    "api_disabled",
                    "the HTTP control API is off; set the bridge's api_token_env variable",
                );
            }
        }
    } else {
        bridge.token()
    };
    if !verify_bearer_header(auth, expected) {
        warn!(%peer_addr, path, "Rejected request with missing or invalid Bearer token");
        return error_response(StatusCode::UNAUTHORIZED, "unauthorized", "unauthorized");
    }

    if is_api {
        return api(req, &bridge).await;
    }
    upgrade_websocket(req, peer_addr, bridge)
}

async fn api(req: Request<Incoming>, bridge: &Bridge) -> HttpResponse {
    match (req.method(), req.uri().path()) {
        (&Method::GET, "/api/devices") => {
            json_response(StatusCode::OK, json!({ "devices": bridge.list_devices() }))
        }
        (&Method::POST, "/api/calls") => start_call(req, bridge).await,
        (&Method::POST, "/api/calls/stop") => {
            let status = if bridge.stop_active_call("http_stop").await {
                "stopped"
            } else {
                "idle"
            };
            json_response(StatusCode::OK, json!({ "status": status }))
        }
        _ => error_response(StatusCode::NOT_FOUND, "not_found", "unknown endpoint"),
    }
}

async fn start_call(req: Request<Incoming>, bridge: &Bridge) -> HttpResponse {
    let body_read_timeout = bridge.http_limits().body_read_timeout;
    let collect = Limited::new(req.into_body(), MAX_HTTP_BODY_BYTES).collect();
    let body = match tokio::time::timeout(body_read_timeout, collect).await {
        Err(_) => {
            return error_response(
                StatusCode::REQUEST_TIMEOUT,
                "request_timeout",
                "request body was not received in time",
            );
        }
        Ok(Ok(collected)) => collected.to_bytes(),
        Ok(Err(err)) if err.is::<LengthLimitError>() => {
            return error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "payload_too_large",
                &format!("request body exceeds {MAX_HTTP_BODY_BYTES} bytes"),
            );
        }
        Ok(Err(err)) => {
            return error_response(StatusCode::BAD_REQUEST, "invalid_request", &err.to_string());
        }
    };
    let request: StartCallRequest = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(err) => {
            return error_response(StatusCode::BAD_REQUEST, "invalid_request", &err.to_string());
        }
    };
    if request.device_id.trim().is_empty() {
        return error_response(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "device_id must not be empty",
        );
    }

    match bridge
        .start_proactive_call(&request.device_id, request.prompt)
        .await
    {
        Ok(call_id) => json_response(
            StatusCode::OK,
            json!({ "status": "started", "device_id": request.device_id, "call_id": call_id }),
        ),
        Err(err) => error_response(proactive_error_status(&err), err.code(), &err.to_string()),
    }
}

fn proactive_error_status(err: &ProactiveCallError) -> StatusCode {
    match err {
        ProactiveCallError::UnsupportedPrompt => StatusCode::BAD_REQUEST,
        ProactiveCallError::DeviceOffline(_) => StatusCode::NOT_FOUND,
        ProactiveCallError::DeviceMuted(_)
        | ProactiveCallError::Busy
        | ProactiveCallError::Cancelled => StatusCode::CONFLICT,
        ProactiveCallError::OptedOut(_) | ProactiveCallError::Rejected { .. } => {
            StatusCode::FORBIDDEN
        }
        ProactiveCallError::Backend(crate::backends::BackendError::Auth(_)) => {
            StatusCode::UNAUTHORIZED
        }
        ProactiveCallError::Backend(_) => StatusCode::BAD_GATEWAY,
    }
}

fn upgrade_websocket(
    mut req: Request<Incoming>,
    peer_addr: SocketAddr,
    bridge: Arc<Bridge>,
) -> HttpResponse {
    let Ok(response) = create_response_with_body(&req, Full::default) else {
        return error_response(
            StatusCode::BAD_REQUEST,
            "websocket_upgrade_required",
            "expected a WebSocket upgrade or an /api endpoint",
        );
    };
    let on_upgrade = hyper::upgrade::on(&mut req);
    let session_bridge = Arc::clone(&bridge);
    session_bridge.spawn_tracked(async move {
        match on_upgrade.await {
            Ok(upgraded) => {
                let ws =
                    WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, None)
                        .await;
                bridge.serve_satellite(ws, peer_addr).await;
            }
            Err(err) => debug!(%peer_addr, %err, "WebSocket upgrade failed"),
        }
    });

    response
}

fn json_response(status: StatusCode, body: Value) -> HttpResponse {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("valid JSON response")
}

fn error_response(status: StatusCode, code: &str, message: &str) -> HttpResponse {
    json_response(status, json!({ "error": code, "message": message }))
}
