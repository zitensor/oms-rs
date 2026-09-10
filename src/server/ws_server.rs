//! 策略端接入的 WebSocket 服务端。
//!
//! 移植自 mds-rs/src/server/ws_server.rs，语义对齐
//! infrastructure/TradingUtils/baseWssServer.py。
//!
//! 关键语义：`?session=xxx` 表示 client 重连，直接复用该 connection_id，
//! 使 OMS 侧的订单上下文（OrderPool）不丢失（baseWssServer.py:68-76）。

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axum::{
    extract::{
        ws::{Message, WebSocket},
        Query, State, WebSocketUpgrade,
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::metrics::ServiceMetrics;

/// 从 client 收到的一条原始消息
#[derive(Debug, Clone)]
pub struct ClientMessage {
    pub connection_id: String,
    pub data: String,
}

#[derive(Clone)]
pub struct WsServer {
    inner: Arc<WsServerInner>,
}

struct WsServerInner {
    connections: DashMap<String, mpsc::UnboundedSender<Message>>,
    connection_counter: AtomicU64,
    message_tx: mpsc::UnboundedSender<ClientMessage>,
    close_tx: mpsc::UnboundedSender<String>,
    metrics: Arc<ServiceMetrics>,
}

#[derive(Deserialize)]
struct WsQuery {
    session: Option<String>,
}

impl WsServer {
    pub fn new(
        message_tx: mpsc::UnboundedSender<ClientMessage>,
        close_tx: mpsc::UnboundedSender<String>,
    ) -> Self {
        Self::new_with_metrics(message_tx, close_tx, Arc::new(ServiceMetrics::default()))
    }

    pub fn new_with_metrics(
        message_tx: mpsc::UnboundedSender<ClientMessage>,
        close_tx: mpsc::UnboundedSender<String>,
        metrics: Arc<ServiceMetrics>,
    ) -> Self {
        Self {
            inner: Arc::new(WsServerInner {
                connections: DashMap::new(),
                connection_counter: AtomicU64::new(1),
                message_tx,
                close_tx,
                metrics,
            }),
        }
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/", get(ws_handler))
            .route("/healthz", get(healthz_handler))
            .route("/readyz", get(readyz_handler))
            .route("/status", get(status_handler))
            .with_state(self.clone())
    }

    /// 对应 baseWssServer.py::send_message_to_client。
    /// 连接不存在时记 error 并返回 false（Python 同样只记日志不抛异常）。
    pub fn send_message_to_client(&self, connection_id: &str, message: &serde_json::Value) -> bool {
        let Some(tx) = self.inner.connections.get(connection_id) else {
            warn!(
                "no connection ({}) when sending: {}",
                connection_id, message
            );
            return false;
        };
        if tx.send(Message::Text(message.to_string())).is_err() {
            warn!("Fail to send msg to client {}", connection_id);
            drop(tx);
            self.close_connection(connection_id);
            return false;
        }
        true
    }

    fn close_connection(&self, connection_id: &str) {
        if self.inner.connections.remove(connection_id).is_some() {
            let _ = self.inner.close_tx.send(connection_id.to_string());
        }
    }

    pub fn connection_count(&self) -> usize {
        self.inner.connections.len()
    }
}

async fn healthz_handler() -> &'static str {
    "OK"
}

async fn readyz_handler(State(server): State<WsServer>) -> impl IntoResponse {
    if server.inner.metrics.exchange_connected() {
        (StatusCode::OK, "READY")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "EXCHANGE_NOT_CONNECTED")
    }
}

async fn status_handler(State(server): State<WsServer>) -> axum::Json<crate::metrics::StatusSnapshot> {
    axum::Json(server.inner.metrics.snapshot(server.connection_count()))
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    Query(query): Query<WsQuery>,
    State(server): State<WsServer>,
) -> Response {
    ws.on_upgrade(move |socket| handle_socket(socket, query, server))
}

async fn handle_socket(socket: WebSocket, query: WsQuery, server: WsServer) {
    let connection_id = match query.session.filter(|s| !s.is_empty()) {
        Some(session) => {
            info!("client connection ready with session: {}", session);
            session
        }
        None => {
            let id = server
                .inner
                .connection_counter
                .fetch_add(1, Ordering::Relaxed);
            let cid = id.to_string();
            info!(
                "client connection ready with session: None, connection_i: {}",
                cid
            );
            cid
        }
    };

    let (mut ws_sink, mut ws_stream) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();

    server.inner.connections.insert(connection_id.clone(), tx);

    let conn_id_out = connection_id.clone();
    let send_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if ws_sink.send(msg).await.is_err() {
                debug!("WebSocket send error for {}", conn_id_out);
                break;
            }
        }
    });

    loop {
        match ws_stream.next().await {
            Some(Ok(Message::Text(text))) => {
                info!("receive from {}: {}", connection_id, text);
                let _ = server.inner.message_tx.send(ClientMessage {
                    connection_id: connection_id.clone(),
                    data: text,
                });
            }
            Some(Ok(Message::Close(_))) => {
                info!("Client {} sent close", connection_id);
                break;
            }
            Some(Ok(_)) => {}
            Some(Err(e)) => {
                warn!("error {} when connecting with client {}", e, connection_id);
                break;
            }
            None => break,
        }
    }

    send_task.abort();
    server.close_connection(&connection_id);
    info!("Connection closed: {}", connection_id);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn send_to_missing_connection_returns_false() {
        let (mtx, _mrx) = mpsc::unbounded_channel();
        let (ctx, _crx) = mpsc::unbounded_channel();
        let server = WsServer::new(mtx, ctx);
        assert_eq!(server.connection_count(), 0);
        assert!(!server.send_message_to_client("nope", &serde_json::json!({"a":1})));
    }
}
