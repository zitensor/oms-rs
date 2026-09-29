//! Binance private order streams.
//!
//! Spot uses the current WebSocket API signed subscription. USDⓈ-M, COIN-M
//! and portfolio margin retain their listenKey streams.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tracing::{error, info, warn};
use uuid::Uuid;

use super::rest::{value_text, BinanceRest};
use super::sign::sign_ws_params;
use crate::constants::{PRODUCT_BINANCE_MARGIN, PRODUCT_BINANCE_SPOT, STATE_CLOSED, STATE_OPEN};
use crate::core::order::now_ms;
use crate::exchange::types::{AdapterError, OrderUpdate};
use crate::exchange::ws::{WsClient, WsFrame};
use crate::metrics::ServiceMetrics;

const RECONNECT_WAIT_SECS: u64 = 3;
const RECV_TIMEOUT_SECS: u64 = 30;
const SILENCE_TIMEOUT_SECS: u64 = 5 * 60;
const LISTEN_KEY_KEEPALIVE_SECS: u64 = 30 * 60;
const SPOT_SUBSCRIBE_TIMEOUT_SECS: u64 = 5;

/// Both wallets must be subscribed before the combined OMS reports connected.
pub struct StreamConnectivity {
    states: std::sync::Mutex<[bool; 2]>,
    metrics: Arc<ServiceMetrics>,
}
impl StreamConnectivity {
    pub fn new(metrics: Arc<ServiceMetrics>) -> Self {
        Self {
            states: std::sync::Mutex::new([false; 2]),
            metrics,
        }
    }
    fn set(&self, index: usize, connected: bool) {
        let mut states = self.states.lock().unwrap();
        states[index] = connected;
        self.metrics
            .set_exchange_connected(states.iter().all(|v| *v));
    }
}

pub struct BinanceWss {
    url: String,
    api_key: String,
    secret_key: String,
    product_type: String,
    rest: Arc<BinanceRest>,
    metrics: Arc<ServiceMetrics>,
    connectivity: Option<(Arc<StreamConnectivity>, usize)>,
}

impl BinanceWss {
    pub fn new(
        url: String,
        api_key: String,
        secret_key: String,
        product_type: String,
        rest: Arc<BinanceRest>,
    ) -> Self {
        Self::new_with_metrics(
            url,
            api_key,
            secret_key,
            product_type,
            rest,
            Arc::new(ServiceMetrics::default()),
        )
    }

    pub fn new_with_metrics(
        url: String,
        api_key: String,
        secret_key: String,
        product_type: String,
        rest: Arc<BinanceRest>,
        metrics: Arc<ServiceMetrics>,
    ) -> Self {
        Self {
            url,
            api_key,
            secret_key,
            product_type,
            rest,
            metrics,
            connectivity: None,
        }
    }

    pub fn with_connectivity(mut self, state: Arc<StreamConnectivity>, index: usize) -> Self {
        self.connectivity = Some((state, index));
        self
    }

    fn set_connected(&self, connected: bool) {
        if let Some((state, index)) = &self.connectivity {
            state.set(*index, connected);
        } else {
            self.metrics.set_exchange_connected(connected);
        }
    }

    pub async fn run(self, tx: mpsc::UnboundedSender<OrderUpdate>) {
        loop {
            if self.rest.is_spot_websocket_api() {
                self.run_spot_connection(&tx).await;
            } else {
                self.run_listen_key_connection(&tx).await;
            }
            warn!("binance private ws disconnected, reconnecting");
            tokio::time::sleep(Duration::from_secs(RECONNECT_WAIT_SECS)).await;
        }
    }

    async fn run_spot_connection(&self, tx: &mpsc::UnboundedSender<OrderUpdate>) {
        let mut ws = WsClient::new(self.url.clone());
        if !ws.connect().await {
            return;
        }

        let Some(renew_at) = self.subscribe_ws(&mut ws, tx).await else {
            ws.disconnect().await;
            return;
        };
        info!(product=%self.product_type, "binance user data stream subscribed");
        self.set_connected(true);
        self.receive_loop(&mut ws, tx, false, renew_at).await;
        self.set_connected(false);
        ws.disconnect().await;
    }

    async fn subscribe_ws(
        &self,
        ws: &mut WsClient,
        tx: &mpsc::UnboundedSender<OrderUpdate>,
    ) -> Option<Option<tokio::time::Instant>> {
        let request_id = Uuid::new_v4().to_string();
        let (subscribe, renew_at) = if self.rest.uses_margin_token() {
            let (token, expires) = match self.rest.margin_listen_token().await {
                Ok(result) => result,
                Err(_) => {
                    error!("cannot create Binance cross margin listen token");
                    return None;
                }
            };
            let renewal_ms = (expires - now_ms() - 60_000).max(1000) as u64;
            (
                json!({"id": request_id, "method": "userDataStream.subscribe.listenToken", "params": {"listenToken": token}}),
                Some(tokio::time::Instant::now() + Duration::from_millis(renewal_ms)),
            )
        } else {
            let timestamp = now_ms();
            let mut signing = BTreeMap::new();
            signing.insert("apiKey".to_string(), self.api_key.clone());
            signing.insert("timestamp".to_string(), timestamp.to_string());
            let signature = sign_ws_params(&self.secret_key, &signing);
            (
                json!({"id": request_id, "method": "userDataStream.subscribe.signature", "params": {
                    "apiKey": self.api_key, "timestamp": timestamp, "signature": signature
                }}),
                None,
            )
        };
        if !ws.send_json(&subscribe).await
            || !self.await_spot_subscription(ws, &request_id, tx).await
        {
            return None;
        }
        Some(renew_at)
    }

    async fn await_spot_subscription(
        &self,
        ws: &mut WsClient,
        request_id: &str,
        tx: &mpsc::UnboundedSender<OrderUpdate>,
    ) -> bool {
        let deadline =
            tokio::time::Instant::now() + Duration::from_secs(SPOT_SUBSCRIBE_TIMEOUT_SECS);
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                error!("binance spot user data subscription timed out");
                return false;
            }
            match tokio::time::timeout(remaining, ws.recv()).await {
                Ok(Some(WsFrame::Json(msg))) => {
                    if msg.get("id").and_then(Value::as_str) == Some(request_id) {
                        let status = msg.get("status").and_then(value_i64).unwrap_or(0);
                        if status == 200 {
                            return true;
                        }
                        error!("binance spot subscription rejected: {}", msg);
                        return false;
                    }
                    if self.dispatch(&msg, tx) {
                        return false;
                    }
                }
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => {
                    error!("binance spot connection closed before subscription ack");
                    return false;
                }
            }
        }
    }

    async fn run_listen_key_connection(&self, tx: &mpsc::UnboundedSender<OrderUpdate>) {
        let listen_key = match self.rest.create_listen_key().await {
            Ok(key) => key,
            Err(e) => {
                error!("cannot create Binance listenKey: {}", e);
                return;
            }
        };
        let url = format!("{}/ws/{}", self.url.trim_end_matches('/'), listen_key);
        let mut ws = WsClient::new(url);
        if !ws.connect().await {
            let _ = self.rest.close_listen_key().await;
            return;
        }

        self.set_connected(true);
        self.receive_loop(&mut ws, tx, true, None).await;
        self.set_connected(false);
        ws.disconnect().await;
        if let Err(e) = self.rest.close_listen_key().await {
            warn!("cannot close Binance listenKey: {}", e);
        }
    }

    async fn receive_loop(
        &self,
        ws: &mut WsClient,
        tx: &mpsc::UnboundedSender<OrderUpdate>,
        keepalive: bool,
        mut renew_at: Option<tokio::time::Instant>,
    ) {
        let mut last_activity = tokio::time::Instant::now();
        let mut last_keepalive = tokio::time::Instant::now();
        loop {
            match tokio::time::timeout(Duration::from_secs(RECV_TIMEOUT_SECS), ws.recv()).await {
                Ok(Some(WsFrame::Json(msg))) => {
                    last_activity = tokio::time::Instant::now();
                    if self.dispatch(&msg, tx) {
                        break;
                    }
                }
                Ok(Some(WsFrame::Text(text))) => {
                    last_activity = tokio::time::Instant::now();
                    // Kept for parity with the Python client. Binance normally
                    // uses protocol-level ping, handled by tungstenite.
                    if text == "ping" && !ws.send_text("pong").await {
                        break;
                    }
                }
                Ok(Some(WsFrame::Other)) => {
                    last_activity = tokio::time::Instant::now();
                }
                Ok(None) => break,
                Err(_) => {
                    if last_activity.elapsed() > Duration::from_secs(SILENCE_TIMEOUT_SECS) {
                        warn!(
                            "binance ws silent for {:?}, assuming dead connection",
                            last_activity.elapsed()
                        );
                        break;
                    }
                }
            }

            if renew_at.is_some_and(|at| tokio::time::Instant::now() >= at) {
                let Some(next) = self.subscribe_ws(ws, tx).await else {
                    break;
                };
                renew_at = next;
            }
            if keepalive
                && last_keepalive.elapsed() >= Duration::from_secs(LISTEN_KEY_KEEPALIVE_SECS)
            {
                if let Err(e) = self.rest.keepalive_listen_key().await {
                    error!("cannot keep Binance listenKey alive: {}", e);
                    break;
                }
                last_keepalive = tokio::time::Instant::now();
            }
        }
    }

    /// Returns true when the stream should be reconnected.
    fn dispatch(&self, msg: &Value, tx: &mpsc::UnboundedSender<OrderUpdate>) -> bool {
        if msg
            .get("status")
            .and_then(value_i64)
            .is_some_and(|status| status >= 400)
        {
            error!("binance websocket request failed: {}", msg);
            return true;
        }

        // WebSocket API wraps spot events as {subscriptionId, event:{...}}.
        // Legacy/listenKey streams deliver the event object directly.
        let event = msg.get("event").filter(|v| v.is_object()).unwrap_or(msg);
        let event_type = event.get("e").and_then(Value::as_str).unwrap_or("");
        if matches!(
            event_type,
            "listenKeyExpired" | "eventStreamTerminated" | "serverShutdown"
        ) {
            warn!("binance user data stream expired: {}", event);
            return true;
        }

        let result = match event_type {
            "ORDER_TRADE_UPDATE" => event
                .get("o")
                .ok_or_else(|| AdapterError::Parse(format!("missing o in {}", event)))
                .and_then(|order| normalize_ws_order(order, &self.product_type)),
            "executionReport" => normalize_ws_order(event, &self.product_type),
            "" => return false,
            _ => {
                info!("unhandled Binance user event {}: {}", event_type, event);
                return false;
            }
        };

        match result {
            Ok(update) => {
                let _ = tx.send(update);
            }
            Err(e) => error!("cannot normalize Binance order update: {} ({})", e, event),
        }
        false
    }
}

pub fn normalize_ws_order(order: &Value, product_type: &str) -> Result<OrderUpdate, AdapterError> {
    let exchange_order_id = value_text(order.get("i"))
        .filter(|s| !s.is_empty() && s != "null")
        .ok_or_else(|| AdapterError::Parse(format!("missing i in {}", order)))?;
    let executed_size = required_text(order, "z")?;
    let size = required_text(order, "q")?;
    let unfilled = decimal(&size)? - decimal(&executed_size)?;
    let avg_price = if decimal(&executed_size)? <= Decimal::ZERO {
        "0".to_string()
    } else if matches!(product_type, PRODUCT_BINANCE_SPOT | PRODUCT_BINANCE_MARGIN) {
        let quote = decimal(&required_text(order, "Z")?)?;
        if quote > Decimal::ZERO {
            (quote / decimal(&executed_size)?).to_string()
        } else {
            "0".into()
        }
    } else {
        value_text(order.get("ap")).unwrap_or_else(|| "0".into())
    };
    let status = order.get("X").and_then(Value::as_str).unwrap_or("");

    // Spot executionReport uses `c` for the cancel request's newly generated
    // client id and `C` for the original order client id.  The OMS cache is
    // keyed by the original id, so a cancel update must prefer `C`; otherwise
    // the order remains OPEN until the slower REST reconciliation runs.
    let client_order_id = if status == "CANCELED" {
        value_text(order.get("C"))
            .filter(|value| !value.is_empty())
            .or_else(|| value_text(order.get("c")))
    } else {
        value_text(order.get("c"))
    }
    .ok_or_else(|| AdapterError::Parse(format!("missing c/C in {}", order)))?;

    Ok(OrderUpdate {
        topic: crate::exchange::types::TOPIC_CUMULATIVE.into(),
        exchange_order_id,
        client_order_id,
        last_update_timestamp: order
            .get("T")
            .and_then(value_i64)
            .or_else(|| order.get("E").and_then(value_i64))
            .unwrap_or_else(now_ms),
        state: if matches!(status, "NEW" | "PARTIALLY_FILLED") {
            STATE_OPEN.into()
        } else {
            STATE_CLOSED.into()
        },
        avg_price,
        size: Some(size),
        unfilled_amount: unfilled.to_string(),
        executed_size,
        executed_val: None,
        filled_amount: None,
        filled_cash_amount: None,
    })
}

fn required_text(order: &Value, key: &str) -> Result<String, AdapterError> {
    value_text(order.get(key))
        .ok_or_else(|| AdapterError::Parse(format!("missing {} in {}", key, order)))
}

fn decimal(value: &str) -> Result<Decimal, AdapterError> {
    Decimal::from_str(value)
        .map_err(|e| AdapterError::Parse(format!("invalid decimal {:?}: {}", value, e)))
}

fn value_i64(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|n| i64::try_from(n).ok()))
        .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spot_wss() -> BinanceWss {
        let rest = Arc::new(
            BinanceRest::new(
                "https://api.binance.com".into(),
                "key".into(),
                "secret".into(),
                PRODUCT_BINANCE_SPOT.into(),
                false,
            )
            .unwrap(),
        );
        BinanceWss::new(
            "wss://ws-api.binance.com/ws-api/v3".into(),
            "key".into(),
            "secret".into(),
            PRODUCT_BINANCE_SPOT.into(),
            rest,
        )
    }

    #[test]
    fn normalizes_spot_execution_report() {
        let event: Value = serde_json::from_str(
            r#"{"e":"executionReport","E":1720021102482,"s":"BTCUSDT",
                "c":"StMakerDepth813731288474","S":"BUY","o":"LIMIT","f":"GTC",
                "q":"0.003320","p":"60261.55","X":"FILLED","i":28,
                "z":"0.003320","Z":"199.76108000","T":1720021102481}"#,
        )
        .unwrap();
        let u = normalize_ws_order(&event, PRODUCT_BINANCE_SPOT).unwrap();
        assert_eq!(u.exchange_order_id, "28");
        assert_eq!(u.client_order_id, "StMakerDepth813731288474");
        assert_eq!(u.state, STATE_CLOSED);
        // Python Decimal('199.76108000') / Decimal('0.003320') -> 60169.00
        assert_eq!(u.avg_price, "60169.00");
        assert_eq!(u.executed_size, "0.003320");
        assert_eq!(u.unfilled_amount, "0.000000");
        assert_eq!(u.last_update_timestamp, 1720021102481);
    }

    #[test]
    fn canceled_spot_report_uses_original_client_order_id() {
        let event: Value = serde_json::from_str(
            r#"{"e":"executionReport","E":1720021102482,"s":"ETHUSDT",
                "c":"generated-cancel-id","C":"SpreadTradingLevel418150884542",
                "q":"0.08300000","X":"CANCELED","i":11487766162,
                "z":"0.00000000","Z":"0","T":1720021102481}"#,
        )
        .unwrap();
        let update = normalize_ws_order(&event, PRODUCT_BINANCE_SPOT).unwrap();
        assert_eq!(update.client_order_id, "SpreadTradingLevel418150884542");
        assert_eq!(update.state, STATE_CLOSED);
    }

    #[test]
    fn normalizes_usdm_order_trade_update() {
        let order: Value = serde_json::from_str(
            r#"{"s":"BTCUSDT","c":"cid1","S":"SELL","o":"LIMIT","f":"GTC",
                "q":"1.5","p":"60000","ap":"60001.25","X":"PARTIALLY_FILLED",
                "i":888,"z":"0.5","T":1720021102481}"#,
        )
        .unwrap();
        let u = normalize_ws_order(&order, crate::constants::PRODUCT_BINANCE_SWAP).unwrap();
        assert_eq!(u.state, STATE_OPEN);
        assert_eq!(u.avg_price, "60001.25");
        assert_eq!(u.unfilled_amount, "1.0");
    }

    #[test]
    fn zero_fill_average_is_zero() {
        let event: Value =
            serde_json::from_str(r#"{"c":"cid","q":"2","X":"NEW","i":1,"z":"0","Z":"0","T":1}"#)
                .unwrap();
        let u = normalize_ws_order(&event, PRODUCT_BINANCE_SPOT).unwrap();
        assert_eq!(u.avg_price, "0");
        assert_eq!(u.unfilled_amount, "2");
    }

    #[test]
    fn malformed_event_is_rejected_without_panic() {
        let event: Value = serde_json::from_str(r#"{"e":"executionReport","i":1}"#).unwrap();
        assert!(normalize_ws_order(&event, PRODUCT_BINANCE_SPOT).is_err());
    }

    #[test]
    fn dispatches_websocket_api_wrapped_spot_event() {
        let message = json!({
            "subscriptionId": 0,
            "event": {
                "e": "executionReport",
                "E": 1720021102482_i64,
                "c": "cid-wrapped",
                "q": "2.0",
                "X": "PARTIALLY_FILLED",
                "i": 42,
                "z": "0.5",
                "Z": "50.0",
                "T": 1720021102481_i64
            }
        });
        let (tx, mut rx) = mpsc::unbounded_channel();

        assert!(!spot_wss().dispatch(&message, &tx));
        let update = rx.try_recv().unwrap();
        assert_eq!(update.exchange_order_id, "42");
        assert_eq!(update.client_order_id, "cid-wrapped");
        assert_eq!(update.avg_price, "100");
        assert_eq!(update.unfilled_amount, "1.5");
    }

    #[test]
    fn stream_termination_requests_reconnect() {
        for event_type in ["eventStreamTerminated", "serverShutdown"] {
            let (tx, mut rx) = mpsc::unbounded_channel();
            let message = json!({
                "subscriptionId": 0,
                "event": {"e": event_type, "E": 1720021102482_i64}
            });

            assert!(spot_wss().dispatch(&message, &tx));
            assert!(rx.try_recv().is_err());
        }
    }
}

#[cfg(test)]
mod margin_stream_tests {
    use super::*;
    use axum::{
        extract::{
            ws::{Message, WebSocketUpgrade},
            Query, State,
        },
        routing::{get, post},
        Json, Router,
    };
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn combined_health_requires_both_wallets_and_tracks_disconnects() {
        let metrics = Arc::new(ServiceMetrics::default());
        let health = StreamConnectivity::new(metrics.clone());
        health.set(0, true);
        assert!(!metrics.exchange_connected());
        health.set(1, true);
        assert!(metrics.exchange_connected());
        health.set(0, false);
        assert!(!metrics.exchange_connected());
        health.set(0, true);
        assert!(metrics.exchange_connected());
        health.set(1, false);
        assert!(!metrics.exchange_connected());
    }

    #[tokio::test]
    async fn cross_margin_token_subscription_renewal_and_execution_report() {
        async fn token(
            State(count): State<Arc<AtomicUsize>>,
            Query(q): Query<HashMap<String, String>>,
        ) -> Json<Value> {
            assert_eq!(q["isIsolated"], "false");
            assert!(q.contains_key("timestamp") && q.contains_key("signature"));
            let index = count.fetch_add(1, Ordering::SeqCst);
            Json(json!({"token":format!("test-token-{index}"),"expirationTime":now_ms()+120_000}))
        }
        async fn upgrade(ws: WebSocketUpgrade) -> axum::response::Response {
            ws.on_upgrade(|mut socket| async move {
                for index in 0..2 {
                    let Some(Ok(Message::Text(text))) = socket.recv().await else { panic!("no subscription") };
                    let request: Value = serde_json::from_str(&text).unwrap();
                    assert_eq!(request["method"],"userDataStream.subscribe.listenToken");
                    assert_eq!(request["params"]["listenToken"],format!("test-token-{index}"));
                    // An order event arriving before ack must still be forwarded.
                    let event = json!({"subscriptionId":0,"event":{"e":"executionReport","i":42,"c":"client", "s":"BTCUSDT", "q":"2","z":"1","Z":"123.4","X":"PARTIALLY_FILLED","T":12345}});
                    socket.send(Message::Text(event.to_string())).await.unwrap();
                    socket.send(Message::Text(json!({"id":request["id"],"status":200,"result":{"subscriptionId":0}}).to_string())).await.unwrap();
                }
            })
        }
        let count = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/sapi/v1/userListenToken", post(token))
            .route("/ws", get(upgrade))
            .with_state(count.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let rest = Arc::new(
            BinanceRest::new(
                format!("http://{addr}"),
                "key".into(),
                "secret".into(),
                "margin".into(),
                false,
            )
            .unwrap(),
        );
        let wss = BinanceWss::new(
            format!("ws://{addr}/ws"),
            "key".into(),
            "secret".into(),
            "margin".into(),
            rest,
        );
        let mut ws = WsClient::new(wss.url.clone());
        assert!(ws.connect().await);
        let (tx, mut rx) = mpsc::unbounded_channel();
        for _ in 0..2 {
            assert!(wss.subscribe_ws(&mut ws, &tx).await.unwrap().is_some());
            let update = rx.recv().await.unwrap();
            assert_eq!(update.avg_price, "123.4");
            assert_eq!(update.unfilled_amount, "1");
        }
        assert_eq!(count.load(Ordering::SeqCst), 2);
        server.abort();
    }
}
