//! Bybit 私有 WS，对齐 exchange_adapter/bybit/client.py::WssClient

use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use super::sign::gen_ws_auth_signature;
use crate::constants::{PRODUCT_BYBIT_SPOT, PRODUCT_BYBIT_SPOT_MARGIN, STATE_CLOSED, STATE_OPEN};
use crate::core::order::now_ms;
use crate::exchange::types::OrderUpdate;
use crate::exchange::ws::{WsClient, WsFrame};
use crate::metrics::ServiceMetrics;

/// client.py:131 —— recv 超时 1s，用于驱动 23:30 检查
const RECV_TIMEOUT_SECS: u64 = 1;
/// 应用层保活间隔。Bybit 私有连接空闲约 60s 就会被服务端重置，
/// 官方文档要求 20s 一次 `{"op":"ping"}`。
const PING_INTERVAL_SECS: u64 = 20;
/// client.py:131 —— 连接失败后 3s 重试
const RECONNECT_WAIT_SECS: u64 = 3;
/// 静默多久算连接已死（半开连接检测）。
///
/// 取 3 个 ping 周期：容忍 2 次丢包，再多就不该继续等了。
/// 只看"有没有收到任何帧"而不是专门盯 pong —— 正常收着订单推送就说明
/// 链路是活的，没必要因为 pong 丢一次就重连。
const SILENCE_TIMEOUT_SECS: u64 = PING_INTERVAL_SECS * 3;
const HANDSHAKE_TIMEOUT_SECS: u64 = 10;

/// utils.py:110-114
///
/// 活动状态：New / PartiallyFilled / Untriggered，其余一律 closed。
pub fn convert_order_state(state: &str) -> &'static str {
    match state {
        "New" | "PartiallyFilled" | "Untriggered" => STATE_OPEN,
        _ => STATE_CLOSED,
    }
}

/// utils.py:127-142
///
/// 把 Bybit 原始订单对象归一化。WS 推送与 REST 查单共用同一函数
/// （client.py:334 也调它）。
pub fn format_wss_order_info(o: &Value) -> Option<OrderUpdate> {
    // utils.py:128-130 —— avgPrice 可能是空串，要转成 "0"
    let avg_price = match o.get("avgPrice").and_then(|v| v.as_str()) {
        Some("") | None => "0".to_string(),
        Some(s) => s.to_string(),
    };

    // updatedTime 是字符串形式的毫秒
    let last_update = o
        .get("updatedTime")
        .and_then(|v| match v {
            Value::String(s) => s.parse::<i64>().ok(),
            Value::Number(n) => n.as_i64(),
            _ => None,
        })
        .unwrap_or(0);

    Some(OrderUpdate {
        topic: crate::exchange::types::TOPIC_CUMULATIVE.to_string(),
        exchange_order_id: str_field(o, "orderId")?,
        client_order_id: str_field(o, "orderLinkId").unwrap_or_default(),
        last_update_timestamp: last_update,
        state: convert_order_state(o.get("orderStatus").and_then(|v| v.as_str()).unwrap_or(""))
            .to_string(),
        avg_price,
        size: str_field(o, "qty"),
        unfilled_amount: str_field(o, "leavesQty").unwrap_or_default(),
        executed_size: str_field(o, "cumExecQty").unwrap_or_default(),
        executed_val: None,
        filled_amount: None,
        filled_cash_amount: None,
    })
}

/// Bybit 数值字段既可能是 string 也可能是 number，统一转 string
fn str_field(o: &Value, key: &str) -> Option<String> {
    match o.get(key)? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

pub struct BybitWss {
    url: String,
    api_key: String,
    secret_key: String,
    order_topic: String,
    metrics: Arc<ServiceMetrics>,
}

impl BybitWss {
    pub fn new(url: String, api_key: String, secret_key: String, product_type: &str) -> Self {
        Self::new_with_metrics(url, api_key, secret_key, product_type, Arc::new(ServiceMetrics::default()))
    }

    pub fn new_with_metrics(url: String, api_key: String, secret_key: String, product_type: &str, metrics: Arc<ServiceMetrics>) -> Self {
        // client.py:48-51 —— margin 订阅 order.spot
        let p = if product_type == PRODUCT_BYBIT_SPOT_MARGIN {
            PRODUCT_BYBIT_SPOT
        } else {
            product_type
        };
        Self {
            url,
            api_key,
            secret_key,
            order_topic: format!("order.{}", p),
            metrics,
        }
    }

    pub fn order_topic(&self) -> &str {
        &self.order_topic
    }

    /// 永久运行的连接循环。断线自动重连并重新 auth + 订阅。
    pub async fn run(self, tx: mpsc::UnboundedSender<OrderUpdate>) {
        let mut force_disconnected = false;

        loop {
            let mut ws = WsClient::new(self.url.clone());
            if !ws.connect().await {
                tokio::time::sleep(Duration::from_secs(RECONNECT_WAIT_SECS)).await;
                continue;
            }

            // client.py:57-59 —— 先 auth 再 subscribe
            let expires = now_ms() + 1000;
            let auth = json!({
                "op": "auth",
                "args": [self.api_key, expires, gen_ws_auth_signature(&self.secret_key, expires)]
            });
            if !ws.send_json(&auth).await {
                ws.disconnect().await;
                tokio::time::sleep(Duration::from_secs(RECONNECT_WAIT_SECS)).await;
                continue;
            }
            if !self.await_ack(&mut ws, "auth").await {
                ws.disconnect().await;
                tokio::time::sleep(Duration::from_secs(RECONNECT_WAIT_SECS)).await;
                continue;
            }
            let sub = json!({"op": "subscribe", "args": [self.order_topic]});
            if !ws.send_json(&sub).await {
                ws.disconnect().await;
                tokio::time::sleep(Duration::from_secs(RECONNECT_WAIT_SECS)).await;
                continue;
            }
            if !self.await_ack(&mut ws, "subscribe").await {
                ws.disconnect().await;
                tokio::time::sleep(Duration::from_secs(RECONNECT_WAIT_SECS)).await;
                continue;
            }
            self.metrics.set_exchange_connected(true);

            // 接收循环
            let mut last_ping = tokio::time::Instant::now();
            let mut last_activity = tokio::time::Instant::now();
            loop {
                let recv = tokio::time::timeout(
                    Duration::from_secs(RECV_TIMEOUT_SECS),
                    ws.recv(),
                )
                .await;

                match recv {
                    Ok(Some(frame)) => {
                        last_activity = tokio::time::Instant::now();
                        if let WsFrame::Json(v) = frame {
                            self.dispatch(&v, &tx);
                        }
                    }
                    // 连接断开
                    Ok(None) => break,
                    // client.py:137-149 —— 每天 23:30 后主动断一次连接。
                    // 保留该行为：Bybit 私有连接长期不断会累积状态异常。
                    Err(_) => {
                        // 半开连接检测：TCP 还在、业务层已死时 send 不报错、
                        // recv 永远超时，原来的写法会在这里无限转下去，
                        // 静默失去订单推送（Pod 却一直 Running、日志也不报错）。
                        // pong 会走上面的 Ok(Some) 分支刷新 last_activity，
                        // 故这里只需判断"多久没收到任何帧"。
                        if last_activity.elapsed() > Duration::from_secs(SILENCE_TIMEOUT_SECS) {
                            warn!(
                                "bybit ws silent for {:?}, assuming dead connection",
                                last_activity.elapsed()
                            );
                            break;
                        }
                        // 保活。Python 版靠 websockets 库自动发协议级 ping
                        // (默认 20s)，而 tokio-tungstenite 不会自动发 ——
                        // 移植时漏了这层，导致 Bybit 每 60s 就以
                        // "Connection reset without closing handshake" 踢掉连接。
                        // 重连期间的订单推送会整段丢失（撤单/成交回报收不到）。
                        if last_ping.elapsed() >= Duration::from_secs(PING_INTERVAL_SECS) {
                            if !ws.send_json(&json!({"op": "ping"})).await {
                                break;
                            }
                            last_ping = tokio::time::Instant::now();
                        }

                        let now = chrono::Local::now();
                        let (h, m) = (
                            now.format("%H").to_string().parse::<u32>().unwrap_or(0),
                            now.format("%M").to_string().parse::<u32>().unwrap_or(0),
                        );
                        if past_force_disconnect_time(h, m) {
                            if !force_disconnected {
                                force_disconnected = true;
                                info!("Force disconnect at time {}", now);
                                break;
                            }
                        } else if before_reset_time(h, m) {
                            force_disconnected = false;
                        }
                    }
                }
            }

            self.metrics.set_exchange_connected(false);
            ws.disconnect().await;
            warn!("Bybit private ws disconnected, reconnecting");
            tokio::time::sleep(Duration::from_secs(RECONNECT_WAIT_SECS)).await;
        }
    }

    async fn await_ack(&self, ws: &mut WsClient, expected_op: &str) -> bool {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(HANDSHAKE_TIMEOUT_SECS);
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                error!("Bybit {} acknowledgement timed out", expected_op);
                return false;
            }
            match tokio::time::timeout(remaining, ws.recv()).await {
                Ok(Some(WsFrame::Json(message))) => {
                    if message.get("op").and_then(Value::as_str) != Some(expected_op) {
                        continue;
                    }
                    if message.get("success").and_then(Value::as_bool) == Some(true) {
                        return true;
                    }
                    error!("Bybit {} rejected: {}", expected_op, message);
                    return false;
                }
                Ok(Some(_)) => continue,
                Ok(None) | Err(_) => {
                    error!("Bybit connection closed before {} acknowledgement", expected_op);
                    return false;
                }
            }
        }
    }

    /// client.py:178-208
    fn dispatch(&self, msg: &Value, tx: &mpsc::UnboundedSender<OrderUpdate>) {
        if msg.get("success").is_some() {
            info!("Success: {}", msg);
            return;
        }
        // pong 应答没有 success 字段，走到下面会被记成 ERROR unknown message ——
        // 每 20s 刷一条假错误，真问题会被淹掉。
        if msg.get("op").and_then(|v| v.as_str()) == Some("pong") {
            return;
        }
        let Some(topic) = msg.get("topic").and_then(|v| v.as_str()) else {
            error!("unknown message: {}", msg);
            return;
        };
        if topic != self.order_topic {
            info!("unknown message, [topic {}] : {}", topic, msg);
            return;
        }
        let Some(items) = msg.get("data").and_then(|v| v.as_array()) else {
            error!("no data array in {}", msg);
            return;
        };
        for item in items {
            match format_wss_order_info(item) {
                Some(u) => {
                    let _ = tx.send(u);
                }
                None => error!("parse wss msg error: {}", item),
            }
        }
    }
}

/// client.py:140-146 —— 23:30 之后
fn past_force_disconnect_time(hour: u32, minute: u32) -> bool {
    hour > 23 || (hour == 23 && minute >= 30)
}

/// client.py:147-149 —— 00:30 之前重置标志
fn before_reset_time(hour: u32, minute: u32) -> bool {
    hour == 0 && minute < 30
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_normalization_matches_python() {
        for s in ["New", "PartiallyFilled", "Untriggered"] {
            assert_eq!(convert_order_state(s), STATE_OPEN, "state {}", s);
        }
        for s in ["Filled", "Cancelled", "Rejected", "PartiallyFilledCanceled", ""] {
            assert_eq!(convert_order_state(s), STATE_CLOSED, "state {}", s);
        }
    }

    /// client.py:184-191 的真实 WS 推送样本
    #[test]
    fn normalizes_real_wss_payload() {
        let raw = r#"{
            "category":"spot","symbol":"BTCUSDT","orderId":"1722056252911347968",
            "orderLinkId":"1720021102219561","side":"Buy","orderStatus":"Filled",
            "timeInForce":"GTC","price":"60261.55","qty":"0.003320","avgPrice":"60169",
            "leavesQty":"0.000000","cumExecQty":"0.003320","cumExecValue":"199.76108000",
            "createdTime":"1720021102477","updatedTime":"1720021102481"
        }"#;
        let v: Value = serde_json::from_str(raw).unwrap();
        let u = format_wss_order_info(&v).unwrap();

        assert_eq!(u.topic, "cumulative");
        assert_eq!(u.exchange_order_id, "1722056252911347968");
        assert_eq!(u.client_order_id, "1720021102219561");
        assert_eq!(u.last_update_timestamp, 1720021102481);
        assert_eq!(u.state, STATE_CLOSED);
        assert_eq!(u.avg_price, "60169");
        assert_eq!(u.size.as_deref(), Some("0.003320"));
        assert_eq!(u.unfilled_amount, "0.000000");
        assert_eq!(u.executed_size, "0.003320");
        // Bybit 不提供 executed_val
        assert!(u.executed_val.is_none());
    }

    /// utils.py:128-130 —— 未成交时 avgPrice 是空串
    #[test]
    fn empty_avg_price_becomes_zero() {
        let v: Value = serde_json::from_str(
            r#"{"orderId":"1","orderLinkId":"c1","orderStatus":"New","avgPrice":"",
                 "qty":"1","leavesQty":"1","cumExecQty":"0","updatedTime":"123"}"#,
        )
        .unwrap();
        let u = format_wss_order_info(&v).unwrap();
        assert_eq!(u.avg_price, "0");
        assert_eq!(u.state, STATE_OPEN);
    }

    /// client.py:309-316 的 REST 查单样本（avgPrice 为 "0.00"）
    #[test]
    fn normalizes_rest_open_order_payload() {
        let raw = r#"{"symbol":"BTCUSDT","orderType":"Limit","orderLinkId":"1720052832058338",
            "orderId":"1722322420582672640","avgPrice":"0.00","orderStatus":"New",
            "price":"60364.20","createdTime":"1720052832135","timeInForce":"GTC",
            "updatedTime":"1720052832140","side":"Sell","leavesQty":"0.003310",
            "cumExecQty":"0.000000","qty":"0.003310"}"#;
        let v: Value = serde_json::from_str(raw).unwrap();
        let u = format_wss_order_info(&v).unwrap();
        assert_eq!(u.state, STATE_OPEN);
        assert_eq!(u.avg_price, "0.00");
        assert_eq!(u.executed_size, "0.000000");
    }

    #[test]
    fn missing_order_id_is_rejected() {
        let v: Value = serde_json::from_str(r#"{"orderLinkId":"c1"}"#).unwrap();
        assert!(format_wss_order_info(&v).is_none());
    }

    #[test]
    fn topic_follows_product_type() {
        let s = BybitWss::new("u".into(), "k".into(), "s".into(), "linear");
        assert_eq!(s.order_topic(), "order.linear");
        let s = BybitWss::new("u".into(), "k".into(), "s".into(), "spot");
        assert_eq!(s.order_topic(), "order.spot");
        // margin 订阅 order.spot
        let s = BybitWss::new("u".into(), "k".into(), "s".into(), PRODUCT_BYBIT_SPOT_MARGIN);
        assert_eq!(s.order_topic(), "order.spot");
    }

    #[test]
    fn force_disconnect_window() {
        assert!(!past_force_disconnect_time(23, 29));
        assert!(past_force_disconnect_time(23, 30));
        assert!(past_force_disconnect_time(23, 59));
        assert!(!past_force_disconnect_time(0, 0));

        assert!(before_reset_time(0, 0));
        assert!(before_reset_time(0, 29));
        assert!(!before_reset_time(0, 30));
        assert!(!before_reset_time(12, 0));
    }

    /// pong 不是订单消息，也不是错误。
    ///
    /// Bybit 私有连接空闲 60s 就会被服务端重置（实测 "Connection reset
    /// without closing handshake"），必须每 20s 发一次 `{"op":"ping"}` ——
    /// 而它的应答没有 success 字段，若不识别就会每 20s 刷一条
    /// "ERROR unknown message"，把真错误淹掉。
    #[test]
    fn pong_is_not_an_error() {
        let raw = r#"{"op":"pong","args":["1786883982311"],"conn_id":"c1"}"#;
        let v: Value = serde_json::from_str(raw).unwrap();
        // pong 既无 success 也无 topic —— 断言它不会被当成订单消息
        assert!(v.get("success").is_none());
        assert!(v.get("topic").is_none());
        assert_eq!(v.get("op").and_then(|x| x.as_str()), Some("pong"));
        assert!(format_wss_order_info(&v).is_none());
    }

    /// 半开连接：TCP 活着但业务层已死。send 不报错、recv 永远超时，
    /// 若不检测会在接收循环里无限转下去，静默失去订单推送
    /// （Pod 仍 Running、日志也不报错，是最难发现的一类故障）。
    #[test]
    fn silence_timeout_spans_multiple_ping_cycles() {
        assert!(
            SILENCE_TIMEOUT_SECS > PING_INTERVAL_SECS,
            "单个 ping 周期内不得判死，否则丢一次 pong 就重连"
        );
        assert_eq!(SILENCE_TIMEOUT_SECS, PING_INTERVAL_SECS * 3);
    }
}
