//! Bybit 私有 WS，对齐 exchange_adapter/bybit/client.py::WssClient

use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use super::sign::gen_ws_auth_signature;
use crate::constants::{PRODUCT_BYBIT_SPOT, PRODUCT_BYBIT_SPOT_MARGIN, STATE_CLOSED, STATE_OPEN};
use crate::core::order::now_ms;
use crate::exchange::types::OrderUpdate;
use crate::exchange::ws::{WsClient, WsFrame};

/// client.py:131 —— recv 超时 1s，用于驱动 23:30 检查
const RECV_TIMEOUT_SECS: u64 = 1;
/// client.py:131 —— 连接失败后 3s 重试
const RECONNECT_WAIT_SECS: u64 = 3;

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
}

impl BybitWss {
    pub fn new(url: String, api_key: String, secret_key: String, product_type: &str) -> Self {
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
            let sub = json!({"op": "subscribe", "args": [self.order_topic]});
            if !ws.send_json(&sub).await {
                ws.disconnect().await;
                tokio::time::sleep(Duration::from_secs(RECONNECT_WAIT_SECS)).await;
                continue;
            }

            // 接收循环
            loop {
                let recv = tokio::time::timeout(
                    Duration::from_secs(RECV_TIMEOUT_SECS),
                    ws.recv(),
                )
                .await;

                match recv {
                    Ok(Some(frame)) => {
                        if let WsFrame::Json(v) = frame {
                            self.dispatch(&v, &tx);
                        }
                    }
                    // 连接断开
                    Ok(None) => break,
                    // client.py:137-149 —— 每天 23:30 后主动断一次连接。
                    // 保留该行为：Bybit 私有连接长期不断会累积状态异常。
                    Err(_) => {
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

            ws.disconnect().await;
            warn!("Bybit private ws disconnected, reconnecting");
            tokio::time::sleep(Duration::from_secs(RECONNECT_WAIT_SECS)).await;
        }
    }

    /// client.py:178-208
    fn dispatch(&self, msg: &Value, tx: &mpsc::UnboundedSender<OrderUpdate>) {
        if msg.get("success").is_some() {
            info!("Success: {}", msg);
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
}
