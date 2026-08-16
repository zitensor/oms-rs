//! OKX V5 私有 WS，对齐 exchange_adapter/okex/{client,utils}.py
//!
//! 与 Bybit/KuCoin 的差别：登录用 `op: login` 帧，保活是**应用层纯文本
//! "ping"/"pong"**（不是 JSON），断线后需重新 login 再订阅。

use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use super::sign::sign_ws_login;
use crate::constants::{STATE_CLOSED, STATE_OPEN};
use crate::exchange::types::{OrderUpdate, TOPIC_CUMULATIVE};
use crate::exchange::ws::{WsClient, WsFrame};

/// utils.py:400 —— recv 超时 25s 后发 ping
const RECV_TIMEOUT_SECS: u64 = 25;
/// 重连间隔。Python 版是 `continue` 立即重连（utils.py:416-420），
/// 那样在持续失败时会打满 CPU，这里加 3s 退避。
const RECONNECT_WAIT_SECS: u64 = 3;

/// utils.py:130-134
///
/// 只有 live / partially_filled 算活动状态，其余（filled / canceled /
/// mmp_canceled）一律 closed。
pub fn convert_order_state(state: &str) -> &'static str {
    match state {
        "live" | "partially_filled" => STATE_OPEN,
        _ => STATE_CLOSED,
    }
}

/// utils.py:585-610 的 format_order_info
///
/// Python 版按 instrument_type 分支算了 side / offset / type 三个字段，
/// 但 orderService.py 的 thr_exchange_wss_handler 一个都不读，
/// 因此这里统一处理，不再按 instrument 分叉。
pub fn format_order_info(o: &Value) -> Option<OrderUpdate> {
    let exchange_order_id = str_field(o, "ordId")?;

    // utils.py:601 —— unfilled = sz - accFillSz
    let sz = str_field(o, "sz").unwrap_or_default();
    let acc_fill = str_field(o, "accFillSz").unwrap_or_else(|| "0".to_string());

    // utils.py:597 —— uTime 是字符串形式的毫秒
    let last_update = str_field(o, "uTime")
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0);

    // avgPx 未成交时是空串，交给 core 的 apply_update 归零处理，
    // 但这里先统一成 "0" 与 Bybit/KuCoin 行为一致
    let avg_price = match str_field(o, "avgPx") {
        Some(s) if !s.is_empty() => s,
        _ => "0".to_string(),
    };

    Some(OrderUpdate {
        topic: TOPIC_CUMULATIVE.to_string(),
        exchange_order_id,
        client_order_id: str_field(o, "clOrdId").unwrap_or_default(),
        last_update_timestamp: last_update,
        state: convert_order_state(o.get("state").and_then(|v| v.as_str()).unwrap_or("")).to_string(),
        avg_price,
        size: if sz.is_empty() { None } else { Some(sz.clone()) },
        unfilled_amount: subtract_str(&sz, &acc_fill),
        executed_size: acc_fill,
        // OKX 现货提供 fillNotionalUsd，但那是美元计价，与 executed_val
        // 的口径（quote 币计价）不同，不能混用，故不填。
        executed_val: None,
        filled_amount: None,
        filled_cash_amount: None,
    })
}

/// utils.py:601 用的是 `str(float(sz) - float(accFillSz))`。
///
/// 这里用 Decimal 避免浮点误差，但保持「算不出就回落空串」的宽容度。
fn subtract_str(a: &str, b: &str) -> String {
    use rust_decimal::Decimal;
    use std::str::FromStr;
    let da = if a.is_empty() {
        Decimal::ZERO
    } else {
        Decimal::from_str(a).unwrap_or(Decimal::ZERO)
    };
    let db = if b.is_empty() {
        Decimal::ZERO
    } else {
        Decimal::from_str(b).unwrap_or(Decimal::ZERO)
    };
    (da - db).to_string()
}

fn str_field(o: &Value, key: &str) -> Option<String> {
    match o.get(key)? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

pub struct OkexWss {
    url: String,
    api_key: String,
    secret_key: String,
    pass_phrase: String,
    /// 大写形式，用于 orders 频道的 instType（client.py:39）
    inst_type_upper: String,
}

impl OkexWss {
    pub fn new(
        url: String,
        api_key: String,
        secret_key: String,
        pass_phrase: String,
        instrument_type: &str,
    ) -> Self {
        Self {
            url,
            api_key,
            secret_key,
            pass_phrase,
            inst_type_upper: instrument_type.to_uppercase(),
        }
    }

    pub fn inst_type_upper(&self) -> &str {
        &self.inst_type_upper
    }

    /// utils.py:168-180 —— login 帧
    fn login_frame(&self) -> Value {
        let ts = chrono::Utc::now().timestamp();
        json!({
            "op": "login",
            "args": [{
                "apiKey": self.api_key,
                "passphrase": self.pass_phrase,
                "timestamp": ts.to_string(),
                "sign": sign_ws_login(&self.secret_key, ts),
            }]
        })
    }

    /// client.py:39 —— orders 频道按 instType 订阅
    fn subscribe_frame(&self) -> Value {
        json!({
            "op": "subscribe",
            "args": [{"channel": "orders", "instType": self.inst_type_upper}]
        })
    }

    /// 永久运行的连接循环
    pub async fn run(self, tx: mpsc::UnboundedSender<OrderUpdate>) {
        loop {
            let mut ws = WsClient::new(self.url.clone());
            if !ws.connect().await {
                tokio::time::sleep(Duration::from_secs(RECONNECT_WAIT_SECS)).await;
                continue;
            }

            // 必须先 login 再 subscribe（utils.py:383-396）
            if !ws.send_json(&self.login_frame()).await {
                ws.disconnect().await;
                tokio::time::sleep(Duration::from_secs(RECONNECT_WAIT_SECS)).await;
                continue;
            }
            let sub = self.subscribe_frame();
            info!(
                "subscribe order update {} to url [{}]",
                sub["args"], self.url
            );
            if !ws.send_json(&sub).await {
                ws.disconnect().await;
                tokio::time::sleep(Duration::from_secs(RECONNECT_WAIT_SECS)).await;
                continue;
            }

            loop {
                match tokio::time::timeout(Duration::from_secs(RECV_TIMEOUT_SECS), ws.recv()).await {
                    Ok(Some(WsFrame::Json(v))) => self.dispatch(&v, &tx),
                    // utils.py:61-62 —— "pong" 是纯文本，不是 JSON
                    Ok(Some(WsFrame::Text(t))) => {
                        if t != "pong" {
                            info!("okex ws text frame: {}", t);
                        }
                    }
                    Ok(Some(WsFrame::Other)) => {}
                    Ok(None) => break,
                    // utils.py:401-408 —— 超时发 ping 保活
                    Err(_) => {
                        if !ws.send_text("ping").await {
                            break;
                        }
                    }
                }
            }

            ws.disconnect().await;
            warn!("okex private ws disconnected, reconnecting");
            tokio::time::sleep(Duration::from_secs(RECONNECT_WAIT_SECS)).await;
        }
    }

    /// client.py:55-75
    fn dispatch(&self, msg: &Value, tx: &mpsc::UnboundedSender<OrderUpdate>) {
        // login / subscribe 的应答
        if let Some(event) = msg.get("event").and_then(|v| v.as_str()) {
            match event {
                "error" => error!("okex ws error: {}", msg),
                _ => info!("okex ws event {}: {}", event, msg),
            }
            return;
        }

        // client.py:74-75 —— 只处理本 instType 的 orders 推送
        let inst_type = msg
            .get("arg")
            .and_then(|a| a.get("instType"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if inst_type != self.inst_type_upper {
            info!("unknown message, [instType {}]", inst_type);
            return;
        }

        let Some(items) = msg.get("data").and_then(|v| v.as_array()) else {
            return;
        };
        for item in items {
            match format_order_info(item) {
                Some(u) => {
                    let _ = tx.send(u);
                }
                None => error!("parse wss msg error: {}", item),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_normalization_matches_python() {
        for s in ["live", "partially_filled"] {
            assert_eq!(convert_order_state(s), STATE_OPEN, "state {}", s);
        }
        for s in ["filled", "canceled", "mmp_canceled", ""] {
            assert_eq!(convert_order_state(s), STATE_CLOSED, "state {}", s);
        }
    }

    /// OKX V5 orders 频道的真实推送样本（部分成交）
    #[test]
    fn normalizes_partially_filled_order() {
        let raw = r#"{
            "arg": {"channel": "orders", "instType": "SWAP"},
            "data": [{
                "instType": "SWAP", "instId": "BTC-USDT-SWAP",
                "ordId": "686153558362189830", "clOrdId": "StMakerDepth_813731288474",
                "px": "60000.5", "sz": "10", "ordType": "post_only",
                "side": "buy", "posSide": "long", "tdMode": "cross",
                "accFillSz": "4", "avgPx": "60000.1", "state": "partially_filled",
                "uTime": "1709863822567", "cTime": "1709863822566"
            }]
        }"#;
        let v: Value = serde_json::from_str(raw).unwrap();
        let o = &v["data"][0];
        let u = format_order_info(o).unwrap();

        assert_eq!(u.topic, "cumulative");
        assert_eq!(u.exchange_order_id, "686153558362189830");
        assert_eq!(u.client_order_id, "StMakerDepth_813731288474");
        assert_eq!(u.state, STATE_OPEN);
        assert_eq!(u.avg_price, "60000.1");
        assert_eq!(u.size.as_deref(), Some("10"));
        assert_eq!(u.executed_size, "4");
        // 10 - 4
        assert_eq!(u.unfilled_amount, "6");
        assert_eq!(u.last_update_timestamp, 1709863822567);
    }

    /// 全部成交
    #[test]
    fn normalizes_filled_order() {
        let raw = r#"{"ordId":"1","clOrdId":"c1","sz":"10","accFillSz":"10",
                      "avgPx":"60000","state":"filled","uTime":"1709863822567"}"#;
        let v: Value = serde_json::from_str(raw).unwrap();
        let u = format_order_info(&v).unwrap();
        assert_eq!(u.state, STATE_CLOSED);
        assert_eq!(u.unfilled_amount, "0");
        assert_eq!(u.executed_size, "10");
    }

    /// 新挂单：avgPx 为空串应归零，accFillSz 为 "0"
    #[test]
    fn empty_avg_price_becomes_zero() {
        let raw = r#"{"ordId":"1","clOrdId":"c1","sz":"5","accFillSz":"0",
                      "avgPx":"","state":"live","uTime":"1709863822567"}"#;
        let v: Value = serde_json::from_str(raw).unwrap();
        let u = format_order_info(&v).unwrap();
        assert_eq!(u.avg_price, "0");
        assert_eq!(u.state, STATE_OPEN);
        assert_eq!(u.unfilled_amount, "5");
    }

    /// 小数张数（现货）不能因浮点中转失真
    #[test]
    fn decimal_sizes_are_exact() {
        let raw = r#"{"ordId":"1","clOrdId":"c1","sz":"0.003320","accFillSz":"0.001",
                      "avgPx":"60169","state":"partially_filled","uTime":"1"}"#;
        let v: Value = serde_json::from_str(raw).unwrap();
        let u = format_order_info(&v).unwrap();
        // Python 的 str(float(...)-float(...)) 会给出 0.0023199999999999997，
        // 这里用 Decimal 得到精确值
        assert_eq!(u.unfilled_amount, "0.002320");
    }

    /// 撤单后 OKX 会推 canceled，accFillSz 保持已成交量
    #[test]
    fn normalizes_canceled_order() {
        let raw = r#"{"ordId":"1","clOrdId":"c1","sz":"10","accFillSz":"3",
                      "avgPx":"60000","state":"canceled","uTime":"1"}"#;
        let v: Value = serde_json::from_str(raw).unwrap();
        let u = format_order_info(&v).unwrap();
        assert_eq!(u.state, STATE_CLOSED);
        assert_eq!(u.executed_size, "3");
        assert_eq!(u.unfilled_amount, "7");
    }

    #[test]
    fn missing_ord_id_is_rejected() {
        let v: Value = serde_json::from_str(r#"{"clOrdId":"c1"}"#).unwrap();
        assert!(format_order_info(&v).is_none());
    }

    #[test]
    fn inst_type_is_uppercased_for_channel() {
        let w = OkexWss::new("u".into(), "k".into(), "s".into(), "p".into(), "swap");
        assert_eq!(w.inst_type_upper(), "SWAP");
        let f = w.subscribe_frame();
        assert_eq!(f["args"][0]["channel"], "orders");
        assert_eq!(f["args"][0]["instType"], "SWAP");

        // fut 映射成 futures -> FUTURES
        let w2 = OkexWss::new("u".into(), "k".into(), "s".into(), "p".into(), "futures");
        assert_eq!(w2.inst_type_upper(), "FUTURES");
    }

    #[test]
    fn login_frame_has_required_args() {
        let w = OkexWss::new("u".into(), "key1".into(), "sec".into(), "pass1".into(), "spot");
        let f = w.login_frame();
        assert_eq!(f["op"], "login");
        let a = &f["args"][0];
        assert_eq!(a["apiKey"], "key1");
        assert_eq!(a["passphrase"], "pass1");
        // timestamp 是秒级字符串
        let ts: i64 = a["timestamp"].as_str().unwrap().parse().unwrap();
        assert!(ts > 1_700_000_000 && ts < 4_000_000_000, "ts={}", ts);
        // sign 是 base64
        let sig = a["sign"].as_str().unwrap();
        assert_eq!(sig.len(), 44);
        assert_eq!(sig, sign_ws_login("sec", ts));
    }

    #[test]
    fn subtract_str_handles_edges() {
        assert_eq!(subtract_str("10", "4"), "6");
        assert_eq!(subtract_str("", ""), "0");
        assert_eq!(subtract_str("5", ""), "5");
        assert_eq!(subtract_str("bad", "1"), "-1");
    }
}
