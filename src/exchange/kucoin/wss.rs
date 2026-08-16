//! KuCoin 私有 WS。
//!
//! 对齐 exchange_adapter/kucoin/client.py::WssClient 与官方 SDK
//! kucoin_futures/websocket/websocket.py（Python 侧靠 SDK 实现连接管理，
//! Rust 侧必须显式重写这些隐含行为）。

use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::{mpsc, RwLock};
use tracing::{error, info, warn};

use super::rest::{convert_order_state, KucoinRest, Market};
use super::symbols::PositionTable;
use crate::core::order::now_ms;
use crate::exchange::types::{OrderUpdate, TOPIC_CUMULATIVE};
use crate::exchange::ws::{WsClient, WsFrame};

pub const TOPIC_FUT_ORDERS: &str = "/contractMarket/tradeOrders";
pub const TOPIC_FUT_POSITION: &str = "/contract/positionAll";
pub const TOPIC_SPOT_ORDERS: &str = "/spotMarket/tradeOrdersV2";

/// SDK websocket.py:13-14
const MAX_RECONNECT_SECONDS: u64 = 60;

pub struct KucoinWss {
    rest: Arc<KucoinRest>,
    market: Market,
    positions: Arc<RwLock<PositionTable>>,
}

impl KucoinWss {
    pub fn new(rest: Arc<KucoinRest>, market: Market) -> Self {
        let positions = rest.positions.clone();
        Self {
            rest,
            market,
            positions,
        }
    }

    fn topics(&self) -> Vec<&'static str> {
        match self.market {
            // client.py:72-73
            Market::Fut => vec![TOPIC_FUT_ORDERS, TOPIC_FUT_POSITION],
            // client.py:80
            Market::Spot => vec![TOPIC_SPOT_ORDERS],
        }
    }

    /// POST /api/v1/bullet-private -> token + instanceServers
    async fn get_ws_token(&self) -> Option<(String, u64)> {
        let data = match self
            .rest
            .request("POST", "/api/v1/bullet-private", &[], None)
            .await
        {
            Ok(d) => d,
            Err(e) => {
                error!("bullet-private failed: {}", e);
                return None;
            }
        };

        let token = data.get("token").and_then(|v| v.as_str())?;
        let server = data
            .get("instanceServers")
            .and_then(|v| v.as_array())
            .and_then(|a| a.first())?;
        let endpoint = server.get("endpoint").and_then(|v| v.as_str())?;
        // SDK websocket.py:81-85 —— pingTimeout(ms)/1000 - 2
        let ping_timeout_ms = server
            .get("pingTimeout")
            .and_then(|v| v.as_u64())
            .unwrap_or(18_000);
        let ping_interval = (ping_timeout_ms / 1000).saturating_sub(2).max(1);

        // SDK websocket.py:70-73 —— connectId 是去掉横线的 uuid4
        let connect_id = uuid::Uuid::new_v4().to_string().replace('-', "");
        let url = format!("{}?token={}&connectId={}", endpoint, token, connect_id);
        Some((url, ping_interval))
    }

    /// 永久运行的连接循环，含指数退避与 topic 恢复重订阅。
    pub async fn run(self, tx: mpsc::UnboundedSender<OrderUpdate>) {
        let mut attempts: u32 = 0;

        loop {
            attempts = attempts.saturating_add(1);
            let wait = reconnect_wait(attempts);
            info!("kucoin ws reconnect_wait={}s attempt={}", wait, attempts);
            tokio::time::sleep(Duration::from_secs(wait)).await;

            let Some((url, ping_interval)) = self.get_ws_token().await else {
                continue;
            };

            let mut ws = WsClient::new(url);
            if !ws.connect().await {
                continue;
            }
            attempts = 0;

            // SDK websocket.py:126-136 —— 连上后恢复订阅所有 topic
            let mut subscribed = true;
            for topic in self.topics() {
                let msg = json!({
                    "id": now_ms().to_string(),
                    "type": "subscribe",
                    "topic": topic,
                    "response": true,
                    "privateChannel": true,
                });
                if !ws.send_json(&msg).await {
                    subscribed = false;
                    break;
                }
                info!("{} subscribe sent", topic);
            }
            if !subscribed {
                ws.disconnect().await;
                continue;
            }

            // SDK websocket.py:46 —— 连上先 ping 一次
            let _ = ws.send_json(&ping_frame()).await;

            // 接收循环：recv 超时即发 ping 保活
            loop {
                match tokio::time::timeout(Duration::from_secs(ping_interval), ws.recv()).await {
                    Ok(Some(WsFrame::Json(v))) => self.dispatch(&v, &tx).await,
                    Ok(Some(_)) => {}
                    Ok(None) => break,
                    Err(_) => {
                        if !ws.send_json(&ping_frame()).await {
                            break;
                        }
                    }
                }
            }

            ws.disconnect().await;
            warn!("kucoin private ws disconnected, reconnecting");
        }
    }

    async fn dispatch(&self, msg: &Value, tx: &mpsc::UnboundedSender<OrderUpdate>) {
        // ping/pong 与 ack 帧直接跳过
        match msg.get("type").and_then(|v| v.as_str()) {
            Some("pong") | Some("welcome") | Some("ack") => return,
            _ => {}
        }

        let Some(topic) = msg.get("topic").and_then(|v| v.as_str()) else {
            info!("unknown message : {}", msg);
            return;
        };

        match topic {
            TOPIC_FUT_ORDERS => {
                if let Some(u) = format_fut_order(msg) {
                    let _ = tx.send(u);
                }
            }
            TOPIC_SPOT_ORDERS => {
                if let Some(u) = format_spot_order(msg) {
                    let _ = tx.send(u);
                }
            }
            TOPIC_FUT_POSITION => {
                // client.py:264-266 —— 更新 markValue 供 reduceOnly 判定
                let data = msg.get("data").unwrap_or(&Value::Null);
                if let (Some(sym), Some(mv)) = (
                    data.get("symbol").and_then(|v| v.as_str()),
                    data.get("markValue").and_then(|v| v.as_f64()),
                ) {
                    self.positions.write().await.update(sym, mv);
                }
            }
            other => info!("unknown message, [topic {}]", other),
        }
    }
}

fn ping_frame() -> Value {
    json!({"id": now_ms().to_string(), "type": "ping"})
}

/// SDK websocket.py:138-140
///
/// `round(random() * min(60, 2^n - 1) + 1)`
fn reconnect_wait(attempts: u32) -> u64 {
    use rand::Rng;
    let expo = 2u64.saturating_pow(attempts.min(32));
    let cap = MAX_RECONNECT_SECONDS.min(expo.saturating_sub(1));
    let r: f64 = rand::thread_rng().gen();
    (r * cap as f64 + 1.0).round() as u64
}

/// client.py:226-248 —— 合约订单推送归一化
pub fn format_fut_order(msg: &Value) -> Option<OrderUpdate> {
    let o = msg.get("data")?;
    // client.py:228 —— 注意取的是外层 data['type']（SDK 把 subject 层的
    // type 提到外面），不是 order_info['type']
    let data_type = msg.get("type").and_then(|v| v.as_str()).unwrap_or("");
    let avg_price = pick_avg_price(o, data_type);

    Some(OrderUpdate {
        topic: TOPIC_CUMULATIVE.to_string(),
        exchange_order_id: str_of(o, "orderId")?,
        client_order_id: str_of(o, "clientOid").unwrap_or_default(),
        // client.py:241 —— ts 是纳秒，除 1000 得微秒（Python 就是这么写的）
        last_update_timestamp: o.get("ts").and_then(|v| v.as_i64()).unwrap_or(0) / 1000,
        state: convert_order_state(o.get("status").and_then(|v| v.as_str()).unwrap_or(""))
            .to_string(),
        avg_price,
        size: str_of(o, "size"),
        unfilled_amount: str_of(o, "remainSize").unwrap_or_default(),
        executed_size: str_of(o, "filledSize").unwrap_or_default(),
        executed_val: None,
        filled_amount: None,
        filled_cash_amount: None,
    })
}

/// client.py:164-190 —— 现货订单推送归一化
pub fn format_spot_order(msg: &Value) -> Option<OrderUpdate> {
    let o = msg.get("data")?;
    // client.py:166 —— 现货取的是 order_info['type']（内层），与合约不同
    let data_type = o
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_lowercase();

    // client.py:167-170 —— received 无实质信息，直接丢弃
    if data_type == "received" {
        info!("[_on_message_spot] Order reveived, skipped");
        return None;
    }

    let avg_price = pick_avg_price(o, &data_type);

    Some(OrderUpdate {
        topic: TOPIC_CUMULATIVE.to_string(),
        exchange_order_id: str_of(o, "orderId")?,
        client_order_id: str_of(o, "clientOid").unwrap_or_default(),
        last_update_timestamp: o.get("ts").and_then(|v| v.as_i64()).unwrap_or(0) / 1000,
        state: convert_order_state(o.get("status").and_then(|v| v.as_str()).unwrap_or(""))
            .to_string(),
        avg_price,
        size: str_of(o, "size"),
        unfilled_amount: str_of(o, "remainSize").unwrap_or_default(),
        executed_size: str_of(o, "filledSize").unwrap_or_default(),
        executed_val: None,
        filled_amount: None,
        filled_cash_amount: None,
    })
}

/// client.py:229-235 / 171-177
///
/// match 事件用 matchPrice；否则有成交就退化为挂单价（Python 留了 TODO，
/// 承认 maker 单的 avg_price 用 price 近似）；没成交就 "0"。
fn pick_avg_price(o: &Value, data_type: &str) -> String {
    if data_type == "match" {
        if let Some(p) = str_of(o, "matchPrice") {
            return p;
        }
    }
    let filled = o
        .get("filledSize")
        .map(|v| match v {
            Value::String(s) => s.as_str() != "0",
            Value::Number(n) => n.as_f64() != Some(0.0),
            _ => false,
        })
        .unwrap_or(false);
    if filled {
        if let Some(p) = str_of(o, "price") {
            return p;
        }
    }
    "0".to_string()
}

fn str_of(o: &Value, key: &str) -> Option<String> {
    match o.get(key)? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants::{STATE_CLOSED, STATE_OPEN};

    /// client.py:213-216 的真实合约推送样本
    #[test]
    fn normalizes_fut_open_order() {
        let raw = r#"{"topic":"/contractMarket/tradeOrders","type":"message",
            "subject":"orderChange","channelType":"private",
            "data":{"symbol":"XBTUSDTM","side":"buy","canceledSize":"0",
                    "orderId":"217299652809080833","liquidity":"maker",
                    "marginMode":"ISOLATED","type":"open","orderTime":1724621476462208020,
                    "size":"3","filledSize":"0","price":"61000","remainSize":"3",
                    "clientOid":"1724621476391010","status":"open","ts":1724621476472000000}}"#;
        let v: Value = serde_json::from_str(raw).unwrap();
        let u = format_fut_order(&v).unwrap();

        assert_eq!(u.exchange_order_id, "217299652809080833");
        assert_eq!(u.client_order_id, "1724621476391010");
        assert_eq!(u.state, STATE_OPEN);
        // 未成交 -> avg_price "0"
        assert_eq!(u.avg_price, "0");
        assert_eq!(u.size.as_deref(), Some("3"));
        assert_eq!(u.unfilled_amount, "3");
        assert_eq!(u.executed_size, "0");
        // ts 纳秒 / 1000
        assert_eq!(u.last_update_timestamp, 1724621476472000);
    }

    /// client.py:218-222 的 match 样本，外层 type == "message" 而非 "match"，
    /// 这正是 Python 取外层 data['type'] 的行为
    #[test]
    fn fut_match_uses_outer_type_field() {
        let raw = r#"{"topic":"/contractMarket/tradeOrders","type":"match",
            "data":{"symbol":"AAVEUSDTM","orderType":"market","side":"buy",
                    "orderId":"262347879081836545","type":"match","size":"300",
                    "filledSize":"300","price":"0","matchPrice":"322.87",
                    "matchSize":"32","remainSize":"0","status":"match",
                    "clientOid":"c1","ts":1735361810602000000}}"#;
        let v: Value = serde_json::from_str(raw).unwrap();
        let u = format_fut_order(&v).unwrap();
        // 外层 type=="match" -> 用 matchPrice
        assert_eq!(u.avg_price, "322.87");
        assert_eq!(u.state, STATE_OPEN);
    }

    /// client.py:152-156 的现货 filled 样本
    #[test]
    fn normalizes_spot_filled_order() {
        let raw = r#"{"topic":"/spotMarket/tradeOrdersV2","type":"message",
            "data":{"canceledSize":"0","clientOid":"5c52e11203aa677f33e493fc",
                    "filledSize":"0.00001","orderId":"6720da3fa30a360007f5f832",
                    "orderTime":1730206271588,"orderType":"market","originSize":"0.00001",
                    "price":"71171.9","remainSize":"0","side":"buy","size":"0.00001",
                    "status":"done","symbol":"BTC-USDT","ts":1730206271616000000,
                    "type":"filled"}}"#;
        let v: Value = serde_json::from_str(raw).unwrap();
        let u = format_spot_order(&v).unwrap();
        assert_eq!(u.state, STATE_CLOSED);
        // 有成交但非 match -> 退化用 price
        assert_eq!(u.avg_price, "71171.9");
        assert_eq!(u.executed_size, "0.00001");
        assert_eq!(u.unfilled_amount, "0");
    }

    /// client.py:167-170 —— received 事件必须丢弃
    #[test]
    fn spot_received_event_is_dropped() {
        let raw = r#"{"topic":"/spotMarket/tradeOrdersV2","type":"message",
            "data":{"clientOid":"c","orderId":"o","orderTime":1,"orderType":"market",
                    "originSize":"1","side":"buy","status":"new","symbol":"BTC-USDT",
                    "ts":1730206271616000000,"type":"received"}}"#;
        let v: Value = serde_json::from_str(raw).unwrap();
        assert!(format_spot_order(&v).is_none());
    }

    /// 现货 match 事件用内层 type
    #[test]
    fn spot_match_uses_inner_type() {
        let raw = r#"{"topic":"/spotMarket/tradeOrdersV2","type":"message",
            "data":{"clientOid":"c","filledSize":"0.00001","matchPrice":"71171.9",
                    "matchSize":"0.00001","orderId":"o","remainSize":"0",
                    "size":"0.00001","status":"match","type":"match",
                    "ts":1730206271616000000}}"#;
        let v: Value = serde_json::from_str(raw).unwrap();
        let u = format_spot_order(&v).unwrap();
        assert_eq!(u.avg_price, "71171.9");
        assert_eq!(u.state, STATE_OPEN);
    }

    #[test]
    fn missing_order_id_is_rejected() {
        let v: Value = serde_json::from_str(r#"{"data":{"clientOid":"c"}}"#).unwrap();
        assert!(format_fut_order(&v).is_none());
    }

    #[test]
    fn reconnect_wait_is_capped() {
        for n in 1..40u32 {
            let w = reconnect_wait(n);
            assert!(w >= 1, "attempt {} gave {}", n, w);
            assert!(w <= MAX_RECONNECT_SECONDS + 1, "attempt {} gave {}", n, w);
        }
    }

    /// 首次尝试等待很短（2^1-1=1 -> random*1+1 <= 2）
    #[test]
    fn first_reconnect_is_fast() {
        for _ in 0..20 {
            assert!(reconnect_wait(1) <= 2);
        }
    }
}
