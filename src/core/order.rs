//! 订单对象，字段对齐 infrastructure/TradingUtils/orderPool.py::Order

use crate::constants::{
    STATE_CLOSED, STATE_INTERNAL_CLOSED, STATE_OPEN, TIMESTAMP_OFFSET_SECS,
};
use crate::protocol::RequestData;

/// Python 版所有时间戳都用 `int((time.time() - 8 * 3600) * 1000)`。
///
/// 这个 -8 小时偏移不是笔误就是历史时区处理遗留，但策略端
/// (`broker.py`) 和下游报表都按这个偏移在读，drop-in 替换必须保留。
/// 见 orderPool.py:100、orderService.py:595,733
pub fn now_ms_with_offset() -> i64 {
    let now = chrono::Utc::now().timestamp_millis();
    now - TIMESTAMP_OFFSET_SECS * 1000
}

/// 不带偏移的真实 UTC 毫秒，用于交易所签名等对外场景
pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// 真实 UTC 微秒，用于生成 client_order_id
pub fn now_us() -> i64 {
    chrono::Utc::now().timestamp_micros()
}

#[derive(Debug, Clone)]
pub struct Order {
    // ── 策略端下单参数 ──
    pub symbol: String,
    pub side: String,
    pub offset: Option<String>,
    pub price: String,
    pub size: String,
    pub order_type: String,
    pub strategy_order_id: String,
    pub session_id: Option<String>,
    pub remark: Option<String>,
    pub margin_trade: Option<String>,
    pub ccy: Option<String>,

    pub correlation_id: String,
    pub strategy: String,
    pub process: String,
    pub reduce_only: Option<bool>,
    pub leverage_rate: Option<String>,

    // ── 时间戳（均含 -8h 偏移）──
    pub submit_timestamp: i64,
    pub created_timestamp: i64,
    pub closed_timestamp: i64,
    pub last_update_timestamp: i64,

    // ── 交易所回填 ──
    pub client_order_id: String,
    pub exchange_order_id: String,
    pub filled_amount: String,
    pub filled_cash_amount: String,
    pub unfilled_amount: String,
    pub avg_price: String,
    pub executed_size: String,
    pub executed_val: String,
    pub filled_fees: String,
    /// "open" | "closed" | "internal_closed"，默认 open（orderPool.py:117）
    pub state: String,

    /// orderPool.py:119-120。Python 里 to_be_cancelled 从未被置为 true，
    /// 相关分支是死代码，但保留字段以对齐源码结构。
    pub being_cancelled: bool,
    pub to_be_cancelled: bool,
}

impl Default for Order {
    fn default() -> Self {
        let ts = now_ms_with_offset();
        Self {
            symbol: String::new(),
            side: String::new(),
            offset: None,
            price: String::new(),
            size: String::new(),
            order_type: String::new(),
            strategy_order_id: String::new(),
            session_id: None,
            remark: None,
            margin_trade: None,
            ccy: None,
            correlation_id: String::new(),
            strategy: String::new(),
            process: String::new(),
            reduce_only: None,
            leverage_rate: None,
            submit_timestamp: ts,
            created_timestamp: 0,
            closed_timestamp: 0,
            last_update_timestamp: ts,
            client_order_id: String::new(),
            exchange_order_id: String::new(),
            filled_amount: "0".to_string(),
            filled_cash_amount: "0".to_string(),
            unfilled_amount: String::new(),
            avg_price: "0".to_string(),
            executed_size: "0".to_string(),
            executed_val: "0".to_string(),
            filled_fees: "0".to_string(),
            state: STATE_OPEN.to_string(),
            being_cancelled: false,
            to_be_cancelled: false,
        }
    }
}

impl Order {
    /// 对应 Python `Order(**data)`，data 来自策略端 create_order。
    ///
    /// `unfilled_amount` 缺省等于 size（orderPool.py:111）。
    pub fn from_request(data: &RequestData, client_order_id: String) -> Self {
        let size = data.size.clone().unwrap_or_default();
        Self {
            symbol: data.symbol.clone().unwrap_or_default(),
            side: data.side.clone().unwrap_or_default(),
            offset: data.offset.clone(),
            price: data.price.clone().unwrap_or_default(),
            size: size.clone(),
            order_type: data.order_type.clone().unwrap_or_default(),
            strategy_order_id: data.strategy_order_id.clone().unwrap_or_default(),
            session_id: data.session_id_str(),
            remark: data.remark.clone(),
            margin_trade: data.margin_trade.clone(),
            ccy: data.ccy.clone(),
            correlation_id: data
                .correlation_id
                .as_ref()
                .and_then(|v| v.as_str().map(|s| s.to_string()))
                .unwrap_or_default(),
            strategy: data.strategy.clone().unwrap_or_default(),
            process: data.process.clone().unwrap_or_default(),
            reduce_only: data.reduce_only,
            leverage_rate: data
                .leverage_rate
                .as_ref()
                .filter(|v| !v.is_null())
                .map(|v| match v {
                    serde_json::Value::String(s) => s.clone(),
                    other => other.to_string(),
                }),
            client_order_id,
            unfilled_amount: size,
            ..Default::default()
        }
    }

    /// orderPool.py:122-127
    pub fn is_completed(&self) -> bool {
        self.state == STATE_CLOSED || self.state == STATE_INTERNAL_CLOSED
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_keeps_minus_8h_offset() {
        let real = now_ms();
        let offset = now_ms_with_offset();
        let delta = real - offset;
        let expected = TIMESTAMP_OFFSET_SECS * 1000;
        // 允许几毫秒执行间隔
        assert!(
            (delta - expected).abs() < 1000,
            "delta {} expected ~{}",
            delta,
            expected
        );
    }

    #[test]
    fn default_state_is_open() {
        let o = Order::default();
        assert_eq!(o.state, STATE_OPEN);
        assert!(!o.is_completed());
    }

    #[test]
    fn is_completed_covers_both_closed_states() {
        for s in [STATE_CLOSED, STATE_INTERNAL_CLOSED] {
            let o = Order {
                state: s.to_string(),
                ..Default::default()
            };
            assert!(o.is_completed(), "state {}", s);
        }
        let o = Order {
            state: STATE_OPEN.to_string(),
            ..Default::default()
        };
        assert!(!o.is_completed());
    }

    #[test]
    fn from_request_defaults_unfilled_to_size() {
        let data: RequestData = serde_json::from_str(
            r#"{"symbol":"BTCUSDT","side":"BUY","price":"60000.5","size":"0.003320",
                 "order_type":"GTC","strategy_order_id":"sid","session_id":131317,
                 "strategy":"StMakerDepth"}"#,
        )
        .unwrap();
        let o = Order::from_request(&data, "StMakerDepth_813731288474".to_string());
        assert_eq!(o.unfilled_amount, "0.003320");
        assert_eq!(o.size, "0.003320");
        // 价格原样透传
        assert_eq!(o.price, "60000.5");
        assert_eq!(o.session_id.as_deref(), Some("131317"));
        assert_eq!(o.client_order_id, "StMakerDepth_813731288474");
        assert_eq!(o.state, STATE_OPEN);
        assert_eq!(o.executed_size, "0");
    }

    #[test]
    fn from_request_tolerates_null_optional_fields() {
        let data: RequestData = serde_json::from_str(
            r#"{"symbol":"BTCUSDT","side":"SELL","price":"1","size":"2",
                 "offset":null,"leverage_rate":null,"margin_trade":null,
                 "strategy_order_id":"s","session_id":1}"#,
        )
        .unwrap();
        let o = Order::from_request(&data, "cid".to_string());
        assert!(o.offset.is_none());
        assert!(o.leverage_rate.is_none());
        assert!(o.margin_trade.is_none());
    }
}
