//! 策略端 -> OMS 的上行报文。
//!
//! 字段来源 liqLib/client/broker.py 的 _create_order / _cancel_order /
//! _completed_order，已逐字段核对。

use serde::Deserialize;

/// 一条上行消息。`message_type` 未知时也要能解出来，
/// 因为 thr_client_handler 需要回 UnknownMessageType 错误。
#[derive(Debug, Clone, Deserialize)]
pub struct ClientRequest {
    #[serde(default)]
    pub message_type: String,
    #[serde(default)]
    pub data: RequestData,
}

/// 三种 message_type 的 data 并集。
///
/// Python 直接把 data dict 传给 `Order(**data)`，所以 create 与
/// cancel/completed 的字段是混在一个结构里的。
#[derive(Debug, Clone, Default, Deserialize)]
pub struct RequestData {
    // ── 三种消息共有 ──
    #[serde(default)]
    pub strategy_order_id: Option<String>,
    /// broker.py 传的是 int（self.ws.session_id），也可能是 str
    #[serde(default)]
    pub session_id: Option<serde_json::Value>,
    #[serde(default)]
    pub symbol: Option<String>,

    // ── cancel_order / completed_order ──
    #[serde(default)]
    pub exchange_oid: Option<String>,
    #[serde(default)]
    pub correlation_id: Option<serde_json::Value>,

    // ── create_order ──
    #[serde(default)]
    pub side: Option<String>,
    /// 价格/数量全程 String 透传，避免浮点格式漂移
    #[serde(default)]
    pub price: Option<String>,
    #[serde(default)]
    pub size: Option<String>,
    #[serde(default)]
    pub order_type: Option<String>,
    #[serde(default)]
    pub offset: Option<String>,
    #[serde(default)]
    pub leverage_rate: Option<serde_json::Value>,
    #[serde(default)]
    pub margin_trade: Option<String>,
    #[serde(default)]
    pub strategy: Option<String>,
    #[serde(default)]
    pub ts: Option<String>,
    #[serde(default)]
    pub remark: Option<String>,
    #[serde(default)]
    pub process: Option<String>,
    #[serde(default)]
    pub reduce_only: Option<bool>,
    #[serde(default)]
    pub ccy: Option<String>,
}

impl RequestData {
    /// session_id 归一为字符串。
    ///
    /// Python 端 `if not session_id` 判空：0、""、None 都算空。
    /// 这里把 JSON number/string 统一成 String，并保持同样的空判定。
    pub fn session_id_str(&self) -> Option<String> {
        match &self.session_id {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(s)) => {
                if s.is_empty() {
                    None
                } else {
                    Some(s.clone())
                }
            }
            Some(serde_json::Value::Number(n)) => {
                // Python 的 `not 0` 为 True，故 0 视为空
                if n.as_f64() == Some(0.0) {
                    None
                } else {
                    Some(n.to_string())
                }
            }
            Some(serde_json::Value::Bool(false)) => None,
            Some(other) => Some(other.to_string()),
        }
    }

    /// Python `if not strategy_order_id` 的等价判空
    pub fn strategy_order_id_nonempty(&self) -> Option<&str> {
        self.strategy_order_id
            .as_deref()
            .filter(|s| !s.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants::{CANCEL_ORDER, COMPLETED_ORDER, CREATE_ORDER};

    /// broker.py::_create_order 实际发出的报文形状
    #[test]
    fn parses_create_order_from_broker() {
        let raw = r#"{
            "message_type": "create_order",
            "data": {
                "symbol": "BTCUSDT",
                "side": "BUY",
                "price": "60261.55",
                "size": "0.003320",
                "offset": null,
                "leverage_rate": null,
                "margin_trade": null,
                "order_type": "GTC",
                "strategy_order_id": "cf35a234-6ffd-46b7-8aac-47c8b3f25035",
                "session_id": 131317,
                "strategy": "StMakerDepth",
                "ts": "17458137312884740"
            }
        }"#;
        let req: ClientRequest = serde_json::from_str(raw).unwrap();
        assert_eq!(req.message_type, CREATE_ORDER);
        assert_eq!(req.data.symbol.as_deref(), Some("BTCUSDT"));
        assert_eq!(req.data.side.as_deref(), Some("BUY"));
        // 价格必须原样保留，不能变成 60261.55000000001
        assert_eq!(req.data.price.as_deref(), Some("60261.55"));
        assert_eq!(req.data.size.as_deref(), Some("0.003320"));
        assert_eq!(req.data.order_type.as_deref(), Some("GTC"));
        assert_eq!(req.data.strategy.as_deref(), Some("StMakerDepth"));
        assert_eq!(req.data.session_id_str().as_deref(), Some("131317"));
        assert!(req.data.offset.is_none());
    }

    /// broker.py::_cancel_order
    #[test]
    fn parses_cancel_order_from_broker() {
        let raw = r#"{
            "message_type": "cancel_order",
            "data": {
                "symbol": "BTCUSDT",
                "strategy_order_id": "cf35a234-6ffd-46b7-8aac-47c8b3f25035",
                "exchange_oid": "1722056252911347968",
                "correlation_id": null,
                "session_id": 131317
            }
        }"#;
        let req: ClientRequest = serde_json::from_str(raw).unwrap();
        assert_eq!(req.message_type, CANCEL_ORDER);
        assert_eq!(
            req.data.exchange_oid.as_deref(),
            Some("1722056252911347968")
        );
    }

    /// broker.py::_completed_order
    #[test]
    fn parses_completed_order_from_broker() {
        let raw = r#"{
            "message_type": "completed_order",
            "data": {
                "symbol": "XBTUSDTM",
                "strategy_order_id": "abc",
                "exchange_oid": "217299652809080833",
                "correlation_id": null,
                "session_id": "131317_f136999c"
            }
        }"#;
        let req: ClientRequest = serde_json::from_str(raw).unwrap();
        assert_eq!(req.message_type, COMPLETED_ORDER);
        assert_eq!(
            req.data.session_id_str().as_deref(),
            Some("131317_f136999c")
        );
    }

    /// 未知 message_type 也要能解析出来，好回 UnknownMessageType
    #[test]
    fn parses_unknown_message_type() {
        let raw = r#"{"message_type":"bogus","data":{"strategy_order_id":"x","session_id":1}}"#;
        let req: ClientRequest = serde_json::from_str(raw).unwrap();
        assert_eq!(req.message_type, "bogus");
        assert_eq!(req.data.strategy_order_id_nonempty(), Some("x"));
    }

    /// Python `if not session_id` 对 0 / "" / None 都为真
    #[test]
    fn session_id_empty_semantics_match_python() {
        let cases = [
            (r#"{"session_id": 0}"#, None),
            (r#"{"session_id": ""}"#, None),
            (r#"{"session_id": null}"#, None),
            (r#"{}"#, None),
            (r#"{"session_id": 1}"#, Some("1".to_string())),
        ];
        for (raw, want) in cases {
            let d: RequestData = serde_json::from_str(raw).unwrap();
            assert_eq!(d.session_id_str(), want, "input {}", raw);
        }
    }

    /// 缺 data 字段不能 panic
    #[test]
    fn tolerates_missing_data() {
        let req: ClientRequest = serde_json::from_str(r#"{"message_type":"create_order"}"#).unwrap();
        assert!(req.data.strategy_order_id.is_none());
    }
}
