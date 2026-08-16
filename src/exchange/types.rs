//! 交易所适配层的公共类型。
//!
//! `OrderUpdate` 是各交易所私有 WS 推送与 REST 查单归一化后的统一结构，
//! 对应 Python 各 client.py 里 `format_wss_order_info` 返回的 dict。
//! core 的 exchange_handler 只认这个结构。

use serde::{Deserialize, Serialize};

/// Python 归一化 dict 的 topic 字段恒为 "cumulative"（累计口径）。
///
/// orderService.py:711 还有一个 'add-on'（增量口径）分支，但 Bybit/KuCoin
/// 都不产生它，Python 注释也写着「这部分代码似乎从来没有被执行到」。
pub const TOPIC_CUMULATIVE: &str = "cumulative";
pub const TOPIC_ADD_ON: &str = "add-on";

/// 归一化后的订单事件。
///
/// 字段名与 Python dict 的 key 一一对应，便于日志对照。
/// 数值一律 String，保持交易所原始文本，不做浮点转换。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OrderUpdate {
    pub topic: String,
    pub exchange_order_id: String,
    /// 交易所可能不回传（例如非本 OMS 下的单），此时靠
    /// exchange_to_client_order_id 反查
    pub client_order_id: String,
    pub last_update_timestamp: i64,
    /// "open" | "closed"
    pub state: String,
    pub avg_price: String,
    /// 订单原始总量。KuCoin 查单接口不返回，故为 Option ——
    /// orderService.py:764 对应 `if 'size' in order` 判断。
    pub size: Option<String>,
    pub unfilled_amount: String,
    pub executed_size: String,
    /// 已成交金额。仅 KuCoin 查单返回，Bybit 不返回。
    pub executed_val: Option<String>,
    /// 仅 add-on 口径用到
    pub filled_amount: Option<String>,
    pub filled_cash_amount: Option<String>,
}

impl OrderUpdate {
    pub fn new_cumulative() -> Self {
        Self {
            topic: TOPIC_CUMULATIVE.to_string(),
            ..Default::default()
        }
    }
}

/// 撤单结果，对应 Python 各 client.py 里 cancel_order 返回的 dict。
///
/// `code` 的语义被 orderService.py::_send_order 的三分支直接依赖：
///   "0"  -> 撤单成功
///   "1"  -> 撤单失败，需要重查订单状态
///   其他 -> 未知，走 else 分支
#[derive(Debug, Clone, Default)]
pub struct CancelOutcome {
    pub exchange_order_id: String,
    pub client_order_id: String,
    pub code: String,
    pub msg: String,
}

impl CancelOutcome {
    pub fn success(exchange_order_id: String, client_order_id: String) -> Self {
        Self {
            exchange_order_id,
            client_order_id,
            code: "0".to_string(),
            msg: String::new(),
        }
    }

    /// 交易所明确返回失败 -> code "1" + msg "retry"，
    /// 对齐 bybit/client.py:366-367、kucoin/client.py:613-614
    pub fn retry(exchange_order_id: String, client_order_id: String) -> Self {
        Self {
            exchange_order_id,
            client_order_id,
            code: "1".to_string(),
            msg: "retry".to_string(),
        }
    }

    /// 解析异常等未知情况 -> code 保持初始 "-1"
    pub fn unknown(exchange_order_id: String, client_order_id: String, msg: String) -> Self {
        Self {
            exchange_order_id,
            client_order_id,
            code: "-1".to_string(),
            msg,
        }
    }

    pub fn is_success(&self) -> bool {
        self.code == "0"
    }

    pub fn is_retry(&self) -> bool {
        self.code == "1"
    }
}

/// 撤单请求，对应 Python `_send_order` 传给 adapter 的 data dict
#[derive(Debug, Clone)]
pub struct CancelRequest {
    pub client_order_id: String,
    pub symbol: String,
    /// 有 exchange_order_id 时优先按它撤，否则按 client_order_id 撤
    pub exchange_order_id: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum AdapterError {
    /// 网络/超时，可重试
    #[error("http error: {0}")]
    Http(String),
    /// 交易所业务拒单
    #[error("sMsg: {0}")]
    Exchange(String),
    /// 响应结构与预期不符
    #[error("parse error: {0}")]
    Parse(String),
}

impl From<reqwest::Error> for AdapterError {
    fn from(e: reqwest::Error) -> Self {
        AdapterError::Http(e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancel_outcome_code_semantics() {
        let ok = CancelOutcome::success("e1".into(), "c1".into());
        assert_eq!(ok.code, "0");
        assert!(ok.is_success());
        assert!(!ok.is_retry());

        let retry = CancelOutcome::retry("e1".into(), "c1".into());
        assert_eq!(retry.code, "1");
        assert_eq!(retry.msg, "retry");
        assert!(retry.is_retry());
        assert!(!retry.is_success());

        let unk = CancelOutcome::unknown("e1".into(), "c1".into(), "boom".into());
        assert_eq!(unk.code, "-1");
        assert!(!unk.is_success());
        assert!(!unk.is_retry());
    }

    #[test]
    fn order_update_defaults_to_cumulative() {
        let u = OrderUpdate::new_cumulative();
        assert_eq!(u.topic, TOPIC_CUMULATIVE);
        assert!(u.size.is_none());
        assert!(u.executed_val.is_none());
    }

    /// Python 下单失败时把异常字符串直接拼进 error 消息，
    /// Bybit 抛的是 `Exception("sMsg: {res}")`
    #[test]
    fn exchange_error_keeps_smsg_prefix() {
        let e = AdapterError::Exchange("{'retCode': 10001}".to_string());
        assert_eq!(e.to_string(), "sMsg: {'retCode': 10001}");
    }
}
