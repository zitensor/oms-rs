//! 撤单/下单结果的 REST 回执。
//!
//! Python 的 `_send_order` 是个 async 函数，在 ensure_future 里直接改状态。
//! Rust 侧把 REST 调用放进独立 task，结果作为 RestOutcome 回灌 core，
//! 保证状态转换只发生在 core actor 一处。

use crate::exchange::types::CancelOutcome;

/// 一次 REST 调用的上下文 + 结果
#[derive(Debug)]
pub struct RestOutcome {
    pub conn_key: Option<String>,
    pub strategy_order_id: String,
    pub session_id: Option<String>,
    pub client_order_id: String,
    pub symbol: String,
    pub kind: RestOutcomeKind,
}

#[derive(Debug)]
pub enum RestOutcomeKind {
    /// create_order 成功，携带 exchange_order_id
    CreateOk { exchange_order_id: String },
    /// create_order 失败，携带错误文本（会拼进 error 消息发给策略端）
    CreateErr { error: String },
    /// cancel_order 的归一化结果
    Cancel { outcome: CancelOutcome },
    /// update_order_info 查回来的订单状态，等价于 Python 把结果塞进 msg_queue
    OrderInfo(Box<crate::exchange::types::OrderUpdate>),
}
