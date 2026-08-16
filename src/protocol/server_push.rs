//! OMS -> 策略端的下行报文。
//!
//! 字段来源 orderService.py 的 gen_msg_update / gen_msg_error /
//! gen_msg_cancel，消费方是 liqLib/client/broker.py::on_message。
//!
//! 用 serde_json::json! 直接构造而非 derive(Serialize)，是为了让字段顺序
//! 和 null 语义与 Python dict 逐字一致，便于日志对比。

use serde_json::{json, Value};

use crate::constants::{CANCEL_ORDER, MSG_TYPE_ERROR, ORDER_UPDATE};

/// gen_msg_update (orderService.py:183-199)
///
/// `order_state` 为空串时取 order 自身的 state —— 照抄 Python 的默认参数行为。
#[allow(clippy::too_many_arguments)]
pub fn gen_msg_update(
    strategy_order_id: Option<&str>,
    exchange_order_id: &str,
    session_id: Option<&str>,
    executed_size: &str,
    executed_val: &str,
    avg_price: &str,
    state: &str,
    last_update_time: i64,
) -> Value {
    json!({
        "message_type": ORDER_UPDATE,
        "data": {
            "strategy_order_id": strategy_order_id,
            "exchange_oid": exchange_order_id,
            "session_id": session_id,
            "executed_size": executed_size,
            "executed_val": executed_val,
            "avg_price": avg_price,
            "state": state,
            "last_update_time": last_update_time
        }
    })
}

/// gen_msg_error (orderService.py:204-214)
pub fn gen_msg_error(
    operation: &str,
    strategy_order_id: Option<&str>,
    session_id: Option<&str>,
    err_str: &str,
) -> Value {
    json!({
        "message_type": MSG_TYPE_ERROR,
        "data": {
            "operation": operation,
            "strategy_order_id": strategy_order_id,
            "session_id": session_id,
            "error": err_str
        }
    })
}

/// gen_msg_cancel (orderService.py:219-229)
///
/// 注意：Python 版把这个消息的调用点注释掉了（orderService.py:520-521），
/// 因为发给 client 会导致其直接 close order 而丢掉最终成交情况。
/// 保留函数以对齐源码结构，但不在撤单成功路径上使用。
#[allow(dead_code)]
pub fn gen_msg_cancel(
    strategy_order_id: Option<&str>,
    session_id: Option<&str>,
    last_update_time: i64,
) -> Value {
    json!({
        "message_type": CANCEL_ORDER,
        "data": {
            "operation": CANCEL_ORDER,
            "strategy_order_id": strategy_order_id,
            "session_id": session_id,
            "last_update_time": last_update_time
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn order_update_shape_matches_python() {
        let msg = gen_msg_update(
            Some("cf35a234-6ffd-46b7-8aac-47c8b3f25035"),
            "1722056252911347968",
            Some("131317"),
            "0.003320",
            "199.76108000",
            "60169",
            "closed",
            1720021102481,
        );
        assert_eq!(msg["message_type"], "order_update");
        let d = &msg["data"];
        assert_eq!(d["strategy_order_id"], "cf35a234-6ffd-46b7-8aac-47c8b3f25035");
        assert_eq!(d["exchange_oid"], "1722056252911347968");
        assert_eq!(d["session_id"], "131317");
        assert_eq!(d["executed_size"], "0.003320");
        assert_eq!(d["executed_val"], "199.76108000");
        assert_eq!(d["avg_price"], "60169");
        assert_eq!(d["state"], "closed");
        assert_eq!(d["last_update_time"], 1720021102481i64);
        // broker.py 只读这 8 个字段，不能多也不能少
        assert_eq!(d.as_object().unwrap().len(), 8);
    }

    /// thr_exchange_wss_handler 里找不到 connection 时 strategy_order_id /
    /// session_id 都是 None，序列化必须是 null 而不是被省略
    #[test]
    fn nulls_are_emitted_not_skipped() {
        let msg = gen_msg_update(None, "999", None, "0", "0", "0", "open", 1);
        let s = serde_json::to_string(&msg).unwrap();
        assert!(s.contains("\"strategy_order_id\":null"), "got {}", s);
        assert!(s.contains("\"session_id\":null"), "got {}", s);
    }

    #[test]
    fn error_shape_matches_python() {
        let msg = gen_msg_error("create_order", Some("sid-1"), Some("131317"), "OrderPlaceFailed sMsg: x");
        assert_eq!(msg["message_type"], "error");
        let d = &msg["data"];
        assert_eq!(d["operation"], "create_order");
        assert_eq!(d["strategy_order_id"], "sid-1");
        assert_eq!(d["session_id"], "131317");
        assert_eq!(d["error"], "OrderPlaceFailed sMsg: x");
        assert_eq!(d.as_object().unwrap().len(), 4);
    }

    #[test]
    fn cancel_shape_matches_python() {
        let msg = gen_msg_cancel(Some("sid-1"), Some("131317"), 1720021102481);
        assert_eq!(msg["message_type"], "cancel_order");
        assert_eq!(msg["data"]["operation"], "cancel_order");
        assert_eq!(msg["data"].as_object().unwrap().len(), 4);
    }

    /// broker.py 用 Decimal(data['executed_size']) 解析，必须是字符串而非数字
    #[test]
    fn numeric_fields_stay_strings() {
        let msg = gen_msg_update(Some("s"), "e", Some("1"), "0.5", "100.25", "200.5", "open", 1);
        assert!(msg["data"]["executed_size"].is_string());
        assert!(msg["data"]["executed_val"].is_string());
        assert!(msg["data"]["avg_price"].is_string());
        // last_update_time 在 Python 里是 int
        assert!(msg["data"]["last_update_time"].is_i64());
    }
}
