//! 协议 golden test。
//!
//! 用策略端（liqLib/client/broker.py）与交易所的真实报文断言，
//! 确保 Rust 版与 Python 版的线上格式完全一致。

use serde_json::Value;

use oms_rs::constants::*;
use oms_rs::protocol::client_request::ClientRequest;
use oms_rs::protocol::{gen_msg_error, gen_msg_update};

// ───────────── 上行：策略端 -> OMS ─────────────

/// broker.py::_create_order 实际发出的完整报文
#[test]
fn golden_create_order_from_broker() {
    let raw = r#"{"message_type": "create_order", "data": {"symbol": "BTCUSDT",
        "side": "BUY", "price": "60261.55", "size": "0.003320", "offset": null,
        "leverage_rate": null, "margin_trade": null, "order_type": "GTC",
        "strategy_order_id": "cf35a234-6ffd-46b7-8aac-47c8b3f25035",
        "session_id": 131317, "strategy": "StMakerDepth", "ts": "17458137312884740"}}"#;

    let req: ClientRequest = serde_json::from_str(raw).unwrap();
    assert_eq!(req.message_type, CREATE_ORDER);
    assert_eq!(req.data.symbol.as_deref(), Some("BTCUSDT"));
    assert_eq!(req.data.price.as_deref(), Some("60261.55"));
    assert_eq!(req.data.size.as_deref(), Some("0.003320"));
    assert_eq!(req.data.order_type.as_deref(), Some("GTC"));
    assert_eq!(req.data.strategy.as_deref(), Some("StMakerDepth"));
    assert_eq!(req.data.session_id_str().as_deref(), Some("131317"));
}

/// broker.py 用 str(uuid4()) 作 strategy_order_id
#[test]
fn golden_uuid_strategy_order_id() {
    let raw = r#"{"message_type":"create_order","data":{
        "strategy_order_id":"cf35a234-6ffd-46b7-8aac-47c8b3f25035","session_id":1,
        "symbol":"XBTUSDTM","side":"SELL","price":"61000","size":"3","order_type":"POST_ONLY"}}"#;
    let req: ClientRequest = serde_json::from_str(raw).unwrap();
    assert_eq!(
        req.data.strategy_order_id_nonempty(),
        Some("cf35a234-6ffd-46b7-8aac-47c8b3f25035")
    );
    assert_eq!(req.data.order_type.as_deref(), Some("POST_ONLY"));
}

/// session_id 也可能是 "131317_f136999c" 这种字符串形式
/// （见 orderService.py:531-535 的日志样本）
#[test]
fn golden_composite_session_id() {
    let raw = r#"{"message_type":"cancel_order","data":{"symbol":"BNB_USDT",
        "strategy_order_id":"1e788883-0edf-4b1a-9930-240c2787f7cb",
        "exchange_oid":"11024803259527422","correlation_id":null,
        "session_id":"131317_f136999c"}}"#;
    let req: ClientRequest = serde_json::from_str(raw).unwrap();
    assert_eq!(
        req.data.session_id_str().as_deref(),
        Some("131317_f136999c")
    );
    assert_eq!(req.data.exchange_oid.as_deref(), Some("11024803259527422"));
}

// ───────────── 下行：OMS -> 策略端 ─────────────

/// broker.py::on_message 读 order_update 的全部字段
#[test]
fn golden_order_update_consumed_by_broker() {
    let msg = gen_msg_update(
        Some("cf35a234-6ffd-46b7-8aac-47c8b3f25035"),
        "1722056252911347968",
        Some("131317"),
        "0.003320",
        "199.761080",
        "60169",
        STATE_CLOSED,
        1720021102481,
    );

    // broker.py:200-265 依次访问这些 key
    let d = &msg["data"];
    for key in [
        "strategy_order_id",
        "exchange_oid",
        "session_id",
        "executed_size",
        "executed_val",
        "avg_price",
        "state",
        "last_update_time",
    ] {
        assert!(d.get(key).is_some(), "broker.py 需要字段 {}", key);
    }

    // broker.py:230 用 State(data['state']) 构造枚举，取值必须是这三种之一
    let state = d["state"].as_str().unwrap();
    assert!(
        [STATE_OPEN, STATE_CLOSED, STATE_INTERNAL_CLOSED].contains(&state),
        "非法 state: {}",
        state
    );
}

/// broker.py:213 `Decimal(data['executed_size'])` —— 必须是字符串
#[test]
fn golden_numeric_fields_are_strings() {
    let msg = gen_msg_update(
        Some("s"),
        "e",
        Some("1"),
        "0.003320",
        "199.761080",
        "60169",
        STATE_OPEN,
        1,
    );
    let d = &msg["data"];
    assert!(d["executed_size"].is_string(), "executed_size 必须是字符串");
    assert!(d["executed_val"].is_string(), "executed_val 必须是字符串");
    assert!(d["avg_price"].is_string(), "avg_price 必须是字符串");
    // last_update_time 在 Python 侧是 int
    assert!(d["last_update_time"].is_i64());
}

/// 找不到归属 connection 时字段为 null，broker.py 侧要能解析
#[test]
fn golden_null_fields_serialized_explicitly() {
    let msg = gen_msg_update(None, "e1", None, "0", "0", "0", STATE_OPEN, 1);
    let s = serde_json::to_string(&msg).unwrap();
    // 必须显式输出 null 而不是省略 key
    assert!(s.contains(r#""strategy_order_id":null"#), "got {}", s);
    assert!(s.contains(r#""session_id":null"#), "got {}", s);

    // 往返解析
    let back: Value = serde_json::from_str(&s).unwrap();
    assert!(back["data"]["strategy_order_id"].is_null());
}

/// broker.py:273-305 处理 error 消息
#[test]
fn golden_error_consumed_by_broker() {
    let msg = gen_msg_error(
        CANCEL_ORDER,
        Some("cf35a234-6ffd-46b7-8aac-47c8b3f25035"),
        Some("131317"),
        ERR_ORDER_NOT_EXIST,
    );
    assert_eq!(msg["message_type"], MSG_TYPE_ERROR);
    let d = &msg["data"];
    // broker.py:276 检查 'operation' in message['data']
    assert_eq!(d["operation"], CANCEL_ORDER);
    // broker.py:275 读 strategy_order_id
    assert!(d["strategy_order_id"].is_string());
    // broker.py:279 检查 "error" in message['data']
    assert!(d["error"].is_string());
}

/// 下单失败的 error 文本要能被人和日志识别
#[test]
fn golden_place_failed_error_text() {
    let msg = gen_msg_error(
        CREATE_ORDER,
        Some("s1"),
        Some("131317"),
        &format!("{} sMsg: {{'retCode': 10001}}", ERR_ORDER_PLACE_FAILED),
    );
    let err = msg["data"]["error"].as_str().unwrap();
    assert!(err.starts_with("OrderPlaceFailed"), "got {}", err);
    assert!(err.contains("retCode"), "交易所错误详情应保留: {}", err);
}

/// 上下行往返：序列化后能被自己解析回来
#[test]
fn golden_roundtrip_serialization() {
    let msg = gen_msg_update(
        Some("s1"),
        "1722056252911347968",
        Some("131317"),
        "0.003320",
        "199.761080",
        "60169",
        STATE_CLOSED,
        1720021102481,
    );
    let text = serde_json::to_string(&msg).unwrap();
    let back: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(back, msg);
    // 数值字符串不能在往返中被改写
    assert_eq!(back["data"]["executed_val"], "199.761080");
}

/// 三种上行 message_type 都在白名单里，且拼写与 broker.py 一致
#[test]
fn golden_message_type_strings() {
    assert_eq!(CREATE_ORDER, "create_order");
    assert_eq!(CANCEL_ORDER, "cancel_order");
    assert_eq!(COMPLETED_ORDER, "completed_order");
    assert_eq!(ORDER_UPDATE, "order_update");
    assert_eq!(MSG_TYPE_ERROR, "error");
    assert_eq!(ALL_MESSAGE_TYPE.len(), 3);
}

/// 订单状态字符串与 broker.py 的 State 枚举一致
#[test]
fn golden_state_strings() {
    assert_eq!(STATE_OPEN, "open");
    assert_eq!(STATE_CLOSED, "closed");
    assert_eq!(STATE_INTERNAL_CLOSED, "internal_closed");
}

/// 校验错误串与 constants.py 一致
#[test]
fn golden_validation_error_strings() {
    assert_eq!(ERR_UNKNOWN_MESSAGE_TYPE, "UnknownMessageType");
    assert_eq!(ERR_WRONG_STRATEGY_ORDER_ID, "WrongStrategyOrderId");
    assert_eq!(ERR_WRONG_SESSION_ID, "WrongSessionId");
    assert_eq!(ERR_DUPLICATE_ORDER, "DuplicateOrder");
    assert_eq!(ERR_ORDER_NOT_EXIST, "OrderNotExist");
    assert_eq!(ERR_ORDER_PLACE_FAILED, "OrderPlaceFailed");
}
