//! core 状态机端到端测试。
//!
//! 喂 CoreEvent 序列，断言发给策略端的 order_update / error 消息序列。
//! 覆盖 orderService.py::thr_client_handler 与 _send_order 的各分支。

use std::sync::Arc;

use serde_json::{json, Value};
use tokio::sync::mpsc;

use oms_rs::constants::*;
use oms_rs::core::{CaptureSink, CoreEvent, OmsCore};
use oms_rs::core::order::Order;
use oms_rs::exchange::binance::wss::normalize_ws_order as normalize_binance_ws_order;
use oms_rs::exchange::mock::{CreateBehavior, MockAdapter};
use oms_rs::exchange::types::{CancelOutcome, OrderUpdate};
use oms_rs::exchange::Adapter;

const CONN: &str = "7";

struct Harness {
    core: OmsCore<CaptureSink>,
    sink: Arc<CaptureSink>,
    rx: mpsc::UnboundedReceiver<CoreEvent>,
}

fn harness(mock: MockAdapter) -> Harness {
    let sink = Arc::new(CaptureSink::new());
    let adapter = Arc::new(Adapter::Mock(mock));
    let (tx, rx) = mpsc::unbounded_channel();
    let core = OmsCore::new(sink.clone(), adapter, tx);
    Harness { core, sink, rx }
}

impl Harness {
    fn client(&mut self, msg: Value) {
        self.core.handle(CoreEvent::ClientMsg {
            conn_id: CONN.to_string(),
            data: msg.to_string(),
        });
    }

    /// 把 spawn 出去的 REST task 结果抽回来并交给 core 处理
    async fn drain_rest(&mut self) {
        // 让 spawn 的 task 有机会跑完
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        while let Ok(ev) = self.rx.try_recv() {
            self.core.handle(ev);
        }
    }

    fn exchange(&mut self, u: OrderUpdate) {
        self.core.handle(CoreEvent::ExchangeUpdate(u));
    }
}

fn create_msg(sid: &str) -> Value {
    json!({
        "message_type": CREATE_ORDER,
        "data": {
            "symbol": "BTCUSDT",
            "side": "BUY",
            "price": "60261.55",
            "size": "0.003320",
            "order_type": "GTC",
            "strategy_order_id": sid,
            "session_id": 131317,
            "strategy": "StMakerDepth"
        }
    })
}

fn cancel_msg(sid: &str) -> Value {
    json!({
        "message_type": CANCEL_ORDER,
        "data": {
            "symbol": "BTCUSDT",
            "strategy_order_id": sid,
            "exchange_oid": "",
            "session_id": 131317
        }
    })
}

fn update(eid: &str, cid: &str, state: &str, exec: &str, avg: &str) -> OrderUpdate {
    OrderUpdate {
        topic: "cumulative".into(),
        exchange_order_id: eid.into(),
        client_order_id: cid.into(),
        last_update_timestamp: 1720021102481,
        state: state.into(),
        avg_price: avg.into(),
        size: Some("0.003320".into()),
        unfilled_amount: "0".into(),
        executed_size: exec.into(),
        executed_val: None,
        filled_amount: None,
        filled_cash_amount: None,
    }
}

#[test]
fn metrics_tick_publishes_pending_and_open_orders() {
    let mut h = harness(MockAdapter::new());
    let pool = h.core.orders.get_mut(&None).unwrap();
    pool.strategy_intended_orders.insert(
        "pending-1".into(),
        Order {
            strategy_order_id: "pending-1".into(),
            ..Default::default()
        },
    );
    pool.exchange_open_orders.insert(
        "exchange-1".into(),
        Order {
            strategy_order_id: "open-1".into(),
            exchange_order_id: "exchange-1".into(),
            symbol: "ETHUSDT".into(),
            side: "BUY".into(),
            price: "3000".into(),
            size: "0.5".into(),
            unfilled_amount: "0.2".into(),
            ..Default::default()
        },
    );

    h.core.handle(CoreEvent::MetricsTick);

    let snapshot = h.core.metrics.snapshot(0);
    assert_eq!(snapshot.orders.pending_orders, 1);
    assert_eq!(snapshot.orders.open_orders, 1);
    assert_eq!(snapshot.orders.visible_open_orders.len(), 1);
    assert_eq!(snapshot.orders.visible_open_orders[0].symbol, "ETHUSDT");
}

// ───────────────────── 校验分支 ─────────────────────

#[tokio::test]
async fn unknown_message_type_returns_error() {
    let mut h = harness(MockAdapter::new());
    h.client(json!({
        "message_type": "bogus",
        "data": {"strategy_order_id": "s1", "session_id": 1}
    }));

    let errs = h.sink.of_type(MSG_TYPE_ERROR);
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0]["data"]["error"], ERR_UNKNOWN_MESSAGE_TYPE);
    assert_eq!(errs[0]["data"]["operation"], "bogus");
}

#[tokio::test]
async fn missing_strategy_order_id_returns_error() {
    let mut h = harness(MockAdapter::new());
    h.client(json!({
        "message_type": CREATE_ORDER,
        "data": {"session_id": 1}
    }));

    let errs = h.sink.of_type(MSG_TYPE_ERROR);
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0]["data"]["error"], ERR_WRONG_STRATEGY_ORDER_ID);
}

/// session_id 为 0 时 Python 的 `if not session_id` 为真
#[tokio::test]
async fn zero_session_id_returns_error() {
    let mut h = harness(MockAdapter::new());
    h.client(json!({
        "message_type": CREATE_ORDER,
        "data": {"strategy_order_id": "s1", "session_id": 0}
    }));

    let errs = h.sink.of_type(MSG_TYPE_ERROR);
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0]["data"]["error"], ERR_WRONG_SESSION_ID);
}

/// 校验顺序：message_type 先于 strategy_order_id
#[tokio::test]
async fn validation_order_message_type_first() {
    let mut h = harness(MockAdapter::new());
    // 两个问题都有，应只报 UnknownMessageType
    h.client(json!({"message_type": "bogus", "data": {"session_id": 1}}));
    let errs = h.sink.of_type(MSG_TYPE_ERROR);
    assert_eq!(errs[0]["data"]["error"], ERR_UNKNOWN_MESSAGE_TYPE);
}

// ───────────────────── 下单 ─────────────────────

#[tokio::test]
async fn create_order_success_emits_single_update() {
    let mut h = harness(
        MockAdapter::new().push_create(CreateBehavior::Ok("1722056252911347968".into())),
    );

    h.client(create_msg("s1"));
    // 下单前不应有任何消息
    assert!(h.sink.messages().is_empty());

    h.drain_rest().await;

    let ups = h.sink.of_type(ORDER_UPDATE);
    assert_eq!(ups.len(), 1, "got {:?}", h.sink.messages());
    assert_eq!(ups[0]["data"]["strategy_order_id"], "s1");
    assert_eq!(ups[0]["data"]["exchange_oid"], "1722056252911347968");
    assert_eq!(ups[0]["data"]["state"], STATE_OPEN);
    assert_eq!(ups[0]["data"]["session_id"], "131317");
    assert!(h.sink.of_type(MSG_TYPE_ERROR).is_empty());
}

/// client_order_id 格式：{strategy}{微秒后12位}
///
/// 不含下划线是刻意的：OKX 的 clOrdId 只接受字母数字，带下划线会被
/// 51000 "Parameter clOrdId error" 整单拒掉。
#[tokio::test]
async fn create_order_uses_strategy_prefixed_client_order_id() {
    let mock = MockAdapter::new().push_create(CreateBehavior::Ok("e1".into()));
    let calls = mock.calls();
    let mut h = harness(mock);

    h.client(create_msg("s1"));
    h.drain_rest().await;

    let g = calls.lock().unwrap();
    assert_eq!(g.creates.len(), 1);
    let cid = &g.creates[0].client_order_id;
    assert!(cid.starts_with("StMakerDepth"), "got {}", cid);
    assert!(
        cid.chars().all(|c| c.is_ascii_alphanumeric()),
        "clOrdId 必须是纯字母数字, got {cid}"
    );
    // 时间戳尾段完整保留（唯一性来源）
    assert_eq!(cid.trim_start_matches("StMakerDepth").len(), 12);
    // 价格/数量原样透传给交易所
    assert_eq!(g.creates[0].price, "60261.55");
    assert_eq!(g.creates[0].size, "0.003320");
}

/// Binance 私有流事件必须经过同一 CoreEvent 路径，并输出 broker.py 所需的
/// 8 个字段；交易所适配器不得直接向策略连接发送自定义消息。
#[tokio::test]
async fn binance_fill_uses_common_strategy_wire_protocol() {
    let mock = MockAdapter::new().push_create(CreateBehavior::Ok("28".into()));
    let calls = mock.calls();
    let mut h = harness(mock);

    h.client(create_msg("binance-s1"));
    h.drain_rest().await;
    h.sink.clear();

    let cid = calls.lock().unwrap().creates[0].client_order_id.clone();
    let raw = json!({
        "e": "executionReport",
        "E": 1720021102482i64,
        "s": "BTCUSDT",
        "c": cid,
        "S": "BUY",
        "o": "LIMIT",
        "f": "GTC",
        "q": "0.003320",
        "p": "60261.55",
        "X": "FILLED",
        "i": 28,
        "z": "0.003320",
        "Z": "199.76108000",
        "T": 1720021102481i64
    });
    let update = normalize_binance_ws_order(&raw, "spot").unwrap();
    h.exchange(update);

    let messages = h.sink.of_type(ORDER_UPDATE);
    assert_eq!(messages.len(), 1, "got {:?}", h.sink.messages());
    let data = messages[0]["data"].as_object().unwrap();
    assert_eq!(data.len(), 8, "strategy protocol field count changed");
    assert_eq!(data["strategy_order_id"], "binance-s1");
    assert_eq!(data["exchange_oid"], "28");
    assert_eq!(data["session_id"], "131317");
    assert_eq!(data["executed_size"], "0.003320");
    assert_eq!(data["avg_price"], "60169.00");
    assert_eq!(data["state"], STATE_CLOSED);
    assert!(data["executed_val"].is_string());
    assert!(data["last_update_time"].is_i64());
}

/// orderService.py:583-600 —— 下单失败发两条消息：error + internal_closed 的 update
#[tokio::test]
async fn create_order_failure_emits_error_then_internal_closed() {
    let mut h = harness(
        MockAdapter::new().push_create(CreateBehavior::Err("{'retCode': 10001}".into())),
    );

    h.client(create_msg("s1"));
    h.drain_rest().await;

    let msgs = h.sink.messages();
    assert_eq!(msgs.len(), 2, "got {:?}", msgs);

    // 第一条是 error
    assert_eq!(msgs[0]["message_type"], MSG_TYPE_ERROR);
    assert_eq!(msgs[0]["data"]["operation"], CREATE_ORDER);
    let err = msgs[0]["data"]["error"].as_str().unwrap();
    assert!(err.starts_with(ERR_ORDER_PLACE_FAILED), "got {}", err);
    assert!(err.contains("10001"), "错误详情应保留: {}", err);

    // 第二条是 internal_closed 的 order_update
    assert_eq!(msgs[1]["message_type"], ORDER_UPDATE);
    assert_eq!(msgs[1]["data"]["state"], STATE_INTERNAL_CLOSED);
    assert_eq!(msgs[1]["data"]["strategy_order_id"], "s1");
}

/// orderService.py:421-426
#[tokio::test]
async fn duplicate_create_order_returns_error() {
    let mut h = harness(MockAdapter::new().push_create(CreateBehavior::Ok("e1".into())));

    h.client(create_msg("s1"));
    h.drain_rest().await;
    h.sink.clear();

    // 同一个 strategy_order_id 再来一次
    h.client(create_msg("s1"));

    let errs = h.sink.of_type(MSG_TYPE_ERROR);
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0]["data"]["error"], ERR_DUPLICATE_ORDER);
}

// ───────────────────── 撤单 ─────────────────────

/// orderService.py:378-387 —— 完全不认识的订单
#[tokio::test]
async fn cancel_unknown_order_returns_not_exist() {
    let mut h = harness(MockAdapter::new());
    h.client(cancel_msg("never-seen"));

    let errs = h.sink.of_type(MSG_TYPE_ERROR);
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0]["data"]["error"], ERR_ORDER_NOT_EXIST);
    assert_eq!(errs[0]["data"]["operation"], CANCEL_ORDER);
}

/// 撤单成功时发 order_update（而非 gen_msg_cancel），
/// 对齐 orderService.py:520-522 的注释决策
#[tokio::test]
async fn cancel_success_emits_order_update_not_cancel_msg() {
    let mut h = harness(
        MockAdapter::new()
            .push_create(CreateBehavior::Ok("e1".into()))
            .push_cancel(CancelOutcome::success("e1".into(), "c1".into())),
    );

    h.client(create_msg("s1"));
    h.drain_rest().await;
    h.sink.clear();

    h.client(cancel_msg("s1"));
    h.drain_rest().await;

    // 只应有 order_update，绝不能有 message_type == cancel_order
    assert!(
        h.sink.of_type(CANCEL_ORDER).is_empty(),
        "不应发 cancel_order 消息，否则策略端会提前 close: {:?}",
        h.sink.messages()
    );
    assert_eq!(h.sink.of_type(ORDER_UPDATE).len(), 1);
}

/// OKX 私有 WS 可能先推送 closed，随后 REST 才返回撤单成功。
/// 两条通道确认的是同一状态，策略端只能收到一次 closed。
#[tokio::test]
async fn ws_closed_before_cancel_rest_response_is_deduplicated() {
    let mock = MockAdapter::new()
        .push_create(CreateBehavior::Ok("e1".into()))
        .push_cancel(CancelOutcome::success("e1".into(), "c1".into()));
    let calls = mock.calls();
    let mut h = harness(mock);

    h.client(create_msg("s1"));
    h.drain_rest().await;
    let cid = calls.lock().unwrap().creates[0].client_order_id.clone();
    h.sink.clear();

    // 发起撤单但暂不消费 REST 回执，先注入私有 WS 的 closed。
    h.client(cancel_msg("s1"));
    h.exchange(update("e1", &cid, STATE_CLOSED, "0", "0"));
    h.drain_rest().await;

    let updates = h.sink.of_type(ORDER_UPDATE);
    assert_eq!(updates.len(), 1, "got {:?}", h.sink.messages());
    assert_eq!(updates[0]["data"]["state"], STATE_CLOSED);
    assert!(h.sink.of_type(MSG_TYPE_ERROR).is_empty());
}

/// orderService.py:523-551 —— 撤单失败要发 update + error，并重新查单
#[tokio::test]
async fn cancel_retry_emits_update_and_error_then_pulls_order_info() {
    let mock = MockAdapter::new()
        .push_create(CreateBehavior::Ok("e1".into()))
        .push_cancel(CancelOutcome::retry("e1".into(), "c1".into()))
        .push_info(Some(update("e1", "c1", STATE_CLOSED, "0.003320", "60169")));
    let calls = mock.calls();
    let mut h = harness(mock);

    h.client(create_msg("s1"));
    h.drain_rest().await;
    h.sink.clear();

    h.client(cancel_msg("s1"));
    h.drain_rest().await;
    // 撤单回执处理时才 spawn 查单 task，需再抽一轮
    h.drain_rest().await;

    // 应该发过 order_update 与 error
    assert!(!h.sink.of_type(ORDER_UPDATE).is_empty());
    let errs = h.sink.of_type(MSG_TYPE_ERROR);
    assert_eq!(errs.len(), 1);
    assert!(
        errs[0]["data"]["error"]
            .as_str()
            .unwrap()
            .contains("cancel failed"),
        "got {}",
        errs[0]["data"]["error"]
    );

    // 订单未完成 -> 触发 get_order_info
    let g = calls.lock().unwrap();
    assert_eq!(g.infos.len(), 1, "应重新查单");
    assert_eq!(g.infos[0].0, "e1");
}

/// 已经 closed 的订单再撤，直接回 update 不打交易所
#[tokio::test]
async fn cancel_already_closed_order_skips_exchange() {
    let mock = MockAdapter::new().push_create(CreateBehavior::Ok("e1".into()));
    let calls = mock.calls();
    let mut h = harness(mock);

    h.client(create_msg("s1"));
    h.drain_rest().await;
    let cid = calls.lock().unwrap().creates[0].client_order_id.clone();
    // 交易所推来 closed
    h.exchange(update("e1", &cid, STATE_CLOSED, "0.003320", "60169"));
    h.sink.clear();

    h.client(cancel_msg("s1"));
    h.drain_rest().await;

    let g = calls.lock().unwrap();
    assert!(g.cancels.is_empty(), "已 closed 不应再发撤单请求");
    // 应该直接回一条 order_update
    drop(g);
    assert_eq!(h.sink.of_type(ORDER_UPDATE).len(), 1);
}

// ───────────────────── 交易所推送 ─────────────────────

#[tokio::test]
async fn exchange_update_computes_executed_val() {
    let mock = MockAdapter::new().push_create(CreateBehavior::Ok("e1".into()));
    let calls = mock.calls();
    let mut h = harness(mock);

    h.client(create_msg("s1"));
    h.drain_rest().await;
    let cid = calls.lock().unwrap().creates[0].client_order_id.clone();
    h.sink.clear();

    h.exchange(update("e1", &cid, STATE_CLOSED, "0.003320", "60169"));

    let ups = h.sink.of_type(ORDER_UPDATE);
    assert_eq!(ups.len(), 1);
    // 0.003320 * 60169
    assert_eq!(ups[0]["data"]["executed_val"], "199.761080");
    assert_eq!(ups[0]["data"]["executed_size"], "0.003320");
    assert_eq!(ups[0]["data"]["avg_price"], "60169");
    assert_eq!(ups[0]["data"]["state"], STATE_CLOSED);
}

/// orderService.py:688-693 —— 非本 OMS 下的单直接丢弃
#[tokio::test]
async fn unknown_client_order_id_is_dropped() {
    let mut h = harness(MockAdapter::new());
    h.exchange(update("e-other", "somebody-elses-cid", STATE_OPEN, "0", "0"));
    assert!(
        h.sink.messages().is_empty(),
        "不认识的 client_order_id 不应产生任何推送"
    );
}

/// orderService.py:732 的 `if True` —— 即使成交量没变也要推
#[tokio::test]
async fn every_update_is_pushed_even_without_progress() {
    let mock = MockAdapter::new().push_create(CreateBehavior::Ok("e1".into()));
    let calls = mock.calls();
    let mut h = harness(mock);

    h.client(create_msg("s1"));
    h.drain_rest().await;
    let cid = calls.lock().unwrap().creates[0].client_order_id.clone();
    h.sink.clear();

    // 连推三条完全一样的 open 状态
    for _ in 0..3 {
        h.exchange(update("e1", &cid, STATE_OPEN, "0", "0"));
    }

    assert_eq!(
        h.sink.of_type(ORDER_UPDATE).len(),
        3,
        "任何更新都应推给策略端"
    );
}

/// KuCoin avg_price = -1 时用 executed_val 而不做乘法
#[tokio::test]
async fn negative_avg_price_passes_executed_val_through() {
    let mock = MockAdapter::new().push_create(CreateBehavior::Ok("e1".into()));
    let calls = mock.calls();
    let mut h = harness(mock);

    h.client(create_msg("s1"));
    h.drain_rest().await;
    let cid = calls.lock().unwrap().creates[0].client_order_id.clone();
    h.sink.clear();

    let mut u = update("e1", &cid, STATE_CLOSED, "5", "-1");
    u.executed_val = Some("416.9895".into());
    h.exchange(u);

    let ups = h.sink.of_type(ORDER_UPDATE);
    assert_eq!(ups[0]["data"]["executed_val"], "416.9895");
}

// ───────────────────── completed + GC ─────────────────────

/// completed_order 后 GC 应清掉索引
#[tokio::test]
async fn completed_order_then_gc_clears_index() {
    let mut h = harness(MockAdapter::new().push_create(CreateBehavior::Ok("e1".into())));

    h.client(create_msg("s1"));
    h.drain_rest().await;
    assert_eq!(h.core.oid_card_pack.len(), 1);

    h.client(json!({
        "message_type": COMPLETED_ORDER,
        "data": {
            "symbol": "BTCUSDT",
            "strategy_order_id": "s1",
            "exchange_oid": "e1",
            "session_id": 131317
        }
    }));

    h.core.handle(CoreEvent::CacheTick);

    assert_eq!(h.core.oid_card_pack.len(), 0, "GC 后索引应清空");
    assert!(h.core.exchange_to_client_order_id.is_empty());
}

/// completed_order 找不到订单时只记日志，不崩不发消息
#[tokio::test]
async fn completed_unknown_order_is_noop() {
    let mut h = harness(MockAdapter::new());
    h.client(json!({
        "message_type": COMPLETED_ORDER,
        "data": {"strategy_order_id": "nope", "exchange_oid": "", "session_id": 1}
    }));
    assert!(h.sink.messages().is_empty());
}

/// 完整生命周期：下单 -> 部分成交 -> 全部成交 -> completed -> GC
#[tokio::test]
async fn full_order_lifecycle() {
    let mock = MockAdapter::new().push_create(CreateBehavior::Ok("e1".into()));
    let calls = mock.calls();
    let mut h = harness(mock);

    h.client(create_msg("s1"));
    h.drain_rest().await;
    let cid = calls.lock().unwrap().creates[0].client_order_id.clone();

    // 部分成交
    let mut partial = update("e1", &cid, STATE_OPEN, "0.001", "60000");
    partial.unfilled_amount = "0.002320".into();
    h.exchange(partial);

    // 全部成交
    h.exchange(update("e1", &cid, STATE_CLOSED, "0.003320", "60169"));

    let ups = h.sink.of_type(ORDER_UPDATE);
    // 下单回执 + 两次推送
    assert_eq!(ups.len(), 3, "got {:?}", ups);
    assert_eq!(ups[0]["data"]["state"], STATE_OPEN);
    assert_eq!(ups[1]["data"]["state"], STATE_OPEN);
    assert_eq!(ups[1]["data"]["executed_size"], "0.001");
    assert_eq!(ups[2]["data"]["state"], STATE_CLOSED);
    assert_eq!(ups[2]["data"]["executed_size"], "0.003320");

    // 策略端确认完成
    h.client(json!({
        "message_type": COMPLETED_ORDER,
        "data": {"strategy_order_id": "s1", "exchange_oid": "e1", "session_id": 131317}
    }));
    h.core.handle(CoreEvent::CacheTick);
    assert_eq!(h.core.oid_card_pack.len(), 0);
}

/// WS 推送先于 REST 回执到达时，不应把已推进的状态覆盖回去
#[tokio::test]
async fn ws_push_before_rest_response_is_not_clobbered() {
    let mock = MockAdapter::new().push_create(CreateBehavior::Ok("e1".into()));
    let calls = mock.calls();
    let mut h = harness(mock);

    h.client(create_msg("s1"));
    // 此时 REST 还没回，先让 WS 推送到达。
    // client_order_id 已在 oid_card_pack 里（下单前就登记），故能匹配上。
    let cid = {
        // 直接从 core 状态里取，因为 REST 还没被 drain
        let pool = h.core.orders.get(&Some(CONN.to_string())).unwrap();
        pool.strategy_to_client_order_id.get("s1").unwrap().clone()
    };
    h.exchange(update("e1", &cid, STATE_CLOSED, "0.003320", "60169"));

    // 再让 REST 回执进来
    h.drain_rest().await;

    let ups = h.sink.of_type(ORDER_UPDATE);
    // WS 已经发送过终态，REST 对相同订单号只能作为幂等确认，不能再发消息。
    assert_eq!(ups.len(), 1, "got {:?}", h.sink.messages());
    let last = ups.last().unwrap();
    assert_eq!(
        last["data"]["state"], STATE_CLOSED,
        "REST 回执不应覆盖已成交状态: {:?}",
        ups
    );
    let _ = calls;
}
