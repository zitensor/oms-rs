//! REST 调用派发与回执处理，对齐 orderService.py::_send_order (485-654)
//!
//! Python 在 ensure_future 出来的协程里直接改状态；这里拆成两半：
//! spawn_* 只发起 REST，回执经 CoreEvent::RestResult 回到 core 再改状态。

use tracing::{error, info};

use super::client_handler::update_msg_from_order;
use super::order::{now_ms_with_offset, Order};
use super::order_pool::ConnKey;
use super::rest_outcome::{RestOutcome, RestOutcomeKind};
use super::{ClientSink, CoreEvent, OmsCore};
use crate::constants::*;
use crate::exchange::types::{CancelRequest, OrderUpdate};
use crate::exchange::ExchangeAdapter;
use crate::protocol::gen_msg_error;

impl<S: ClientSink> OmsCore<S> {
    /// 发起下单（orderService.py:559-580 的前半段）
    pub fn spawn_create_order(
        &self,
        conn_key: ConnKey,
        session_id: Option<String>,
        order: Order,
    ) {
        let adapter = self.adapter.clone();
        let tx = self.event_tx.clone();
        let sid = order.strategy_order_id.clone();
        let cid = order.client_order_id.clone();
        let symbol = order.symbol.clone();

        info!(
            "Connection:{:?}[SendOrder][{}]:{}",
            conn_key, sid, CREATE_ORDER
        );

        tokio::spawn(async move {
            let kind = match adapter.create_order(&order).await {
                Ok(exchange_order_id) => {
                    info!(
                        "Connection:{:?}[CreateOrderRestResponse][{}]:{}",
                        conn_key, sid, exchange_order_id
                    );
                    RestOutcomeKind::CreateOk { exchange_order_id }
                }
                Err(e) => RestOutcomeKind::CreateErr {
                    error: e.to_string(),
                },
            };
            let _ = tx.send(CoreEvent::RestResult(RestOutcome {
                conn_key,
                strategy_order_id: sid,
                session_id,
                client_order_id: cid,
                symbol,
                kind,
            }));
        });
    }

    /// 发起撤单（orderService.py:488-491 的前半段）
    pub fn spawn_cancel_order(
        &self,
        conn_key: ConnKey,
        strategy_order_id: String,
        session_id: Option<String>,
        req: CancelRequest,
        // Python 把 order_obj 一路带到回执处理里用，这里也带上
        _order_snapshot: Option<Order>,
    ) {
        let adapter = self.adapter.clone();
        let tx = self.event_tx.clone();
        let cid = req.client_order_id.clone();
        let symbol = req.symbol.clone();

        info!(
            "Connection:{:?}[SendOrder][{}]:{}",
            conn_key, strategy_order_id, CANCEL_ORDER
        );

        tokio::spawn(async move {
            let outcome = adapter.cancel_order(&req).await;
            info!(
                "Connection:{:?}[CancelOrderRestResponse][{}]:code={} msg={}",
                conn_key, strategy_order_id, outcome.code, outcome.msg
            );
            let _ = tx.send(CoreEvent::RestResult(RestOutcome {
                conn_key,
                strategy_order_id,
                session_id,
                client_order_id: cid,
                symbol,
                kind: RestOutcomeKind::Cancel { outcome },
            }));
        });
    }

    /// 发起查单（orderService.py:234-242 的 update_order_info）
    ///
    /// Python 把查回来的 dict 塞进 msg_queue，交由 thr_exchange_wss_handler
    /// 处理；这里等价地回灌 RestResult::OrderInfo。
    pub fn spawn_update_order_info(
        &self,
        conn_key: ConnKey,
        strategy_order_id: String,
        exchange_order_id: String,
        symbol: String,
    ) {
        let adapter = self.adapter.clone();
        let tx = self.event_tx.clone();

        tokio::spawn(async move {
            info!(
                "connection {:?} fetching info of {}",
                conn_key, exchange_order_id
            );
            if let Some(u) = adapter.get_order_info(&exchange_order_id, &symbol).await {
                info!(
                    "connection {:?} get info of {}: {:?}",
                    conn_key, exchange_order_id, u
                );
                let _ = tx.send(CoreEvent::RestResult(RestOutcome {
                    conn_key,
                    strategy_order_id,
                    session_id: None,
                    client_order_id: u.client_order_id.clone(),
                    symbol,
                    kind: RestOutcomeKind::OrderInfo(Box::new(u)),
                }));
            }
        });
    }

    /// REST 回执的统一入口
    pub fn on_rest_outcome(&mut self, o: RestOutcome) {
        match o.kind {
            RestOutcomeKind::CreateOk { exchange_order_id } => {
                self.on_create_ok(o.conn_key, o.strategy_order_id, o.client_order_id, exchange_order_id)
            }
            RestOutcomeKind::CreateErr { error } => self.on_create_err(
                o.conn_key,
                o.strategy_order_id,
                o.session_id,
                error,
            ),
            RestOutcomeKind::Cancel { outcome } => self.on_cancel_result(
                o.conn_key,
                o.strategy_order_id,
                o.session_id,
                outcome,
            ),
            // 等价于 Python 把查单结果丢进 msg_queue
            RestOutcomeKind::OrderInfo(u) => self.on_exchange_update(*u),
        }
    }

    /// orderService.py:601-652 —— 下单成功
    fn on_create_ok(
        &mut self,
        conn_key: ConnKey,
        sid: String,
        client_order_id: String,
        exchange_order_id: String,
    ) {
        // orderService.py:601-608
        //
        // 已经有 exchange_id 说明 WS 推送先到并已处理过，此处直接丢弃返回，
        // 否则会把已经推进的状态覆盖回去。
        if let Some(known_exchange_order_id) = self
            .oid_card_pack
            .get_exchange_id(&client_order_id)
            .map(str::to_owned)
        {
            if known_exchange_order_id == exchange_order_id {
                // OKX 等交易所可能先通过私有 WS 推送 open，再返回 REST
                // 下单回执。同一组 client_order_id / exchange_order_id 只是
                // 两条通道对同一订单的确认，必须幂等合并，不能误报重复单。
                info!(
                    "Connection:{:?}[CreateOrderRestResponse][{}]: duplicate acknowledgement ignored, client_order_id {} exchange_order_id {}",
                    conn_key, sid, client_order_id, exchange_order_id
                );
            } else {
                // 同一个 client_order_id 对应不同的交易所订单号才是真异常。
                error!(
                    "Connection:{:?}[CreateOrderRestResponse][{}]:{}, client_order_id {} known_exchange_order_id {} response_exchange_order_id {}",
                    conn_key,
                    sid,
                    ERR_ORDER_CLIENT_ID_DUP,
                    client_order_id,
                    known_exchange_order_id,
                    exchange_order_id
                );
            }
            return;
        }

        self.oid_card_pack
            .set_exchange_id(&client_order_id, &exchange_order_id);
        self.exchange_to_client_order_id
            .insert(exchange_order_id.clone(), client_order_id);

        // orderService.py:613 —— 从 intended 取出（可能已被 WS 推送取走）
        let pool = self.pool_mut(&conn_key);
        let Some(mut order) = pool.strategy_intended_orders.remove(&sid) else {
            // WS 推送已经先处理过这张单，此处无事可做
            info!(
                "Connection:{:?}[CreateOrderRestResponse][{}]: order already moved by ws push",
                conn_key, sid
            );
            return;
        };

        // orderService.py:636-637
        if order.exchange_order_id.is_empty() {
            order.exchange_order_id = exchange_order_id.clone();
        }

        // orderService.py:638-649
        let msg = update_msg_from_order(&sid, &order, None);
        match order.state.as_str() {
            STATE_OPEN => {
                // to_be_cancelled 在 Python 中恒为 false（死分支），此处同样不触发
                pool.exchange_open_orders
                    .insert(exchange_order_id, order);
            }
            STATE_CLOSED => {
                pool.exchange_closed_orders
                    .insert(exchange_order_id, order);
            }
            other => {
                error!("order state Error: {}", other);
            }
        }

        self.send_to_client(&conn_key, &msg);
    }

    /// orderService.py:583-600 —— 下单失败
    ///
    /// 关键行为：先发 error，再把订单标为 internal_closed 并补发一条
    /// order_update，共两条消息。
    fn on_create_err(
        &mut self,
        conn_key: ConnKey,
        sid: String,
        session_id: Option<String>,
        error: String,
    ) {
        let err_text = format!("{} {}", ERR_ORDER_PLACE_FAILED, error);
        let error_msg = gen_msg_error(
            CREATE_ORDER,
            Some(&sid),
            session_id.as_deref(),
            &err_text,
        );
        error!(
            "Connection:{:?}[CreateOrderRestResponse][{}]:{} {}",
            conn_key, sid, ERR_ORDER_PLACE_FAILED, error
        );
        self.send_to_client(&conn_key, &error_msg);

        let pool = self.pool_mut(&conn_key);
        let Some(mut order) = pool.strategy_intended_orders.remove(&sid) else {
            return;
        };

        // orderService.py:595-597
        order.last_update_timestamp = now_ms_with_offset();
        order.state = STATE_INTERNAL_CLOSED.to_string();
        let msg = update_msg_from_order(&sid, &order, Some(STATE_INTERNAL_CLOSED));
        pool.internal_closed_orders.insert(sid.clone(), order);

        self.send_to_client(&conn_key, &msg);
    }

    /// orderService.py:511-558 —— 撤单回执三分支
    fn on_cancel_result(
        &mut self,
        conn_key: ConnKey,
        sid: String,
        session_id: Option<String>,
        outcome: crate::exchange::types::CancelOutcome,
    ) {
        // 取当前 order 快照用于生成 order_update
        let snapshot = self.find_order_snapshot(&conn_key, &sid);

        if outcome.is_success() {
            // orderService.py:511-522
            //
            // Python 原本要发 gen_msg_cancel，但注释掉了：那会让 client
            // 直接 close order 而丢失最终成交情况。改发 order_update。
            if let Some(o) = &snapshot {
                // 私有 WS 可能先于 REST 撤单回执把订单推进到 closed。
                // 终态已经由 on_exchange_update 推给策略，此处只把 REST
                // 回执视为幂等确认，避免再发送一条完全相同的 closed。
                if o.is_completed() {
                    info!(
                        "Connection:{:?}[CancelOrderRestResponse][{}]: terminal state {} already delivered by exchange update, duplicate acknowledgement ignored",
                        conn_key, sid, o.state
                    );
                    return;
                }
                let m = update_msg_from_order(&sid, o, None);
                self.send_to_client(&conn_key, &m);
            }
            return;
        }

        if outcome.is_retry() {
            // orderService.py:523-551
            let err_msg = match self.oid_card_pack.get_order_by_strategy_order_id(&sid) {
                None => {
                    error!(
                        "Connection:{:?} {} [{}]",
                        conn_key, ERR_ORDER_NO_STRATEGY_ID_RECORD, sid
                    );
                    ERR_ORDER_NO_STRATEGY_ID_RECORD.to_string()
                }
                Some(card) => {
                    let card_eid = card.exchange_order_id.clone();
                    let card_symbol = card.symbol.clone();

                    if let Some(o) = &snapshot {
                        let m = update_msg_from_order(&sid, o, None);
                        self.send_to_client(&conn_key, &m);

                        // orderService.py:546-550 —— 订单没完成就重新查一次
                        if !o.is_completed() {
                            info!(
                                "Connection:{:?} cancel failed, but not completed, pull from exch",
                                conn_key
                            );
                            if let Some(eid) = card_eid {
                                self.spawn_update_order_info(
                                    conn_key.clone(),
                                    sid.clone(),
                                    eid,
                                    card_symbol,
                                );
                            }
                        }
                    }
                    "cancel failed, update order ".to_string()
                }
            };
            let m = gen_msg_error(CANCEL_ORDER, Some(&sid), session_id.as_deref(), &err_msg);
            self.send_to_client(&conn_key, &m);
            return;
        }

        // orderService.py:552-558 —— 未知 code，先发 order_update 再发 error
        error!(
            "Connection:{:?}[CancelOrderRestResponse][{}]: code={} msg={}",
            conn_key, sid, outcome.code, outcome.msg
        );
        if let Some(o) = &snapshot {
            let m = update_msg_from_order(&sid, o, None);
            self.send_to_client(&conn_key, &m);
        }
        let m = gen_msg_error(
            CANCEL_ORDER,
            Some(&sid),
            session_id.as_deref(),
            "cancel failed, update order except",
        );
        self.send_to_client(&conn_key, &m);
    }

    /// 只读地找 order 快照，不改变任何 map（Python 的 order_obj 是引用）
    fn find_order_snapshot(&self, conn_key: &ConnKey, sid: &str) -> Option<Order> {
        let pool = self.orders.get(conn_key)?;
        if let Some(o) = pool.strategy_intended_orders.get(sid) {
            return Some(o.clone());
        }
        if let Some(o) = pool.internal_closed_orders.get(sid) {
            return Some(o.clone());
        }
        // 按 exchange_order_id 索引的两个 map 需要反查
        let cid = pool.strategy_to_client_order_id.get(sid)?;
        let eid = self.oid_card_pack.get_exchange_id(cid)?;
        if let Some(o) = pool.exchange_open_orders.get(eid) {
            return Some(o.clone());
        }
        pool.exchange_closed_orders.get(eid).cloned()
    }
}

/// 把 OrderUpdate 里的 executed_val 取出，缺失时回落空串。
/// 单列成函数便于 exchange_handler 复用。
pub fn executed_val_or_empty(u: &OrderUpdate) -> String {
    u.executed_val.clone().unwrap_or_default()
}
