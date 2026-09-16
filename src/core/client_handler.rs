//! 策略端请求处理，对齐 orderService.py::thr_client_handler (335-460)
//!
//! 校验顺序与错误串必须逐条照抄，策略端 broker.py 依赖它们做状态推进。

use tracing::{error, info};

use super::order::{now_us, Order};
use super::order_pool::ConnKey;
use super::{ClientSink, OmsCore};
use crate::constants::*;
use crate::exchange::types::CancelRequest;
use crate::protocol::{gen_msg_error, gen_msg_update, ClientRequest};

/// orderService.py:439-441
///
/// `client_order_id = strategy + 微秒时间戳后 12 位`
///
/// **与 Python 版的差异**：Python 用 `strategy + '_' + tail`，但 OKX 的
/// `clOrdId` 只接受字母与数字，带下划线会被 51000 "Parameter clOrdId error"
/// 整单拒掉（Python 版同样有这个缺陷，只是它的 OKX 路径没被真正跑过）。
///
/// 清洗必须放在**生成处**而不是 OKX adapter 里：client_order_id 是
/// id_card_pack 的主键，也是私有 WS 回报里 clOrdId 的反查依据。若只在下单时
/// 临时改写，交易所回报的 id 就映射不回本地订单 —— 成交回报会全部对不上号。
///
/// 注意：Bybit/KuCoin 的 ExchWorker 覆写了 `generate_client_order_id` 返回
/// `cid{ts}`，但 orderService 从不调用它，实际生效的是这里的格式。
pub fn gen_client_order_id(strategy: &str, now_micros: i64) -> String {
    let s = now_micros.to_string();
    let tail = if s.len() > 12 { &s[s.len() - 12..] } else { &s };
    let name: String = strategy.chars().filter(|c| c.is_ascii_alphanumeric()).collect();
    // OKX 上限 32 字符；时间戳尾段必须完整保留（它才是唯一性来源），
    // 故截断策略名而非结果。
    let max_name = 32usize.saturating_sub(tail.len());
    format!("{}{}", &name[..name.len().min(max_name)], tail)
}

impl<S: ClientSink> OmsCore<S> {
    pub fn handle_client_request(&mut self, conn_id: String, msg: ClientRequest) {
        let conn_key: ConnKey = Some(conn_id.clone());
        // orderService.py:339-340
        self.pool_mut(&conn_key);

        let msg_type = msg.message_type.clone();
        let data = &msg.data;
        let strategy_order_id = data.strategy_order_id.clone();
        let session_id = data.session_id_str();

        info!(
            "Connection:{}[StartProcessing][{:?}]:{}",
            conn_id, strategy_order_id, msg_type
        );

        // ── 校验 1：message_type（orderService.py:348-353）──
        if !ALL_MESSAGE_TYPE.contains(&msg_type.as_str()) {
            let m = gen_msg_error(
                &msg_type,
                strategy_order_id.as_deref(),
                session_id.as_deref(),
                ERR_UNKNOWN_MESSAGE_TYPE,
            );
            error!(
                "Connection:{}[FinishProcessing][{:?}]:UnknownMessageType-{}",
                conn_id, strategy_order_id, msg_type
            );
            self.send_to_client(&conn_key, &m);
            return;
        }

        // ── 校验 2：strategy_order_id（orderService.py:355-360）──
        let Some(sid) = data.strategy_order_id_nonempty().map(|s| s.to_string()) else {
            let m = gen_msg_error(
                &msg_type,
                strategy_order_id.as_deref(),
                session_id.as_deref(),
                ERR_WRONG_STRATEGY_ORDER_ID,
            );
            error!(
                "Connection:{}[FinishProcessing][{:?}]:WrongStrategyOrderId",
                conn_id, strategy_order_id
            );
            self.send_to_client(&conn_key, &m);
            return;
        };

        // ── 校验 3：session_id（orderService.py:362-367）──
        let Some(sess) = session_id.clone() else {
            let m = gen_msg_error(
                &msg_type,
                Some(&sid),
                None,
                ERR_WRONG_SESSION_ID,
            );
            error!(
                "Connection:{}[FinishProcessing][{}]:WrongSessionId",
                conn_id, sid
            );
            self.send_to_client(&conn_key, &m);
            return;
        };

        match msg_type.as_str() {
            CANCEL_ORDER => self.on_cancel_order(&conn_key, &sid, &sess, &msg),
            CREATE_ORDER => self.on_create_order(&conn_key, &sid, &sess, &msg),
            COMPLETED_ORDER => self.on_completed_order(&conn_key, &sid, &msg),
            _ => unreachable!("已由 ALL_MESSAGE_TYPE 校验兜住"),
        }
    }

    /// orderService.py:368-419
    fn on_cancel_order(
        &mut self,
        conn_key: &ConnKey,
        sid: &str,
        sess: &str,
        msg: &ClientRequest,
    ) {
        let pool = self.pool_mut(conn_key);
        let client_order_id = pool.strategy_to_client_order_id.get(sid).cloned();

        // orderService.py:370-391
        let Some(client_order_id) = client_order_id else {
            // create_order 尚未完成就来撤单，找不到映射
            match self.oid_card_pack.get_order_by_strategy_order_id(sid) {
                None => {
                    // orderService.py:379-387：exchange_oid 分支被 `and False` 短路，
                    // 实际总是走 OrderNotExist
                    let m = gen_msg_error(
                        CANCEL_ORDER,
                        Some(sid),
                        Some(sess),
                        ERR_ORDER_NOT_EXIST,
                    );
                    error!(
                        "Connection:{:?}[FinishProcessing][{}]: {}",
                        conn_key, sid, ERR_ORDER_NOT_EXIST
                    );
                    self.send_to_client(conn_key, &m);
                }
                Some(card) => {
                    // orderService.py:388-390：card 存在则回一条 order_update。
                    // Python 用的是 oid.order（下单时的 Order 快照），此时尚无成交，
                    // 故各成交字段为初始值。
                    let card_exch = card.exchange_order_id.clone().unwrap_or_default();
                    let card_sess = card.session_id.clone();
                    let m = gen_msg_update(
                        Some(sid),
                        &card_exch,
                        card_sess.as_deref(),
                        "0",
                        "0",
                        "0",
                        STATE_OPEN,
                        super::order::now_ms_with_offset(),
                    );
                    self.send_to_client(conn_key, &m);
                }
            }
            return;
        };

        let exchange_order_id = self
            .oid_card_pack
            .get_exchange_id(&client_order_id)
            .map(|s| s.to_string());

        // orderService.py:392-401：已经撤掉的订单不必再撤，直接回 order_update
        if let Some(eid) = &exchange_order_id {
            let pool = self.pool_mut(conn_key);
            if let Some(o) = pool.exchange_closed_orders.get(eid) {
                let m = update_msg_from_order(sid, o, None);
                info!(
                    "Connection:{:?}[FinishProcessing][{}]:OrderUpdateMsg",
                    conn_key, sid
                );
                self.send_to_client(conn_key, &m);
                return;
            }
        }

        // orderService.py:403-410：取当前 order 快照供 REST 回执时使用
        let pool = self.pool_mut(conn_key);
        let order_snapshot = match &exchange_order_id {
            Some(eid) => pool.exchange_open_orders.get(eid).cloned(),
            None => pool.strategy_intended_orders.get(sid).cloned(),
        };

        let symbol = msg
            .data
            .symbol
            .clone()
            .or_else(|| order_snapshot.as_ref().map(|o| o.symbol.clone()))
            .unwrap_or_default();

        info!(
            "Connection:{:?}[FinishProcessing][{}]:send_order",
            conn_key, sid
        );

        // orderService.py:417-419 —— ensure_future(_send_order(CANCEL))
        self.spawn_cancel_order(
            conn_key.clone(),
            sid.to_string(),
            Some(sess.to_string()),
            CancelRequest {
                client_order_id,
                symbol,
                // Python 传的是 order_obj.exchange_order_id（adapter 内部取），
                // 快照缺失时为 None，则按 client_order_id 撤
                exchange_order_id: order_snapshot
                    .as_ref()
                    .map(|o| o.exchange_order_id.clone())
                    .filter(|s| !s.is_empty()),
            },
            order_snapshot,
        );
    }

    /// orderService.py:420-451
    fn on_create_order(
        &mut self,
        conn_key: &ConnKey,
        sid: &str,
        sess: &str,
        msg: &ClientRequest,
    ) {
        let pool = self.pool_mut(conn_key);
        // orderService.py:421-426 —— 重复下单
        if pool.strategy_to_client_order_id.contains_key(sid) {
            let m = gen_msg_error(CREATE_ORDER, Some(sid), Some(sess), ERR_DUPLICATE_ORDER);
            error!(
                "Connection:{:?}[FinishProcessing][{}]:DuplicateOrder",
                conn_key, sid
            );
            self.send_to_client(conn_key, &m);
            return;
        }

        info!(
            "Connection:{:?}[FinishProcessing][{}]:send_order",
            conn_key, sid
        );

        let strategy = msg.data.strategy.clone().unwrap_or_default();
        let client_order_id = gen_client_order_id(&strategy, now_us());
        let order = Order::from_request(&msg.data, client_order_id.clone());

        // orderService.py:445-447
        let symbol = order.symbol.clone();
        let pool = self.pool_mut(conn_key);
        pool.strategy_intended_orders
            .insert(sid.to_string(), order.clone());
        pool.strategy_to_client_order_id
            .insert(sid.to_string(), client_order_id.clone());

        self.oid_card_pack.new_order(
            sid,
            &client_order_id,
            &symbol,
            conn_key.clone(),
            Some(sess.to_string()),
        );
        info!(
            "ClientOrderID {} maps StrategyOrderID {}",
            client_order_id, sid
        );

        // orderService.py:449-451
        self.spawn_create_order(conn_key.clone(), Some(sess.to_string()), order);
    }

    /// orderService.py:452-458
    ///
    /// 策略端确认订单已完成，把它移到 completed_orders 等 GC。
    fn on_completed_order(&mut self, conn_key: &ConnKey, sid: &str, msg: &ClientRequest) {
        let exchange_oid = msg.data.exchange_oid.clone().unwrap_or_default();
        let pool = self.pool_mut(conn_key);
        match pool.pop_order(Some(sid), &exchange_oid) {
            Some(o) => {
                pool.completed_orders.insert(sid.to_string(), o);
            }
            None => {
                // Python 只记 error 后 continue
                error!(
                    "Connection:{:?}[COMPLETED_ORDER][{}]:{}",
                    conn_key, sid, ERR_ORDER_NOT_EXIST
                );
            }
        }
    }
}

/// 从 Order 生成 order_update，等价 gen_msg_update(sid, order_obj)
///
/// `state_override` 对应 Python 的 order_state 参数。
pub fn update_msg_from_order(
    strategy_order_id: &str,
    o: &Order,
    state_override: Option<&str>,
) -> serde_json::Value {
    gen_msg_update(
        Some(strategy_order_id),
        &o.exchange_order_id,
        o.session_id.as_deref(),
        &o.executed_size,
        &o.executed_val,
        &o.avg_price,
        state_override.unwrap_or(&o.state),
        o.last_update_timestamp,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_order_id_keeps_last_12_digits() {
        // orderService.py 注释里的例子：1745813731288474 (16 位)
        let id = gen_client_order_id("StMakerDepth", 1745813731288474);
        assert_eq!(id, "StMakerDepth813731288474");
        // 时间戳尾段必须完整保留：它是唯一性的唯一来源
        assert!(id.ends_with("813731288474"));
    }

    #[test]
    fn client_order_id_handles_short_timestamp() {
        let id = gen_client_order_id("S", 12345);
        assert_eq!(id, "S12345");
    }

    #[test]
    fn client_order_id_with_empty_strategy() {
        let id = gen_client_order_id("", 1745813731288474);
        assert_eq!(id, "813731288474");
    }

    /// OKX 的 clOrdId 只允许字母与数字，出现下划线会被 51000
    /// "Parameter clOrdId error" 整单拒掉（实测 demo 盘下单失败）。
    #[test]
    fn client_order_id_is_alphanumeric_for_okx() {
        for strategy in ["St_Maker-Depth", "ulixes_crossex_btc", "a.b c", "策略"] {
            let id = gen_client_order_id(strategy, 1745813731288474);
            assert!(
                id.chars().all(|c| c.is_ascii_alphanumeric()),
                "{strategy:?} 生成了非字母数字的 clOrdId: {id}"
            );
            assert!(!id.is_empty());
        }
    }

    /// OKX 限制 clOrdId 最长 32 字符；超长同样报 51000。
    #[test]
    fn client_order_id_respects_okx_length_limit() {
        let id = gen_client_order_id(&"S".repeat(80), 1745813731288474);
        assert!(id.len() <= 32, "长度 {} 超过 OKX 上限", id.len());
        // 截断的是策略名，不是时间戳
        assert!(id.ends_with("813731288474"));
    }

    /// 同一策略连续下单必须拿到不同的 id，否则会被判重复委托。
    #[test]
    fn client_order_id_unique_across_timestamps() {
        let a = gen_client_order_id("ulixes_crossex_btc", 1745813731288474);
        let b = gen_client_order_id("ulixes_crossex_btc", 1745813731288475);
        assert_ne!(a, b);
    }

    #[test]
    fn update_msg_uses_order_state_by_default() {
        let o = Order {
            exchange_order_id: "e1".into(),
            session_id: Some("131317".into()),
            executed_size: "1.5".into(),
            executed_val: "300".into(),
            avg_price: "200".into(),
            state: STATE_CLOSED.into(),
            last_update_timestamp: 999,
            ..Default::default()
        };
        let m = update_msg_from_order("sid", &o, None);
        assert_eq!(m["data"]["state"], STATE_CLOSED);
        assert_eq!(m["data"]["executed_size"], "1.5");
        assert_eq!(m["data"]["last_update_time"], 999);

        let m2 = update_msg_from_order("sid", &o, Some(STATE_INTERNAL_CLOSED));
        assert_eq!(m2["data"]["state"], STATE_INTERNAL_CLOSED);
    }
}
