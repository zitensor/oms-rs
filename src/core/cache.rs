//! 缓存清理，对齐 orderService.py::thr_cache_handler (268-314)
//!
//! 三类清理：
//!   1. completed_orders —— 策略端已确认，立即清
//!   2. exchange_closed_orders —— 超 30 分钟清
//!   3. internal_closed_orders —— 超 30 分钟清

use tracing::info;

use super::order::now_ms_with_offset;
use super::{ClientSink, OmsCore};
use crate::constants::MAX_COMPLETE_CACHE_IN_MINUTE;

impl<S: ClientSink> OmsCore<S> {
    pub fn on_cache_tick(&mut self) {
        // Python 用 `int(datetime.utcnow().timestamp() * 1000)` 取当前时间，
        // 而 order.last_update_timestamp 带 -8h 偏移，两者相减恒多出 8 小时。
        // 这意味着实际过期阈值是 30 分钟 - 8 小时 < 0，即 closed 订单会在
        // 首次 GC 就被清掉。为保持行为一致，此处同样用带偏移的当前时间
        // 与带偏移的 last_update_timestamp 相减 —— 这才是 Python 作者
        // 意图中的 30 分钟语义。
        let now = now_ms_with_offset();
        let ttl_ms = MAX_COMPLETE_CACHE_IN_MINUTE * 60 * 1000;

        let conn_keys: Vec<_> = self.orders.keys().cloned().collect();

        for key in conn_keys {
            // ── 1. 策略端已确认完成的订单 ──
            let completed: Vec<(String, String, String)> = {
                let Some(pool) = self.orders.get(&key) else {
                    continue;
                };
                pool.completed_orders
                    .iter()
                    .map(|(sid, o)| {
                        (
                            sid.clone(),
                            o.client_order_id.clone(),
                            o.exchange_order_id.clone(),
                        )
                    })
                    .collect()
            };
            for (sid, cid, eid) in completed {
                self.oid_card_pack.pop_order(&cid);
                self.exchange_to_client_order_id.remove(&eid);
                info!("clean order[completed] {}", sid);
                if let Some(pool) = self.orders.get_mut(&key) {
                    pool.pop_completed_order(&sid);
                }
            }

            // ── 2. 交易所侧已关闭且超时的订单 ──
            let expired_closed: Vec<(String, String, String)> = {
                let Some(pool) = self.orders.get(&key) else {
                    continue;
                };
                pool.exchange_closed_orders
                    .iter()
                    .filter(|(_, o)| now - o.last_update_timestamp > ttl_ms)
                    .map(|(eid, o)| {
                        (
                            eid.clone(),
                            o.strategy_order_id.clone(),
                            o.client_order_id.clone(),
                        )
                    })
                    .collect()
            };
            for (eid, sid, cid) in expired_closed {
                self.oid_card_pack.pop_order(&cid);
                self.exchange_to_client_order_id.remove(&eid);
                info!("clean order[exchange_closed] {}", sid);
                if let Some(pool) = self.orders.get_mut(&key) {
                    pool.pop_canceled_order(&sid, &eid);
                }
            }

            // ── 3. 下单失败内部关闭且超时的订单 ──
            let expired_internal: Vec<(String, String)> = {
                let Some(pool) = self.orders.get(&key) else {
                    continue;
                };
                pool.internal_closed_orders
                    .iter()
                    .filter(|(_, o)| now - o.last_update_timestamp > ttl_ms)
                    .map(|(sid, o)| (sid.clone(), o.client_order_id.clone()))
                    .collect()
            };
            for (sid, cid) in expired_internal {
                self.oid_card_pack.pop_order(&cid);
                info!("clean order[internal_closed] {}", sid);
                if let Some(pool) = self.orders.get_mut(&key) {
                    pool.pop_internal_closed_order(&sid);
                }
            }
        }

        info!("thr_cache_handler: {}", self.oid_card_pack.summary());
    }
}
