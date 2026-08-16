//! OrderPool，对齐 infrastructure/TradingUtils/orderPool.py::OrderPool
//!
//! 每个 client connection 一个 pool，另有一个 connection_id = None 的哨兵 pool
//! （orderService.py:147），用于承接找不到归属 connection 的交易所推送。

use std::collections::HashMap;

use super::order::Order;

/// connection_id 的 key。None 对应 Python 的 `self.orders[None]` 哨兵 pool。
pub type ConnKey = Option<String>;

#[derive(Debug, Default)]
pub struct OrderPool {
    /// strategy_order_id -> client_order_id
    pub strategy_to_client_order_id: HashMap<String, String>,
    /// key: strategy_order_id。已发给交易所但还没拿到 exchange_order_id
    pub strategy_intended_orders: HashMap<String, Order>,
    /// key: strategy_order_id。下单失败而内部关闭的订单
    pub internal_closed_orders: HashMap<String, Order>,
    /// key: exchange_order_id
    pub exchange_open_orders: HashMap<String, Order>,
    /// key: exchange_order_id
    pub exchange_closed_orders: HashMap<String, Order>,
    /// key: strategy_order_id。策略端已确认完成，等 GC
    pub completed_orders: HashMap<String, Order>,
}

impl OrderPool {
    pub fn new() -> Self {
        Self::default()
    }

    /// orderPool.py:20-31
    ///
    /// 查找顺序固定：strategy_intended -> internal_closed
    /// -> (仅当 exchange_order_id 非空) exchange_open -> exchange_closed。
    ///
    /// 注意 Python 的特殊分支：exchange_order_id 为空串时，即使前两个 map
    /// 没命中也直接返回 None，不再查后两个 map。
    pub fn pop_order(
        &mut self,
        strategy_order_id: Option<&str>,
        exchange_order_id: &str,
    ) -> Option<Order> {
        let mut found = None;
        if let Some(sid) = strategy_order_id {
            found = self.strategy_intended_orders.remove(sid);
            if found.is_none() {
                found = self.internal_closed_orders.remove(sid);
            }
        }
        if exchange_order_id.is_empty() {
            // Python: `if exchange_order_id == "": return order_obj`
            return found;
        }
        if found.is_none() {
            found = self.exchange_open_orders.remove(exchange_order_id);
        }
        if found.is_none() {
            found = self.exchange_closed_orders.remove(exchange_order_id);
        }
        found
    }

    /// orderPool.py:33-35
    pub fn pop_completed_order(&mut self, strategy_order_id: &str) {
        self.completed_orders.remove(strategy_order_id);
        self.strategy_to_client_order_id.remove(strategy_order_id);
    }

    /// orderPool.py:37-39
    ///
    /// 注意 Python 这里第二个参数名叫 client_order_id，但实际传入的是
    /// exchange_order_id（orderService.py:300），而 exchange_closed_orders
    /// 的 key 确实是 exchange_order_id，所以行为是对的。
    pub fn pop_canceled_order(&mut self, strategy_order_id: &str, exchange_order_id: &str) {
        self.exchange_closed_orders.remove(exchange_order_id);
        self.strategy_to_client_order_id.remove(strategy_order_id);
    }

    /// orderPool.py:41-43
    pub fn pop_internal_closed_order(&mut self, strategy_order_id: &str) {
        self.internal_closed_orders.remove(strategy_order_id);
        self.strategy_to_client_order_id.remove(strategy_order_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order(sid: &str) -> Order {
        Order {
            strategy_order_id: sid.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn pop_order_prefers_strategy_intended() {
        let mut p = OrderPool::new();
        p.strategy_intended_orders
            .insert("s1".into(), order("s1"));
        p.exchange_open_orders.insert("e1".into(), order("s1"));

        let got = p.pop_order(Some("s1"), "e1").unwrap();
        assert_eq!(got.strategy_order_id, "s1");
        // 只应从 strategy_intended 移除，exchange_open 保持不动
        assert!(p.strategy_intended_orders.is_empty());
        assert_eq!(p.exchange_open_orders.len(), 1);
    }

    #[test]
    fn pop_order_falls_through_to_internal_closed() {
        let mut p = OrderPool::new();
        p.internal_closed_orders.insert("s1".into(), order("s1"));
        assert!(p.pop_order(Some("s1"), "").is_some());
        assert!(p.internal_closed_orders.is_empty());
    }

    /// Python 的早退分支：exchange_order_id 为空串时不查 exchange_* map
    #[test]
    fn empty_exchange_id_short_circuits() {
        let mut p = OrderPool::new();
        p.exchange_open_orders.insert("e1".into(), order("s1"));
        assert!(p.pop_order(Some("s1"), "").is_none());
        // 未被移除
        assert_eq!(p.exchange_open_orders.len(), 1);
    }

    #[test]
    fn pop_order_finds_exchange_open_then_closed() {
        let mut p = OrderPool::new();
        p.exchange_open_orders.insert("e1".into(), order("s1"));
        assert!(p.pop_order(Some("s1"), "e1").is_some());
        assert!(p.exchange_open_orders.is_empty());

        let mut p2 = OrderPool::new();
        p2.exchange_closed_orders.insert("e2".into(), order("s2"));
        assert!(p2.pop_order(Some("s2"), "e2").is_some());
        assert!(p2.exchange_closed_orders.is_empty());
    }

    /// 交易所推送没带 client_order_id 时 strategy_order_id 为 None，
    /// 只能靠 exchange_order_id 找
    #[test]
    fn pop_order_works_without_strategy_id() {
        let mut p = OrderPool::new();
        p.exchange_open_orders.insert("e1".into(), order("s1"));
        let got = p.pop_order(None, "e1");
        assert!(got.is_some());
    }

    #[test]
    fn pop_order_returns_none_when_absent() {
        let mut p = OrderPool::new();
        assert!(p.pop_order(Some("nope"), "nope").is_none());
    }

    #[test]
    fn pop_completed_clears_both_maps() {
        let mut p = OrderPool::new();
        p.completed_orders.insert("s1".into(), order("s1"));
        p.strategy_to_client_order_id
            .insert("s1".into(), "c1".into());
        p.pop_completed_order("s1");
        assert!(p.completed_orders.is_empty());
        assert!(p.strategy_to_client_order_id.is_empty());
    }

    #[test]
    fn pop_canceled_uses_exchange_id_as_key() {
        let mut p = OrderPool::new();
        p.exchange_closed_orders.insert("e1".into(), order("s1"));
        p.strategy_to_client_order_id
            .insert("s1".into(), "c1".into());
        p.pop_canceled_order("s1", "e1");
        assert!(p.exchange_closed_orders.is_empty());
        assert!(p.strategy_to_client_order_id.is_empty());
    }

    #[test]
    fn pop_internal_closed_clears_both_maps() {
        let mut p = OrderPool::new();
        p.internal_closed_orders.insert("s1".into(), order("s1"));
        p.strategy_to_client_order_id
            .insert("s1".into(), "c1".into());
        p.pop_internal_closed_order("s1");
        assert!(p.internal_closed_orders.is_empty());
        assert!(p.strategy_to_client_order_id.is_empty());
    }
}
