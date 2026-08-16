//! OrderIdCardPack，对齐 orderService.py::OrderId / OrderIdCardPack
//!
//! 全局（跨 connection）的 client_order_id <-> strategy_order_id 双向索引。
//! 交易所推送只带 client_order_id / exchange_order_id，需要靠它反查归属。

use std::collections::HashMap;

/// orderService.py:48-61
#[derive(Debug, Clone)]
pub struct OrderIdCard {
    pub client_order_id: String,
    pub strategy_order_id: String,
    pub session_id: Option<String>,
    /// None 对应 Python 的哨兵 pool key
    pub connection_id: Option<String>,
    /// 下单成功后才有；`None` 表示尚未拿到交易所回执
    pub exchange_order_id: Option<String>,
    /// 冗余保存 symbol，Python 通过 self.order.symbol 拿
    pub symbol: String,
}

#[derive(Debug, Default)]
pub struct OrderIdCardPack {
    client_order_id_map: HashMap<String, OrderIdCard>,
    strategy_order_id_map: HashMap<String, String>,
}

impl OrderIdCardPack {
    pub fn new() -> Self {
        Self::default()
    }

    /// orderService.py:77-83
    pub fn new_order(
        &mut self,
        strategy_order_id: &str,
        client_order_id: &str,
        symbol: &str,
        connection_id: Option<String>,
        session_id: Option<String>,
    ) {
        let card = OrderIdCard {
            client_order_id: client_order_id.to_string(),
            strategy_order_id: strategy_order_id.to_string(),
            session_id,
            connection_id,
            exchange_order_id: None,
            symbol: symbol.to_string(),
        };
        self.client_order_id_map
            .insert(client_order_id.to_string(), card);
        self.strategy_order_id_map
            .insert(strategy_order_id.to_string(), client_order_id.to_string());
    }

    /// orderService.py:85-91
    ///
    /// client_order_id 为空串时直接返回 None（Python 有显式早退）。
    pub fn pop_order(&mut self, client_order_id: &str) -> Option<OrderIdCard> {
        if client_order_id.is_empty() {
            return None;
        }
        let card = self.client_order_id_map.remove(client_order_id)?;
        self.strategy_order_id_map.remove(&card.strategy_order_id);
        Some(card)
    }

    /// orderService.py:93-94
    pub fn get_by_client_order_id(&self, client_order_id: &str) -> Option<&OrderIdCard> {
        self.client_order_id_map.get(client_order_id)
    }

    /// orderService.py:103-107
    pub fn get_order_by_strategy_order_id(&self, strategy_order_id: &str) -> Option<&OrderIdCard> {
        let cid = self.strategy_order_id_map.get(strategy_order_id)?;
        self.client_order_id_map.get(cid)
    }

    /// orderService.py:97-101
    pub fn get_symbol_by_strategy_order_id(&self, strategy_order_id: &str) -> Option<&str> {
        self.get_order_by_strategy_order_id(strategy_order_id)
            .map(|c| c.symbol.as_str())
    }

    /// orderService.py:115-121
    ///
    /// 不是每个 OrderIdCard 都有 exchange_order_id：card 从下单前就存在，
    /// exchange_order_id 要等交易所回执。
    pub fn has_exchange_id(&self, client_order_id: &str) -> bool {
        self.client_order_id_map
            .get(client_order_id)
            .map(|c| c.exchange_order_id.is_some())
            .unwrap_or(false)
    }

    /// orderService.py:126-130
    pub fn get_exchange_id(&self, client_order_id: &str) -> Option<&str> {
        self.client_order_id_map
            .get(client_order_id)?
            .exchange_order_id
            .as_deref()
    }

    /// orderService.py:132-134
    pub fn set_exchange_id(&mut self, client_order_id: &str, exchange_order_id: &str) {
        if let Some(card) = self.client_order_id_map.get_mut(client_order_id) {
            card.exchange_order_id = Some(exchange_order_id.to_string());
        }
    }

    /// orderService.py:136-138 的 __str__，日志里用
    pub fn summary(&self) -> String {
        format!("OrderQuantity: {}", self.client_order_id_map.len())
    }

    pub fn len(&self) -> usize {
        self.client_order_id_map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.client_order_id_map.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pack_with_one() -> OrderIdCardPack {
        let mut p = OrderIdCardPack::new();
        p.new_order(
            "sid-1",
            "Strat_813731288474",
            "BTCUSDT",
            Some("7".to_string()),
            Some("131317".to_string()),
        );
        p
    }

    #[test]
    fn bidirectional_lookup() {
        let p = pack_with_one();
        let by_cid = p.get_by_client_order_id("Strat_813731288474").unwrap();
        assert_eq!(by_cid.strategy_order_id, "sid-1");
        assert_eq!(by_cid.connection_id.as_deref(), Some("7"));

        let by_sid = p.get_order_by_strategy_order_id("sid-1").unwrap();
        assert_eq!(by_sid.client_order_id, "Strat_813731288474");
        assert_eq!(p.get_symbol_by_strategy_order_id("sid-1"), Some("BTCUSDT"));
    }

    #[test]
    fn exchange_id_absent_until_set() {
        let mut p = pack_with_one();
        assert!(!p.has_exchange_id("Strat_813731288474"));
        assert!(p.get_exchange_id("Strat_813731288474").is_none());

        p.set_exchange_id("Strat_813731288474", "1722056252911347968");
        assert!(p.has_exchange_id("Strat_813731288474"));
        assert_eq!(
            p.get_exchange_id("Strat_813731288474"),
            Some("1722056252911347968")
        );
    }

    #[test]
    fn has_exchange_id_false_for_unknown_cid() {
        let p = pack_with_one();
        assert!(!p.has_exchange_id("nope"));
    }

    #[test]
    fn pop_clears_both_directions() {
        let mut p = pack_with_one();
        let card = p.pop_order("Strat_813731288474").unwrap();
        assert_eq!(card.strategy_order_id, "sid-1");
        assert!(p.get_by_client_order_id("Strat_813731288474").is_none());
        assert!(p.get_order_by_strategy_order_id("sid-1").is_none());
        assert!(p.is_empty());
    }

    /// Python 对空 client_order_id 有显式早退
    #[test]
    fn pop_empty_client_order_id_returns_none() {
        let mut p = pack_with_one();
        assert!(p.pop_order("").is_none());
        assert_eq!(p.len(), 1);
    }

    #[test]
    fn pop_unknown_is_noop() {
        let mut p = pack_with_one();
        assert!(p.pop_order("unknown").is_none());
        assert_eq!(p.len(), 1);
    }

    #[test]
    fn summary_matches_python_format() {
        let p = pack_with_one();
        assert_eq!(p.summary(), "OrderQuantity: 1");
    }
}
