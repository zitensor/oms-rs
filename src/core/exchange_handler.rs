//! 交易所订单推送处理，对齐 orderService.py::thr_exchange_wss_handler (669-791)
//!
//! 这是 OMS 最微妙的一段，包含多处必须照抄的既有行为。

use std::str::FromStr;

use rust_decimal::Decimal;
use tracing::{error, info};

use super::client_handler::update_msg_from_order;
use super::order::{now_ms_with_offset, Order};
use super::order_pool::ConnKey;
use super::{ClientSink, OmsCore};
use crate::constants::*;
use crate::exchange::types::{OrderUpdate, TOPIC_ADD_ON};

impl<S: ClientSink> OmsCore<S> {
    pub fn on_exchange_update(&mut self, u: OrderUpdate) {
        info!("order manager process msg: {:?}", u);

        let exchange_order_id = u.exchange_order_id.clone();

        // orderService.py:682-683 —— 推送没带 client_order_id 时反查
        let client_order_id = if u.client_order_id.is_empty() {
            self.exchange_to_client_order_id
                .get(&exchange_order_id)
                .cloned()
                .unwrap_or_default()
        } else {
            u.client_order_id.clone()
        };

        // orderService.py:685-704 —— 定位归属 connection 与 strategy_order_id
        let mut first_time_know_exchange_id = false;
        let (conn_key, strategy_order_id): (ConnKey, Option<String>) = if client_order_id.is_empty()
        {
            // orderService.py:694-697 —— 两条路都找不到，落到哨兵 pool
            (None, None)
        } else {
            match self.oid_card_pack.get_by_client_order_id(&client_order_id) {
                None => {
                    // orderService.py:688-693 —— 非本 OMS 下的单，丢弃
                    info!(
                        "{}: client_order_id [{}], exchange_order_Id [{}], oid_card_pack:{}",
                        ERR_ORDER_NO_CLIENT_ID_RECORD,
                        client_order_id,
                        exchange_order_id,
                        self.oid_card_pack.summary()
                    );
                    return;
                }
                Some(card) => {
                    let ck = card.connection_id.clone();
                    let sid = card.strategy_order_id.clone();
                    // orderService.py:701-704 —— 首次得知 exchange_order_id
                    if card.exchange_order_id.is_none() {
                        self.oid_card_pack
                            .set_exchange_id(&client_order_id, &exchange_order_id);
                        self.exchange_to_client_order_id
                            .insert(exchange_order_id.clone(), client_order_id.clone());
                        first_time_know_exchange_id = true;
                    }
                    (ck, Some(sid))
                }
            }
        };

        // orderService.py:707 —— 把 order 从所属 map 中取出
        let pool = self.pool_mut(&conn_key);
        let existing = pool.pop_order(strategy_order_id.as_deref(), &exchange_order_id);

        let (order, push_msg) = match existing {
            // orderService.py:709-713 —— OMS 里没有这张单，用推送内容新建
            None => {
                let o = order_from_update(&u);
                (o, None)
            }
            Some(mut o) => {
                // orderService.py:715-730 计算了 update_order，但第 732 行是
                // `if True: # update_order` —— 该变量从未被使用，任何更新都会
                // 推给策略端。照抄此行为。
                apply_update(&mut o, &u);
                let msg = strategy_order_id
                    .as_deref()
                    .map(|sid| update_msg_from_order(sid, &o, None));
                (o, msg)
            }
        };

        // orderService.py:767-769 —— 有归属 connection 才推送
        if let (Some(msg), Some(_)) = (&push_msg, conn_key.as_ref()) {
            self.send_to_client(&conn_key, msg);
        }

        // orderService.py:777-787 —— 按状态归位
        let sid_for_cancel = strategy_order_id.clone();
        let pool = self.pool_mut(&conn_key);
        match order.state.as_str() {
            STATE_OPEN => {
                pool.exchange_open_orders
                    .insert(exchange_order_id.clone(), order);
                // orderService.py:779-785：to_be_cancelled 恒 false，死分支不触发
                if first_time_know_exchange_id {
                    if let Some(sid) = &sid_for_cancel {
                        tracing::debug!("{} first time know exchange id", sid);
                    }
                }
            }
            STATE_CLOSED => {
                pool.exchange_closed_orders
                    .insert(exchange_order_id, order);
            }
            other => {
                // Python 走到这里什么也不做（无 else 分支）
                tracing::debug!("order state {} not stored", other);
            }
        }
    }
}

/// orderService.py:710-713
///
/// OMS 里没有这张单时，直接用推送内容构造 Order。
/// add-on 口径要把 size 还原成 filled + unfilled。
fn order_from_update(u: &OrderUpdate) -> Order {
    let size = if u.topic == TOPIC_ADD_ON {
        let filled = dec(u.filled_amount.as_deref().unwrap_or("0"));
        let unfilled = dec(&u.unfilled_amount);
        (filled + unfilled).to_string()
    } else {
        u.size.clone().unwrap_or_default()
    };

    Order {
        exchange_order_id: u.exchange_order_id.clone(),
        client_order_id: u.client_order_id.clone(),
        size,
        unfilled_amount: u.unfilled_amount.clone(),
        executed_size: u.executed_size.clone(),
        executed_val: u.executed_val.clone().unwrap_or_else(|| "0".to_string()),
        avg_price: u.avg_price.clone(),
        state: u.state.clone(),
        last_update_timestamp: u.last_update_timestamp,
        ..Default::default()
    }
}

/// orderService.py:733-765 —— 把推送内容合并进已有 Order
fn apply_update(o: &mut Order, u: &OrderUpdate) {
    // orderService.py:733-735
    o.last_update_timestamp = now_ms_with_offset();
    o.exchange_order_id = u.exchange_order_id.clone();
    o.state = u.state.clone();

    if u.topic == TOPIC_ADD_ON {
        // orderService.py:736-747 —— 增量口径。
        // Python 注释：「这部分代码似乎从来没有被执行到」，Bybit/KuCoin 都不产生。
        let add_filled = dec(u.filled_amount.as_deref().unwrap_or("0"));
        let add_cash = dec(u.filled_cash_amount.as_deref().unwrap_or("0"));
        o.filled_amount = (dec(&o.filled_amount) + add_filled).to_string();
        o.filled_cash_amount = (dec(&o.filled_cash_amount) + add_cash).to_string();
        o.unfilled_amount = u.unfilled_amount.clone();
        o.executed_size = (dec(&o.size) - dec(&u.unfilled_amount)).to_string();
        if dec(&o.filled_amount) > Decimal::ZERO {
            let ratio = dec(&o.filled_cash_amount) / dec(&o.filled_amount);
            o.avg_price = ratio.to_string();
        }
        return;
    }

    // orderService.py:749-765 —— 累计口径

    // orderService.py:750-753：OKEX 等可能给空串
    let avg_price_str = if u.avg_price.is_empty() {
        "0".to_string()
    } else {
        u.avg_price.clone()
    };
    o.avg_price = avg_price_str.clone();
    o.filled_amount = u.executed_size.clone();

    let avg_price = dec(&avg_price_str);
    if avg_price < Decimal::ZERO {
        // orderService.py:757-760
        //
        // KuCoin 在无法折算 avg_price 时返回 -1。此时不能做乘法，
        // 直接采用交易所给的 executed_val。
        let ev = u.executed_val.clone().unwrap_or_default();
        o.filled_cash_amount = ev.clone();
        o.executed_val = ev;
    } else {
        // orderService.py:761-763
        let val = dec(&u.executed_size) * avg_price;
        let s = val.to_string();
        o.filled_cash_amount = s.clone();
        o.executed_val = s;
    }

    // orderService.py:764
    //
    // size 缺失时填 "0"，Python 源码就地留了 WARNING 注释说这不是好行为，
    // 但策略端已按此行为运行，保留。
    o.unfilled_amount = match &u.size {
        Some(size) => (dec(size) - dec(&u.executed_size)).to_string(),
        None => "0".to_string(),
    };

    o.executed_size = u.executed_size.clone();
}

/// Python 的 Decimal(str) 对空串会抛异常，这里回落 0 以免 panic
fn dec(s: &str) -> Decimal {
    if s.is_empty() {
        return Decimal::ZERO;
    }
    Decimal::from_str(s).unwrap_or_else(|_| {
        error!("cannot parse decimal from {:?}, treating as 0", s);
        Decimal::ZERO
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cumulative(state: &str, avg: &str, exec: &str, size: Option<&str>) -> OrderUpdate {
        OrderUpdate {
            topic: crate::exchange::types::TOPIC_CUMULATIVE.to_string(),
            exchange_order_id: "e1".into(),
            client_order_id: "c1".into(),
            last_update_timestamp: 1720021102481,
            state: state.into(),
            avg_price: avg.into(),
            size: size.map(|s| s.to_string()),
            unfilled_amount: "0".into(),
            executed_size: exec.into(),
            executed_val: None,
            filled_amount: None,
            filled_cash_amount: None,
        }
    }

    #[test]
    fn cumulative_computes_executed_val_from_avg_times_size() {
        let mut o = Order {
            size: "0.003320".into(),
            ..Default::default()
        };
        let u = cumulative(STATE_CLOSED, "60169", "0.003320", Some("0.003320"));
        apply_update(&mut o, &u);

        // 0.003320 * 60169 = 199.761080
        assert_eq!(o.executed_val, "199.761080");
        assert_eq!(o.filled_cash_amount, "199.761080");
        assert_eq!(o.avg_price, "60169");
        assert_eq!(o.executed_size, "0.003320");
        assert_eq!(o.state, STATE_CLOSED);
        // 0.003320 - 0.003320
        assert_eq!(o.unfilled_amount, "0.000000");
    }

    /// KuCoin 返回 avg_price = -1 时不做乘法，直接用 executed_val
    #[test]
    fn negative_avg_price_uses_executed_val_directly() {
        let mut o = Order::default();
        let mut u = cumulative(STATE_CLOSED, "-1", "5", Some("5"));
        u.executed_val = Some("416.9895".into());
        apply_update(&mut o, &u);

        assert_eq!(o.executed_val, "416.9895");
        assert_eq!(o.filled_cash_amount, "416.9895");
        // 没有被算成 5 * -1 = -5
        assert_ne!(o.executed_val, "-5");
    }

    /// orderService.py:764 —— size 缺失填 "0"
    #[test]
    fn missing_size_yields_zero_unfilled() {
        let mut o = Order::default();
        let u = cumulative(STATE_CLOSED, "100", "2", None);
        apply_update(&mut o, &u);
        assert_eq!(o.unfilled_amount, "0");
    }

    /// 空 avg_price 归零（OKEX 行为）
    #[test]
    fn empty_avg_price_becomes_zero() {
        let mut o = Order::default();
        let u = cumulative(STATE_OPEN, "", "0", Some("1"));
        apply_update(&mut o, &u);
        assert_eq!(o.avg_price, "0");
        assert_eq!(o.executed_val, "0");
    }

    /// -8h 偏移必须应用到 last_update_timestamp（Python 用本地时间重算，
    /// 而非采用推送里的 last_update_timestamp）
    #[test]
    fn timestamp_is_recomputed_with_offset() {
        let mut o = Order::default();
        let u = cumulative(STATE_OPEN, "0", "0", Some("1"));
        apply_update(&mut o, &u);
        let expected = now_ms_with_offset();
        assert!((o.last_update_timestamp - expected).abs() < 2000);
        // 不等于推送里的原始时间戳
        assert_ne!(o.last_update_timestamp, 1720021102481);
    }

    #[test]
    fn order_from_update_copies_fields() {
        let u = cumulative(STATE_OPEN, "60000", "0.5", Some("1.0"));
        let o = order_from_update(&u);
        assert_eq!(o.exchange_order_id, "e1");
        assert_eq!(o.client_order_id, "c1");
        assert_eq!(o.size, "1.0");
        assert_eq!(o.executed_size, "0.5");
        assert_eq!(o.state, STATE_OPEN);
        assert_eq!(o.last_update_timestamp, 1720021102481);
    }

    #[test]
    fn add_on_topic_reconstructs_size() {
        let mut u = cumulative(STATE_OPEN, "100", "1", None);
        u.topic = TOPIC_ADD_ON.to_string();
        u.filled_amount = Some("2".into());
        u.unfilled_amount = "3".into();
        let o = order_from_update(&u);
        // 2 + 3
        assert_eq!(o.size, "5");
    }

    #[test]
    fn dec_handles_bad_input_without_panic() {
        assert_eq!(dec(""), Decimal::ZERO);
        assert_eq!(dec("not-a-number"), Decimal::ZERO);
        assert_eq!(dec("1.5"), Decimal::from_str("1.5").unwrap());
    }
}
