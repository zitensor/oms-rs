//! KuCoin 合约面值表与持仓表。
//!
//! 对应 exchange_adapter/kucoin/common_api.py::kucoin_info_fut
//! 与 kucoin/client.py::get_all_position。

use std::collections::HashMap;

use rust_decimal::Decimal;
use serde_json::Value;
use tracing::{info, warn};

/// client.py:286 —— reduceOnly 判定阈值
pub const RO_THRESHOLD: f64 = 2000.0;

/// symbol -> 合约乘数（multiplier / unit）。
///
/// get_order_info_fut 用它算 avg_price：
/// `avg_price = filledValue / (filledSize * unit)`（client.py:573-579）
#[derive(Debug, Default, Clone)]
pub struct SymbolInfo {
    units: HashMap<String, Decimal>,
}

impl SymbolInfo {
    /// common_api.py:23-40 —— GET /api/v1/contracts/active
    pub async fn fetch(base_url: &str) -> Self {
        let url = format!("{}/api/v1/contracts/active", base_url);
        let mut units = HashMap::new();

        match crate::exchange::http::client().get(&url).send().await {
            Ok(resp) => match resp.json::<Value>().await {
                Ok(body) => {
                    if let Some(list) = body.get("data").and_then(|d| d.as_array()) {
                        for item in list {
                            let Some(symbol) = item.get("symbol").and_then(|v| v.as_str()) else {
                                continue;
                            };
                            // multiplier 是 JSON number，转 Decimal 时经字符串以免丢精度
                            if let Some(m) = item.get("multiplier") {
                                if let Some(d) = json_to_decimal(m) {
                                    units.insert(symbol.to_string(), d);
                                }
                            }
                        }
                    }
                    info!("Loaded {} kucoin contract units", units.len());
                }
                Err(e) => warn!("Cannot parse contracts/active: {}", e),
            },
            Err(e) => warn!("Cannot fetch contracts/active: {}", e),
        }

        Self { units }
    }

    pub fn unit(&self, symbol: &str) -> Option<Decimal> {
        self.units.get(symbol).copied()
    }

    pub fn len(&self) -> usize {
        self.units.len()
    }

    pub fn is_empty(&self) -> bool {
        self.units.is_empty()
    }

    #[cfg(test)]
    pub fn from_pairs(pairs: &[(&str, &str)]) -> Self {
        use std::str::FromStr;
        Self {
            units: pairs
                .iter()
                .map(|(s, u)| (s.to_string(), Decimal::from_str(u).unwrap()))
                .collect(),
        }
    }
}

/// symbol -> markValue，决定下单是否加 reduceOnly。
///
/// 启动时用 REST 预热（client.py:352-365），随后由
/// `/contract/positionAll` 推送增量更新（client.py:266）。
#[derive(Debug, Default)]
pub struct PositionTable {
    values: HashMap<String, f64>,
}

impl PositionTable {
    /// client.py:352-365 —— 只收 marginMode == "CROSS" 的仓位
    pub fn from_positions(list: &[Value]) -> Self {
        let mut values = HashMap::new();
        for p in list {
            if p.get("marginMode").and_then(|v| v.as_str()) != Some("CROSS") {
                continue;
            }
            let Some(symbol) = p.get("symbol").and_then(|v| v.as_str()) else {
                continue;
            };
            if let Some(mv) = p.get("markValue").and_then(|v| v.as_f64()) {
                values.insert(symbol.to_string(), mv);
            }
        }
        Self { values }
    }

    /// Python 用 defaultdict(float)，未知 symbol 取 0.0
    pub fn get(&self, symbol: &str) -> f64 {
        self.values.get(symbol).copied().unwrap_or(0.0)
    }

    pub fn update(&mut self, symbol: &str, mark_value: f64) {
        self.values.insert(symbol.to_string(), mark_value);
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

/// client.py:391-398
///
/// 卖出且多头仓位超阈值 -> reduceOnly；买入且空头仓位超阈值 -> reduceOnly。
pub fn should_reduce_only(side_is_sell: bool, position_val: f64) -> bool {
    if side_is_sell {
        position_val > RO_THRESHOLD
    } else {
        position_val < -RO_THRESHOLD
    }
}

pub fn json_to_decimal(v: &Value) -> Option<Decimal> {
    use std::str::FromStr;
    match v {
        Value::String(s) => Decimal::from_str(s).ok(),
        Value::Number(n) => Decimal::from_str(&n.to_string()).ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn reduce_only_threshold_semantics() {
        // 卖出：多头仓位 > 2000 才 reduceOnly
        assert!(should_reduce_only(true, 2000.1));
        assert!(!should_reduce_only(true, 2000.0));
        assert!(!should_reduce_only(true, 0.0));
        assert!(!should_reduce_only(true, -5000.0));

        // 买入：空头仓位 < -2000 才 reduceOnly
        assert!(should_reduce_only(false, -2000.1));
        assert!(!should_reduce_only(false, -2000.0));
        assert!(!should_reduce_only(false, 0.0));
        assert!(!should_reduce_only(false, 5000.0));
    }

    /// client.py:344-350 的全仓样本
    #[test]
    fn position_table_only_takes_cross() {
        let raw = r#"[
            {"symbol":"XBTUSDTM","marginMode":"CROSS","markValue":-817395.35796},
            {"symbol":"ETHUSDTM","marginMode":"ISOLATED","markValue":123.0}
        ]"#;
        let list: Vec<Value> = serde_json::from_str(raw).unwrap();
        let t = PositionTable::from_positions(&list);
        assert_eq!(t.len(), 1);
        assert!((t.get("XBTUSDTM") - (-817395.35796)).abs() < 1e-6);
        // 逐仓被忽略，defaultdict 语义返回 0
        assert_eq!(t.get("ETHUSDTM"), 0.0);
        assert_eq!(t.get("NEVER_SEEN"), 0.0);
    }

    #[test]
    fn position_table_updates_from_push() {
        let mut t = PositionTable::default();
        assert_eq!(t.get("XBTUSDTM"), 0.0);
        t.update("XBTUSDTM", 207764.6032);
        assert!((t.get("XBTUSDTM") - 207764.6032).abs() < 1e-6);
    }

    #[test]
    fn symbol_unit_lookup() {
        let s = SymbolInfo::from_pairs(&[("XBTUSDTM", "0.001"), ("ETHUSDTM", "0.01")]);
        assert_eq!(s.unit("XBTUSDTM"), Some(Decimal::from_str("0.001").unwrap()));
        assert_eq!(s.unit("NOPE"), None);
        assert_eq!(s.len(), 2);
    }

    /// multiplier 是 JSON number，不能因 f64 中转而丢精度
    #[test]
    fn json_number_to_decimal_keeps_precision() {
        let v: Value = serde_json::from_str("0.001").unwrap();
        assert_eq!(json_to_decimal(&v), Some(Decimal::from_str("0.001").unwrap()));
        let v: Value = serde_json::from_str(r#""0.001""#).unwrap();
        assert_eq!(json_to_decimal(&v), Some(Decimal::from_str("0.001").unwrap()));
        let v: Value = serde_json::from_str("1").unwrap();
        assert_eq!(json_to_decimal(&v), Some(Decimal::from_str("1").unwrap()));
    }
}
