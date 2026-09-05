//! KuCoin 合约面值表与持仓表。
//!
//! 对应 exchange_adapter/kucoin/common_api.py::kucoin_info_fut
//! 与 kucoin/client.py::get_all_position。

use std::collections::HashMap;

use rust_decimal::Decimal;
use serde_json::Value;
use tracing::info;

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
    ///
    /// KuCoin fut 的成交均价依赖 multiplier。这里必须 fail-fast：如果启动时
    /// 没有拿到一张完整、非空的表，继续运行会在后续查单时产生错误均价。
    pub async fn fetch(base_url: &str) -> Result<Self, String> {
        let url = format!("{}/api/v1/contracts/active", base_url);
        let resp = crate::exchange::http::client()
            .get(&url)
            .send()
            .await
            .map_err(|e| format!("cannot fetch contracts/active: {}", e))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| format!("cannot read contracts/active response: {}", e))?;
        if !status.is_success() {
            return Err(format!("contracts/active returned {}: {}", status, text));
        }

        let body: Value = serde_json::from_str(&text)
            .map_err(|e| format!("cannot parse contracts/active: {}: {}", e, text))?;
        Self::from_response(&body)
    }

    fn from_response(body: &Value) -> Result<Self, String> {
        if body.get("code").and_then(|v| v.as_str()) != Some("200000") {
            return Err(format!("contracts/active returned failure: {}", body));
        }
        let list = body
            .get("data")
            .and_then(|d| d.as_array())
            .ok_or_else(|| format!("contracts/active data is not an array: {}", body))?;
        if list.is_empty() {
            return Err("contracts/active returned an empty contract list".to_string());
        }

        let mut units = HashMap::with_capacity(list.len());
        for item in list {
            let symbol = item
                .get("symbol")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .ok_or_else(|| format!("contract is missing symbol: {}", item))?;
            let multiplier = item
                .get("multiplier")
                .and_then(json_to_decimal)
                // KuCoin inverse contracts (for example ETHUSDM) legitimately
                // use -1. Keep the sign to match the infrastructure Python OMS;
                // only zero or missing multipliers are unusable.
                .filter(|v| *v != Decimal::ZERO)
                .ok_or_else(|| format!("contract {} has invalid multiplier: {}", symbol, item))?;
            units.insert(symbol.to_string(), multiplier);
        }

        info!("Loaded {} kucoin contract units", units.len());
        Ok(Self { units })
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
    pub fn from_positions(list: &[Value]) -> Result<Self, String> {
        let mut values = HashMap::new();
        for p in list {
            let margin_mode = p
                .get("marginMode")
                .and_then(|v| v.as_str())
                .ok_or_else(|| format!("position is missing marginMode: {}", p))?;
            if margin_mode != "CROSS" {
                continue;
            }
            let symbol = p
                .get("symbol")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .ok_or_else(|| format!("cross position is missing symbol: {}", p))?;
            let mark_value = p
                .get("markValue")
                .and_then(|v| v.as_f64())
                .ok_or_else(|| format!("position {} has invalid markValue: {}", symbol, p))?;
            values.insert(symbol.to_string(), mark_value);
        }
        Ok(Self { values })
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
        let t = PositionTable::from_positions(&list).unwrap();
        assert_eq!(t.len(), 1);
        assert!((t.get("XBTUSDTM") - (-817395.35796)).abs() < 1e-6);
        // 逐仓被忽略，defaultdict 语义返回 0
        assert_eq!(t.get("ETHUSDTM"), 0.0);
        assert_eq!(t.get("NEVER_SEEN"), 0.0);
    }

    #[test]
    fn contract_units_reject_empty_or_malformed_responses() {
        let empty = serde_json::json!({"code":"200000","data":[]});
        assert!(SymbolInfo::from_response(&empty).is_err());

        let missing = serde_json::json!({
            "code":"200000",
            "data":[{"symbol":"XBTUSDTM"}]
        });
        assert!(SymbolInfo::from_response(&missing).is_err());

        let zero = serde_json::json!({
            "code":"200000",
            "data":[{"symbol":"XBTUSDTM","multiplier":0}]
        });
        assert!(SymbolInfo::from_response(&zero).is_err());

        let failure = serde_json::json!({"code":"400100","msg":"bad request"});
        assert!(SymbolInfo::from_response(&failure).is_err());
    }

    #[test]
    fn contract_units_parse_complete_response() {
        let body = serde_json::json!({
            "code":"200000",
            "data":[
                {"symbol":"XBTUSDTM","multiplier":0.001},
                {"symbol":"ETHUSDTM","multiplier":"0.01"},
                {"symbol":"ETHUSDM","multiplier":-1}
            ]
        });
        let info = SymbolInfo::from_response(&body).unwrap();
        assert_eq!(info.len(), 3);
        assert_eq!(info.unit("XBTUSDTM").unwrap().to_string(), "0.001");
        assert_eq!(info.unit("ETHUSDTM").unwrap().to_string(), "0.01");
        assert_eq!(info.unit("ETHUSDM").unwrap().to_string(), "-1");
    }

    #[test]
    fn position_table_rejects_malformed_cross_position() {
        let missing_mark_value = serde_json::json!([
            {"symbol":"XBTUSDTM","marginMode":"CROSS"}
        ]);
        assert!(PositionTable::from_positions(missing_mark_value.as_array().unwrap()).is_err());

        let missing_margin_mode = serde_json::json!([
            {"symbol":"XBTUSDTM","markValue":1.0}
        ]);
        assert!(PositionTable::from_positions(missing_margin_mode.as_array().unwrap()).is_err());
    }

    #[test]
    fn empty_position_list_is_valid() {
        let table = PositionTable::from_positions(&[]).unwrap();
        assert!(table.is_empty());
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
