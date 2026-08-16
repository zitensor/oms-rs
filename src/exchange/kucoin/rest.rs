//! KuCoin REST，对齐 exchange_adapter/kucoin/client.py::RestClient
//!
//! fut 与 spot 走完全不同的接口族，Python 用方法指针切换
//! （client.py:310-328），这里用 enum 分支。

use std::sync::Arc;

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tokio::sync::RwLock;
use tracing::{error, info};

use super::sign::{build_uri_path, kucoin_timestamp_ms, sign_passphrase, sign_request};
use super::symbols::{json_to_decimal, should_reduce_only, PositionTable, SymbolInfo};
use crate::constants::{STATE_CLOSED, STATE_OPEN};
use crate::core::order::Order;
use crate::exchange::http::client;
use crate::exchange::types::{AdapterError, CancelOutcome, OrderUpdate, TOPIC_CUMULATIVE};

/// client.py:376 —— 下单固定 10 倍杠杆
const DEFAULT_LEVERAGE: i64 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Market {
    Fut,
    /// 名为 spot，实际全部走 margin HF 接口（client.py:412-420）
    Spot,
}

pub struct KucoinRest {
    base_url: String,
    api_key: String,
    secret_key: String,
    pass_phrase: String,
    market: Market,
    /// client.py:308 —— .upper() 后传给交易所
    margin_mode: String,
    pub symbol_info: SymbolInfo,
    pub positions: Arc<RwLock<PositionTable>>,
}

impl KucoinRest {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        base_url: String,
        api_key: String,
        secret_key: String,
        pass_phrase: String,
        market: Market,
        margin_mode: String,
        symbol_info: SymbolInfo,
        positions: PositionTable,
    ) -> Self {
        Self {
            base_url,
            api_key,
            secret_key,
            pass_phrase,
            market,
            margin_mode: margin_mode.to_uppercase(),
            symbol_info,
            positions: Arc::new(RwLock::new(positions)),
        }
    }

    /// SDK base_request.py:53-111 的等价实现。
    ///
    /// 成功时返回 `data` 字段（code == "200000"），否则 Err。
    pub async fn request(
        &self,
        method: &str,
        uri: &str,
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> Result<Value, AdapterError> {
        let body_str = body.map(|b| b.to_string());
        let uri_path = build_uri_path(method, uri, query, body_str.as_deref());
        let ts = kucoin_timestamp_ms();
        let sig = sign_request(&self.secret_key, ts, method, &uri_path);
        let pass = sign_passphrase(&self.secret_key, &self.pass_phrase);

        // URL 必须与签名用的 uri_path 一致
        let url = format!("{}{}", self.base_url, uri_path_for_url(method, uri, query));

        let mut req = match method {
            "GET" => client().get(url),
            "DELETE" => client().delete(url),
            _ => client().post(url),
        }
        .header("KC-API-SIGN", sig)
        .header("KC-API-TIMESTAMP", ts.to_string())
        .header("KC-API-KEY", &self.api_key)
        .header("KC-API-PASSPHRASE", pass)
        .header("KC-API-KEY-VERSION", "2")
        .header("Content-Type", "application/json");

        if let Some(b) = body_str {
            req = req.body(b);
        }

        let resp = req.send().await?;
        let status = resp.status();
        let text = resp.text().await?;

        if !status.is_success() {
            return Err(AdapterError::Http(format!("{}-{}", status, text)));
        }

        let parsed: Value = serde_json::from_str(&text)
            .map_err(|e| AdapterError::Parse(format!("{}: {}", e, text)))?;

        // base_request.py:121-128
        match parsed.get("code").and_then(|v| v.as_str()) {
            Some("200000") => Ok(parsed
                .get("data")
                .cloned()
                .unwrap_or_else(|| parsed.clone())),
            _ => Err(AdapterError::Exchange(format!("{}-{}", status, text))),
        }
    }

    // ───────────────────────── 下单 ─────────────────────────

    pub async fn place_order(&self, o: &Order) -> Result<String, AdapterError> {
        match self.market {
            Market::Fut => self.place_order_fut(o).await,
            Market::Spot => self.place_order_spot(o).await,
        }
    }

    /// client.py:375-409
    async fn place_order_fut(&self, o: &Order) -> Result<String, AdapterError> {
        let side_is_sell = o.side.eq_ignore_ascii_case("SELL");
        let position_val = self.positions.read().await.get(&o.symbol);

        let mut params = json!({
            "symbol": o.symbol,
            "size": o.size,
            "price": o.price,
            "leverage": DEFAULT_LEVERAGE,
            "type": "limit",
            "marginMode": self.margin_mode,
            "postOnly": o.order_type == "POST_ONLY",
            "side": if side_is_sell { "sell" } else { "buy" },
            "clientOid": o.client_order_id,
        });
        if should_reduce_only(side_is_sell, position_val) {
            params["reduceOnly"] = json!(true);
        }

        info!(
            "create_order_reduce: {}, {}, {}, {}",
            params.get("reduceOnly").is_some(),
            o.symbol,
            position_val,
            params["side"]
        );

        let data = self.request("POST", "/api/v1/orders", &[], Some(&params)).await?;
        extract_order_id(&data)
    }

    /// client.py:435-462 —— margin HF，自动借还
    async fn place_order_spot(&self, o: &Order) -> Result<String, AdapterError> {
        let params = json!({
            "symbol": o.symbol,
            "size": o.size,
            "price": o.price,
            "type": "limit",
            "autoBorrow": true,
            "autoRepay": true,
            "postOnly": o.order_type == "POST_ONLY",
            "side": if o.side.eq_ignore_ascii_case("SELL") { "sell" } else { "buy" },
            "clientOid": o.client_order_id,
        });

        let data = self
            .request("POST", "/api/v3/hf/margin/order", &[], Some(&params))
            .await?;
        info!("[place_order_spot] {}", data);
        extract_order_id(&data)
    }

    // ───────────────────────── 查单 ─────────────────────────

    pub async fn get_order_info(
        &self,
        exchange_order_id: &str,
        symbol: &str,
    ) -> Result<OrderUpdate, AdapterError> {
        match self.market {
            Market::Fut => self.get_order_info_fut(exchange_order_id).await,
            Market::Spot => self.get_order_info_spot(exchange_order_id, symbol).await,
        }
    }

    /// client.py:520-592
    async fn get_order_info_fut(&self, exchange_order_id: &str) -> Result<OrderUpdate, AdapterError> {
        let uri = format!("/api/v1/orders/{}", exchange_order_id);
        let data = self.request("GET", &uri, &[], None).await?;

        if data.get("id").is_none() && data.get("symbol").is_none() {
            return Err(AdapterError::Parse(data.to_string()));
        }

        let symbol = data.get("symbol").and_then(|v| v.as_str()).unwrap_or("");
        let filled_size = json_to_decimal(data.get("filledSize").unwrap_or(&Value::Null))
            .unwrap_or(Decimal::ZERO);
        let filled_value = json_to_decimal(data.get("filledValue").unwrap_or(&Value::Null))
            .unwrap_or(Decimal::ZERO);
        let size = json_to_decimal(data.get("size").unwrap_or(&Value::Null)).unwrap_or(Decimal::ZERO);

        // client.py:573-579 —— avg_price 要乘 unit 折算
        let unit = self.symbol_info.unit(symbol).unwrap_or(Decimal::ONE);
        let filled_base = filled_size * unit;
        let avg_price = if filled_base.is_zero() {
            if !filled_value.is_zero() {
                error!("kucoin order info problem: {}", data);
            }
            "0".to_string()
        } else {
            format_decimal_plain(filled_value / filled_base)
        };

        Ok(OrderUpdate {
            topic: TOPIC_CUMULATIVE.to_string(),
            exchange_order_id: exchange_order_id.to_string(),
            client_order_id: data
                .get("clientOid")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            last_update_timestamp: data.get("updatedAt").and_then(|v| v.as_i64()).unwrap_or(0),
            state: convert_order_state(data.get("status").and_then(|v| v.as_str()).unwrap_or(""))
                .to_string(),
            avg_price,
            // 注意：Python 版 fut 查单不返回 size 字段
            size: None,
            unfilled_amount: format_decimal_plain(size - filled_size),
            executed_size: decimal_or_raw(data.get("filledSize")),
            executed_val: Some(decimal_or_raw(data.get("filledValue"))),
            filled_amount: None,
            filled_cash_amount: None,
        })
    }

    /// client.py:471-515 —— margin HF 查单
    async fn get_order_info_spot(
        &self,
        exchange_order_id: &str,
        symbol: &str,
    ) -> Result<OrderUpdate, AdapterError> {
        let uri = format!("/api/v3/hf/margin/orders/{}", exchange_order_id);
        let data = self
            .request("GET", &uri, &[("symbol", symbol.to_string())], None)
            .await?;

        if data.get("id").is_none() && data.get("symbol").is_none() {
            return Err(AdapterError::Parse(data.to_string()));
        }

        let deal_size =
            json_to_decimal(data.get("dealSize").unwrap_or(&Value::Null)).unwrap_or(Decimal::ZERO);
        let deal_funds =
            json_to_decimal(data.get("dealFunds").unwrap_or(&Value::Null)).unwrap_or(Decimal::ZERO);
        let size = json_to_decimal(data.get("size").unwrap_or(&Value::Null)).unwrap_or(Decimal::ZERO);

        // client.py:492-498 —— spot 不乘 unit
        let avg_price = if deal_size.is_zero() {
            if !deal_funds.is_zero() {
                error!("kucoin order info problem: {}", data);
            }
            "0".to_string()
        } else {
            format_decimal_plain(deal_funds / deal_size)
        };

        // client.py:500-502 —— 用 active 字段判状态，不走 convert_order_state
        let state = match data.get("active").and_then(|v| v.as_bool()) {
            Some(false) => STATE_CLOSED,
            _ => STATE_OPEN,
        };

        Ok(OrderUpdate {
            topic: TOPIC_CUMULATIVE.to_string(),
            exchange_order_id: exchange_order_id.to_string(),
            client_order_id: data
                .get("clientOid")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            last_update_timestamp: data
                .get("lastUpdatedAt")
                .and_then(|v| v.as_i64())
                .unwrap_or(0),
            state: state.to_string(),
            avg_price,
            size: None,
            unfilled_amount: format_decimal_plain(size - deal_size),
            executed_size: decimal_or_raw(data.get("dealSize")),
            executed_val: Some(decimal_or_raw(data.get("dealFunds"))),
            filled_amount: None,
            filled_cash_amount: None,
        })
    }

    // ───────────────────────── 撤单 ─────────────────────────

    /// client.py:597-620 / 629-657
    pub async fn cancel_by_exchange_order_id(
        &self,
        exchange_order_id: &str,
        symbol: &str,
    ) -> CancelOutcome {
        let (uri, query, ok_key) = match self.market {
            Market::Fut => (
                format!("/api/v1/orders/{}", exchange_order_id),
                vec![],
                "cancelledOrderIds",
            ),
            Market::Spot => {
                if symbol.is_empty() {
                    error!("cancel spot: symbol is required for HF margin orders");
                    return CancelOutcome {
                        exchange_order_id: exchange_order_id.to_string(),
                        client_order_id: String::new(),
                        code: "1".to_string(),
                        msg: "symbol is required".to_string(),
                    };
                }
                (
                    format!("/api/v3/hf/margin/orders/{}", exchange_order_id),
                    vec![("symbol", symbol.to_string())],
                    "orderId",
                )
            }
        };

        match self.request("DELETE", &uri, &query, None).await {
            Ok(data) if data.get(ok_key).is_some() => {
                CancelOutcome::success(exchange_order_id.to_string(), String::new())
            }
            Ok(data) => {
                error!("cancel problem: {}", data);
                CancelOutcome::retry(exchange_order_id.to_string(), String::new())
            }
            // client.py:615-619 —— 异常也置 code "1"（与 Bybit 的 "-1" 不同）
            Err(e) => CancelOutcome {
                exchange_order_id: exchange_order_id.to_string(),
                client_order_id: String::new(),
                code: "1".to_string(),
                msg: e.to_string(),
            },
        }
    }

    /// client.py:662-686 / 694-717
    pub async fn cancel_by_client_order_id(
        &self,
        client_order_id: &str,
        symbol: &str,
    ) -> CancelOutcome {
        let (uri, query) = match self.market {
            Market::Fut => (
                format!("/api/v1/orders/client-order/{}", client_order_id),
                vec![("symbol", symbol.to_string())],
            ),
            Market::Spot => (
                format!("/api/v3/hf/margin/orders/client-order/{}", client_order_id),
                vec![],
            ),
        };

        match self.request("DELETE", &uri, &query, None).await {
            Ok(data) if data.get("clientOid").is_some() => {
                CancelOutcome::success(String::new(), client_order_id.to_string())
            }
            Ok(data) => {
                error!("cancel problem: {}", data);
                CancelOutcome::retry(String::new(), client_order_id.to_string())
            }
            Err(e) => CancelOutcome {
                exchange_order_id: String::new(),
                client_order_id: client_order_id.to_string(),
                code: "1".to_string(),
                msg: e.to_string(),
            },
        }
    }

    /// client.py:352-365 —— 启动预热持仓
    pub async fn fetch_positions(&self) -> PositionTable {
        if self.market != Market::Fut {
            return PositionTable::default();
        }
        match self.request("GET", "/api/v1/positions", &[], None).await {
            Ok(Value::Array(list)) => {
                let t = PositionTable::from_positions(&list);
                info!("Loaded {} cross positions", t.len());
                t
            }
            Ok(other) => {
                tracing::warn!("Get Position: {}", other);
                PositionTable::default()
            }
            Err(e) => {
                tracing::warn!("Get Position failed: {}", e);
                PositionTable::default()
            }
        }
    }
}

/// GET/DELETE 时 URL 上的 query 也必须按 key 升序，与签名一致
fn uri_path_for_url(method: &str, uri: &str, query: &[(&str, String)]) -> String {
    build_uri_path(method, uri, query, None)
}

/// client.py:407-409 / 460-462
fn extract_order_id(data: &Value) -> Result<String, AdapterError> {
    let has_both = data.get("orderId").is_some() && data.get("clientOid").is_some();
    match (has_both, data.get("orderId").and_then(|v| v.as_str())) {
        (true, Some(oid)) => Ok(oid.to_string()),
        _ => Err(AdapterError::Exchange(data.to_string())),
    }
}

/// client.py:26-30
///
/// 文档与实际不符：WS 里会出现 match / update 这类中间状态。
pub fn convert_order_state(state: &str) -> &'static str {
    match state {
        "open" | "received" | "match" | "update" => STATE_OPEN,
        _ => STATE_CLOSED,
    }
}

/// 对齐 Python `format(float(x), 'f')` —— 定点、无科学计数法
fn format_decimal_plain(d: Decimal) -> String {
    // Python 的 format(float, 'f') 默认 6 位小数
    match d.to_f64() {
        Some(f) => format!("{:.6}", f),
        None => d.to_string(),
    }
}

/// 数值字段原样转字符串（Python 直接把 JSON 值塞进 dict）
fn decimal_or_raw(v: Option<&Value>) -> String {
    match v {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => "0".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn state_normalization_matches_python() {
        for s in ["open", "received", "match", "update"] {
            assert_eq!(convert_order_state(s), STATE_OPEN, "state {}", s);
        }
        for s in ["done", "canceled", "filled", ""] {
            assert_eq!(convert_order_state(s), STATE_CLOSED, "state {}", s);
        }
    }

    #[test]
    fn extract_order_id_requires_both_keys() {
        let ok = json!({"orderId":"217288403920707584","clientOid":"1724618794467241"});
        assert_eq!(extract_order_id(&ok).unwrap(), "217288403920707584");

        // 只有 orderId 时 Python 的 `if "orderId" in res and "clientOid" in res` 为假
        let partial = json!({"orderId":"1"});
        assert!(extract_order_id(&partial).is_err());
        assert!(extract_order_id(&json!({})).is_err());
    }

    /// Python format(float, 'f') 输出 6 位小数
    #[test]
    fn plain_format_matches_python_default() {
        assert_eq!(format_decimal_plain(Decimal::from_str("0").unwrap()), "0.000000");
        assert_eq!(format_decimal_plain(Decimal::from_str("5").unwrap()), "5.000000");
        assert_eq!(
            format_decimal_plain(Decimal::from_str("83.3979").unwrap()),
            "83.397900"
        );
    }

    /// client.py:560-563 注释里的真实返回样本
    #[test]
    fn fut_avg_price_divides_by_unit() {
        // filledValue=416.9895, filledSize=5, unit=0.001 -> 416.9895/(5*0.001)=83397.9
        let unit = Decimal::from_str("0.001").unwrap();
        let filled_value = Decimal::from_str("416.9895").unwrap();
        let filled_size = Decimal::from_str("5").unwrap();
        let avg = filled_value / (filled_size * unit);
        assert_eq!(format_decimal_plain(avg), "83397.900000");
    }

    #[test]
    fn spot_avg_price_ignores_unit() {
        // dealFunds/dealSize 直接相除
        let avg = Decimal::from_str("100").unwrap() / Decimal::from_str("0.001").unwrap();
        assert_eq!(format_decimal_plain(avg), "100000.000000");
    }

    #[test]
    fn decimal_or_raw_handles_both_json_types() {
        assert_eq!(decimal_or_raw(Some(&json!("5"))), "5");
        assert_eq!(decimal_or_raw(Some(&json!(5))), "5");
        assert_eq!(decimal_or_raw(Some(&json!(0.5))), "0.5");
        assert_eq!(decimal_or_raw(None), "0");
    }

    /// URL query 与签名 uri_path 必须一致（都按 key 升序）
    #[test]
    fn url_query_order_matches_signature() {
        let q = [("symbol", "XBTUSDTM".to_string()), ("orderId", "1".to_string())];
        let for_url = uri_path_for_url("GET", "/api/v1/orders", &q);
        let for_sign = build_uri_path("GET", "/api/v1/orders", &q, None);
        assert_eq!(for_url, for_sign);
    }
}
