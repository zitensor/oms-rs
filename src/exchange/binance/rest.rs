//! Binance REST adapter for spot, USDⓈ-M (`swap`) and COIN-M (`fut`).

use reqwest::Method;
use rust_decimal::Decimal;
use serde_json::Value;
use std::str::FromStr;
use tracing::{error, info};

use super::sign::{encode_query, sign_rest};
use crate::constants::{
    PRODUCT_BINANCE_FUT, PRODUCT_BINANCE_MARGIN, PRODUCT_BINANCE_SPOT, PRODUCT_BINANCE_SWAP,
    STATE_CLOSED, STATE_OPEN,
};
use crate::core::order::{now_ms, Order};
use crate::exchange::http::client;
use crate::exchange::types::{AdapterError, CancelOutcome, OrderUpdate};

pub const API_KEY_HEADER: &str = "X-MBX-APIKEY";

#[derive(Debug)]
pub struct BinanceRest {
    base_url: String,
    api_key: String,
    secret_key: String,
    product_type: String,
    uni_account: bool,
    order_path: &'static str,
    listen_key_path: Option<&'static str>,
}

impl BinanceRest {
    pub fn new(
        base_url: String,
        api_key: String,
        secret_key: String,
        product_type: String,
        uni_account: bool,
    ) -> Result<Self, String> {
        let (order_path, listen_key_path) = if uni_account {
            match product_type.as_str() {
                PRODUCT_BINANCE_SPOT | PRODUCT_BINANCE_MARGIN => {
                    ("/papi/v1/margin/order", Some("/papi/v1/listenKey"))
                }
                PRODUCT_BINANCE_SWAP => ("/papi/v1/um/order", Some("/papi/v1/listenKey")),
                other => {
                    return Err(format!(
                        "Binance unified account does not support product_type {}",
                        other
                    ))
                }
            }
        } else {
            match product_type.as_str() {
                // Spot userDataStream REST listenKey was retired in 2026.
                PRODUCT_BINANCE_SPOT => ("/api/v3/order", None),
                PRODUCT_BINANCE_MARGIN => ("/sapi/v1/margin/order", None),
                PRODUCT_BINANCE_SWAP => ("/fapi/v1/order", Some("/fapi/v1/listenKey")),
                PRODUCT_BINANCE_FUT => ("/dapi/v1/order", Some("/dapi/v1/listenKey")),
                other => return Err(format!("unsupported Binance product_type: {}", other)),
            }
        };

        Ok(Self {
            base_url,
            api_key,
            secret_key,
            product_type,
            uni_account,
            order_path,
            listen_key_path,
        })
    }

    pub fn product_type(&self) -> &str {
        &self.product_type
    }

    pub fn is_spot_websocket_api(&self) -> bool {
        matches!(
            self.product_type.as_str(),
            PRODUCT_BINANCE_SPOT | PRODUCT_BINANCE_MARGIN
        ) && !self.uni_account
    }

    pub fn uses_margin_token(&self) -> bool {
        self.product_type == PRODUCT_BINANCE_MARGIN && !self.uni_account
    }

    pub(crate) async fn cross_margin_pairs(&self) -> Result<Value, AdapterError> {
        let response = client()
            .get(format!("{}/sapi/v1/margin/allPairs", self.base_url))
            .header(API_KEY_HEADER, &self.api_key)
            .timeout(std::time::Duration::from_secs(2))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        Ok(response)
    }

    pub async fn margin_listen_token(&self) -> Result<(String, i64), AdapterError> {
        let data = self
            .request(
                Method::POST,
                "/sapi/v1/userListenToken",
                vec![("isIsolated".into(), "false".into())],
                true,
            )
            .await?;
        let token = data["token"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AdapterError::Parse("margin stream response missing token".into()))?;
        let expires = data["expirationTime"]
            .as_i64()
            .filter(|t| *t > now_ms() + 60_000)
            .ok_or_else(|| {
                AdapterError::Parse("margin stream response missing valid expirationTime".into())
            })?;
        Ok((token.to_owned(), expires))
    }

    pub fn order_path(&self) -> &str {
        self.order_path
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        mut params: Vec<(String, String)>,
        signed: bool,
    ) -> Result<Value, AdapterError> {
        let query = if signed {
            params.push(("timestamp".into(), now_ms().to_string()));
            let (query, signature) = sign_rest(&self.secret_key, &params);
            format!("{}&signature={}", query, signature)
        } else {
            encode_query(&params)
        };
        let url = if query.is_empty() {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}{}?{}", self.base_url, path, query)
        };

        let resp = client()
            .request(method, &url)
            .header(API_KEY_HEADER, &self.api_key)
            .send()
            .await?;
        let status = resp.status();
        let text = resp.text().await?;
        let parsed: Value = if status.is_success() && text.trim().is_empty() {
            serde_json::json!({})
        } else {
            serde_json::from_str(&text)
                .map_err(|e| AdapterError::Parse(format!("{}: {}", e, text)))?
        };
        if !status.is_success() {
            error!("binance http {} body {}", status, text);
            return Err(AdapterError::Exchange(exchange_error(&parsed)));
        }
        // Binance normally communicates business failures through non-2xx,
        // but retain the code check for proxies/test gateways returning 200.
        if parsed
            .get("code")
            .and_then(value_i64)
            .is_some_and(|c| c < 0)
        {
            return Err(AdapterError::Exchange(exchange_error(&parsed)));
        }
        Ok(parsed)
    }

    pub async fn place_order(&self, order: &Order) -> Result<String, AdapterError> {
        let params = self.build_order_params(order)?;
        info!("binance place order params: {:?}", params);
        let data = self
            .request(Method::POST, self.order_path, params, true)
            .await?;
        value_text(data.get("orderId"))
            .filter(|s| !s.is_empty() && s != "null")
            .ok_or_else(|| AdapterError::Parse(format!("no orderId in {}", data)))
    }

    pub fn build_order_params(&self, order: &Order) -> Result<Vec<(String, String)>, AdapterError> {
        let (order_type, time_in_force) = match order.order_type.as_str() {
            "GTC" => ("LIMIT", Some("GTC")),
            "IOC" => ("LIMIT", Some("IOC")),
            "MARKET" => ("MARKET", None),
            "POST_ONLY"
                if matches!(
                    self.product_type.as_str(),
                    PRODUCT_BINANCE_SPOT | PRODUCT_BINANCE_MARGIN
                ) =>
            {
                ("LIMIT_MAKER", None)
            }
            "POST_ONLY" => ("LIMIT", Some("GTX")),
            other => return Err(AdapterError::Parse(format!("UnknownOrderType {}", other))),
        };

        let mut params = vec![
            ("symbol".into(), order.symbol.clone()),
            ("side".into(), order.side.to_uppercase()),
            ("type".into(), order_type.into()),
            ("quantity".into(), order.size.clone()),
            ("newClientOrderId".into(), order.client_order_id.clone()),
        ];
        if self.product_type == PRODUCT_BINANCE_MARGIN {
            // Exchange borrows only the shortfall. No separate loan request/replay.
            params.push(("sideEffectType".into(), "MARGIN_BUY".into()));
            params.push(("autoRepayAtCancel".into(), "true".into()));
            if !self.uni_account {
                params.push(("isIsolated".into(), "FALSE".into()));
            }
        }
        if let Some(reduce_only) = order.reduce_only.filter(|_| {
            !matches!(
                self.product_type.as_str(),
                PRODUCT_BINANCE_SPOT | PRODUCT_BINANCE_MARGIN
            )
        }) {
            // Python adapter passes this through for every product.
            params.push(("reduceOnly".into(), reduce_only.to_string()));
        }
        if let Some(tif) = time_in_force {
            params.push(("timeInForce".into(), tif.into()));
        }
        if order_type != "MARKET" {
            params.push(("price".into(), order.price.clone()));
        }
        Ok(params)
    }

    pub async fn get_order_info(
        &self,
        exchange_order_id: &str,
        symbol: &str,
    ) -> Result<OrderUpdate, AdapterError> {
        let data = self
            .request(
                Method::GET,
                self.order_path,
                vec![
                    ("symbol".into(), symbol.into()),
                    ("orderId".into(), exchange_order_id.into()),
                ],
                true,
            )
            .await?;
        normalize_rest_order(&data, &self.product_type)
    }

    pub async fn cancel_by_exchange_order_id(
        &self,
        exchange_order_id: &str,
        symbol: &str,
    ) -> CancelOutcome {
        self.do_cancel(
            vec![
                ("symbol".into(), symbol.into()),
                ("orderId".into(), exchange_order_id.into()),
            ],
            exchange_order_id.to_string(),
            String::new(),
        )
        .await
    }

    pub async fn cancel_by_client_order_id(
        &self,
        client_order_id: &str,
        symbol: &str,
    ) -> CancelOutcome {
        self.do_cancel(
            vec![
                ("symbol".into(), symbol.into()),
                ("origClientOrderId".into(), client_order_id.into()),
            ],
            String::new(),
            client_order_id.to_string(),
        )
        .await
    }

    async fn do_cancel(
        &self,
        params: Vec<(String, String)>,
        exchange_order_id: String,
        client_order_id: String,
    ) -> CancelOutcome {
        match self
            .request(Method::DELETE, self.order_path, params, true)
            .await
        {
            Ok(data) => CancelOutcome::success(
                value_text(data.get("orderId")).unwrap_or(exchange_order_id),
                value_text(data.get("clientOrderId")).unwrap_or(client_order_id),
            ),
            Err(e) => {
                // Includes -2011 Unknown order. Core's retry branch sends the
                // current snapshot and performs a REST query, matching Python.
                error!("binance cancel problem: {}", e);
                CancelOutcome::retry(exchange_order_id, client_order_id)
            }
        }
    }

    /// Futures and portfolio streams still use listenKey. Current Binance API
    /// requires only X-MBX-APIKEY for these endpoints (no signature/query).
    pub async fn create_listen_key(&self) -> Result<String, AdapterError> {
        let path = self.listen_key_path.ok_or_else(|| {
            AdapterError::Parse("spot WebSocket API does not use listenKey".into())
        })?;
        let data = self.request(Method::POST, path, vec![], false).await?;
        value_text(data.get("listenKey"))
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AdapterError::Parse(format!("no listenKey in {}", data)))
    }

    pub async fn keepalive_listen_key(&self) -> Result<(), AdapterError> {
        let path = self.listen_key_path.ok_or_else(|| {
            AdapterError::Parse("spot WebSocket API does not use listenKey".into())
        })?;
        self.request(Method::PUT, path, vec![], false).await?;
        Ok(())
    }

    pub async fn close_listen_key(&self) -> Result<(), AdapterError> {
        let path = self.listen_key_path.ok_or_else(|| {
            AdapterError::Parse("spot WebSocket API does not use listenKey".into())
        })?;
        self.request(Method::DELETE, path, vec![], false).await?;
        Ok(())
    }
}

pub fn normalize_rest_order(data: &Value, product_type: &str) -> Result<OrderUpdate, AdapterError> {
    let exchange_order_id = value_text(data.get("orderId"))
        .filter(|s| !s.is_empty() && s != "null")
        .ok_or_else(|| AdapterError::Parse(format!("missing orderId in {}", data)))?;
    let executed_size = value_text(data.get("executedQty")).unwrap_or_else(|| "0".into());
    let size = value_text(data.get("origQty"))
        .ok_or_else(|| AdapterError::Parse(format!("missing origQty in {}", data)))?;
    let avg_price = average_price(data, product_type, &executed_size)?;
    let unfilled = decimal(&size)? - decimal(&executed_size)?;
    let status = data.get("status").and_then(Value::as_str).unwrap_or("");

    Ok(OrderUpdate {
        topic: crate::exchange::types::TOPIC_CUMULATIVE.into(),
        exchange_order_id,
        client_order_id: value_text(data.get("clientOrderId")).unwrap_or_default(),
        last_update_timestamp: data
            .get("updateTime")
            .and_then(value_i64)
            .or_else(|| data.get("transactTime").and_then(value_i64))
            .unwrap_or_else(now_ms),
        state: if matches!(status, "NEW" | "PARTIALLY_FILLED") {
            STATE_OPEN.into()
        } else {
            STATE_CLOSED.into()
        },
        avg_price,
        size: Some(size),
        unfilled_amount: unfilled.to_string(),
        executed_size,
        executed_val: None,
        filled_amount: None,
        filled_cash_amount: None,
    })
}

fn average_price(
    data: &Value,
    product_type: &str,
    executed_size: &str,
) -> Result<String, AdapterError> {
    let executed = decimal(executed_size)?;
    if executed <= Decimal::ZERO {
        return Ok("0".into());
    }
    if matches!(product_type, PRODUCT_BINANCE_SPOT | PRODUCT_BINANCE_MARGIN) {
        let quote =
            decimal(&value_text(data.get("cummulativeQuoteQty")).unwrap_or_else(|| "0".into()))?;
        return Ok(if quote > Decimal::ZERO {
            (quote / executed).to_string()
        } else {
            "0".into()
        });
    }
    Ok(value_text(data.get("avgPrice")).unwrap_or_else(|| "0".into()))
}

fn decimal(value: &str) -> Result<Decimal, AdapterError> {
    Decimal::from_str(value)
        .map_err(|e| AdapterError::Parse(format!("invalid decimal {:?}: {}", value, e)))
}

pub(crate) fn value_text(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Null => None,
        other => Some(other.to_string()),
    }
}

fn value_i64(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|n| i64::try_from(n).ok()))
        .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
}

fn exchange_error(data: &Value) -> String {
    let code = value_text(data.get("code")).unwrap_or_default();
    let msg = value_text(data.get("msg")).unwrap_or_else(|| data.to_string());
    format!("code: {}, msg: {}", code, msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rest(product: &str, uni: bool) -> BinanceRest {
        BinanceRest::new(
            "https://example.invalid".into(),
            "key".into(),
            "secret".into(),
            product.into(),
            uni,
        )
        .unwrap()
    }

    fn order(order_type: &str) -> Order {
        Order {
            symbol: "BTCUSDT".into(),
            side: "buy".into(),
            price: "60000.50".into(),
            size: "0.003320".into(),
            order_type: order_type.into(),
            client_order_id: "StMakerDepth813731288474".into(),
            ..Default::default()
        }
    }

    #[test]
    fn endpoints_cover_python_products() {
        assert_eq!(
            rest(PRODUCT_BINANCE_SPOT, false).order_path(),
            "/api/v3/order"
        );
        assert_eq!(
            rest(PRODUCT_BINANCE_SWAP, false).order_path(),
            "/fapi/v1/order"
        );
        assert_eq!(
            rest(PRODUCT_BINANCE_FUT, false).order_path(),
            "/dapi/v1/order"
        );
        assert_eq!(
            rest(PRODUCT_BINANCE_SPOT, true).order_path(),
            "/papi/v1/margin/order"
        );
        assert_eq!(
            rest(PRODUCT_BINANCE_SWAP, true).order_path(),
            "/papi/v1/um/order"
        );
        assert!(BinanceRest::new("u".into(), "k".into(), "s".into(), "fut".into(), true).is_err());
    }

    #[test]
    fn order_type_mapping_matches_binance_contract() {
        let spot = rest(PRODUCT_BINANCE_SPOT, false);
        let p = spot.build_order_params(&order("POST_ONLY")).unwrap();
        assert!(p.contains(&("type".into(), "LIMIT_MAKER".into())));
        assert!(!p.iter().any(|(k, _)| k == "timeInForce"));

        let swap = rest(PRODUCT_BINANCE_SWAP, false);
        let p = swap.build_order_params(&order("POST_ONLY")).unwrap();
        assert!(p.contains(&("type".into(), "LIMIT".into())));
        assert!(p.contains(&("timeInForce".into(), "GTX".into())));

        let market = spot.build_order_params(&order("MARKET")).unwrap();
        assert!(!market
            .iter()
            .any(|(k, _)| k == "price" || k == "timeInForce"));
    }

    #[test]
    fn normalizes_spot_rest_order() {
        let data: Value = serde_json::from_str(
            r#"{"symbol":"BTCUSDT","orderId":28,"clientOrderId":"cid1",
                "price":"60000.50","origQty":"0.003320","executedQty":"0.003320",
                "cummulativeQuoteQty":"199.20166000","status":"FILLED","updateTime":1720021102481}"#,
        )
        .unwrap();
        let u = normalize_rest_order(&data, PRODUCT_BINANCE_SPOT).unwrap();
        assert_eq!(u.exchange_order_id, "28");
        assert_eq!(u.state, STATE_CLOSED);
        // Python Decimal preserves the scale produced by the division.
        assert_eq!(u.avg_price, "60000.50");
        assert_eq!(u.executed_size, "0.003320");
        assert_eq!(u.unfilled_amount, "0.000000");
    }

    #[test]
    fn normalizes_futures_rest_order() {
        let data: Value = serde_json::from_str(
            r#"{"symbol":"BTCUSDT","orderId":29,"clientOrderId":"cid2",
                "origQty":"1","executedQty":"0.25","avgPrice":"60123.4",
                "status":"PARTIALLY_FILLED","updateTime":1720021102482}"#,
        )
        .unwrap();
        let u = normalize_rest_order(&data, PRODUCT_BINANCE_SWAP).unwrap();
        assert_eq!(u.state, STATE_OPEN);
        assert_eq!(u.avg_price, "60123.4");
        assert_eq!(u.unfilled_amount, "0.75");
    }

    #[test]
    fn malformed_numeric_order_is_rejected() {
        let data: Value = serde_json::from_str(
            r#"{"orderId":1,"clientOrderId":"c","origQty":"bad","executedQty":"0","status":"NEW"}"#,
        )
        .unwrap();
        assert!(normalize_rest_order(&data, PRODUCT_BINANCE_SPOT).is_err());
    }
}
