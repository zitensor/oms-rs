//! Bybit V5 REST，对齐 exchange_adapter/bybit/client.py::RestClient

use serde_json::{json, Value};
use tracing::{error, info};

use super::sign::{gen_signature, urlencode_pairs, RECV_WINDOW};
use super::spot_margin::SpotMarginSupport;
use super::wss::format_wss_order_info;
use crate::constants::{PRODUCT_BYBIT_LINEAR, PRODUCT_BYBIT_SPOT, PRODUCT_BYBIT_SPOT_MARGIN};
use crate::core::order::{now_ms, Order};
use crate::exchange::http::client;
use crate::exchange::types::{AdapterError, CancelOutcome, OrderUpdate};

// utils.py:10-12
pub const BYBIT_API_ORDER: &str = "/v5/order/create";
pub const BYBIT_API_GET_ORDER: &str = "/v5/order/realtime";
pub const BYBIT_API_CANCEL_ORDER: &str = "/v5/order/cancel";

pub struct BybitRest {
    base_url: String,
    api_key: String,
    secret_key: String,
    /// 配置里的原始 product_type：spot / linear / margin
    product_type: String,
    /// 接口参数用的 category：margin 也要传 spot（client.py:242-244）
    product_t: String,
    unified_account: bool,
    spot_margin_support: SpotMarginSupport,
}

impl BybitRest {
    pub fn new(
        base_url: String,
        api_key: String,
        secret_key: String,
        product_type: String,
        unified_account: bool,
    ) -> Self {
        // client.py:241-244 —— margin 在接口层面等同 spot
        let product_t = if product_type == PRODUCT_BYBIT_SPOT_MARGIN {
            PRODUCT_BYBIT_SPOT.to_string()
        } else {
            product_type.clone()
        };
        Self {
            base_url,
            api_key,
            secret_key,
            product_type,
            product_t,
            unified_account,
            spot_margin_support: SpotMarginSupport::default(),
        }
    }

    /// utils.py:156-179 的 api_key_request（POST 分支）
    async fn post(&self, path: &str, params: &Value) -> Result<Value, AdapterError> {
        let payload = params.to_string();
        let ts = now_ms().to_string();
        let sig = gen_signature(&self.api_key, &self.secret_key, &ts, &payload);

        let resp = client()
            .post(format!("{}{}", self.base_url, path))
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-SIGN", sig)
            .header("X-BAPI-SIGN-TYPE", "2")
            .header("X-BAPI-TIMESTAMP", &ts)
            .header("X-BAPI-RECV-WINDOW", RECV_WINDOW)
            .header("Content-Type", "application/json")
            .body(payload)
            .send()
            .await?;

        self.finish(resp).await
    }

    /// utils.py:156-179 的 api_key_request（GET 分支）
    ///
    /// payload 必须与 URL 上的 querystring 完全一致，否则签名不过。
    async fn get(&self, path: &str, pairs: &[(&str, String)]) -> Result<Value, AdapterError> {
        let payload = urlencode_pairs(pairs);
        let ts = now_ms().to_string();
        let sig = gen_signature(&self.api_key, &self.secret_key, &ts, &payload);

        let url = if payload.is_empty() {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}{}?{}", self.base_url, path, payload)
        };

        let resp = client()
            .get(url)
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-SIGN", sig)
            .header("X-BAPI-SIGN-TYPE", "2")
            .header("X-BAPI-TIMESTAMP", &ts)
            .header("X-BAPI-RECV-WINDOW", RECV_WINDOW)
            .header("Content-Type", "application/json")
            .send()
            .await?;

        self.finish(resp).await
    }

    /// utils.py:187-200 —— 非 200 抛 BybitException，200 返回 json。
    /// 顺带打印限流头（client.py:261-271）。
    async fn finish(&self, resp: reqwest::Response) -> Result<Value, AdapterError> {
        let status = resp.status();
        let limit = resp
            .headers()
            .get("X-Bapi-Limit-Status")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("N/A")
            .to_string();
        let body = resp.text().await?;

        if !status.is_success() {
            error!("Bybit http {} body {}", status, body);
            return Err(AdapterError::Http(format!("{}-{}", status, body)));
        }
        info!("Bybit API rate limit remaining: {}", limit);
        serde_json::from_str(&body).map_err(|e| AdapterError::Parse(format!("{}: {}", e, body)))
    }

    /// client.py:278-305
    pub async fn place_order(&self, o: &Order) -> Result<String, AdapterError> {
        let margin_enabled = if self.product_type == PRODUCT_BYBIT_SPOT_MARGIN {
            self.spot_margin_support
                .supported(&self.base_url, &o.symbol, self.unified_account)
                .await?
        } else {
            false
        };
        let params = self.build_order_params(o, margin_enabled);
        if self.product_type == PRODUCT_BYBIT_SPOT_MARGIN {
            info!(symbol = %o.symbol, client_order_id = %o.client_order_id,
                is_leverage = u8::from(margin_enabled), "Bybit spot order mode selected");
        }
        let res = self.post(BYBIT_API_ORDER, &params).await?;
        // Invalidate stale capability after an explicit margin rejection; never resubmit
        // a possibly accepted/timed-out order under another mode.
        if res["retCode"].as_i64() == Some(170344) {
            self.spot_margin_support.invalidate(&o.symbol).await;
        }
        // client.py:302-305
        match res.get("result").and_then(|r| r.get("orderId")) {
            Some(Value::String(oid)) => Ok(oid.clone()),
            _ => Err(AdapterError::Exchange(res.to_string())),
        }
    }

    fn build_order_params(&self, o: &Order, margin_enabled: bool) -> Value {
        // client.py:281-288
        let side = if o.side.eq_ignore_ascii_case("SELL") {
            "Sell"
        } else {
            "Buy"
        };
        let time_in_force = match o.order_type.as_str() {
            "POST_ONLY" => "PostOnly",
            "IOC" => "IOC",
            _ => "GTC",
        };

        let mut params = json!({
            "category": self.product_type,
            "symbol": o.symbol,
            "side": side,
            "orderType": "Limit",
            "price": o.price,
            "qty": o.size,
            "timeInForce": time_in_force,
            "orderLinkId": o.client_order_id,
        });
        // client.py:295-297 —— margin 借贷单
        if self.product_type == PRODUCT_BYBIT_SPOT_MARGIN {
            params["isLeverage"] = json!(u8::from(margin_enabled));
            params["category"] = json!(PRODUCT_BYBIT_SPOT);
        }

        // CLOSE is an instruction to reduce an existing derivatives position.
        // A plain opposite-side order can otherwise be rejected at a risk limit,
        // or open a reverse position if the requested size exceeds the position.
        // Keep spot/margin and orders without CLOSE on their existing path.
        if self.product_type == PRODUCT_BYBIT_LINEAR
            && o.offset
                .as_deref()
                .is_some_and(|offset| offset.eq_ignore_ascii_case("CLOSE"))
        {
            params["reduceOnly"] = json!(true);
        }
        params
    }

    /// client.py:319-335
    pub async fn get_order_info(
        &self,
        exchange_order_id: &str,
        symbol: &str,
    ) -> Result<OrderUpdate, AdapterError> {
        let res = self
            .get(
                BYBIT_API_GET_ORDER,
                &[
                    ("category", self.product_t.clone()),
                    ("symbol", symbol.to_string()),
                    ("orderId", exchange_order_id.to_string()),
                ],
            )
            .await?;

        let list = res
            .get("result")
            .and_then(|r| r.get("list"))
            .and_then(|l| l.as_array())
            .filter(|l| !l.is_empty())
            .ok_or_else(|| AdapterError::Parse(format!("res: {}", res)))?;

        format_wss_order_info(&list[0])
            .ok_or_else(|| AdapterError::Parse(format!("cannot normalize: {}", list[0])))
    }

    /// client.py:342-370
    pub async fn cancel_by_exchange_order_id(
        &self,
        exchange_order_id: &str,
        symbol: &str,
    ) -> CancelOutcome {
        let params = json!({
            "category": self.product_t,
            "symbol": symbol,
            "orderId": exchange_order_id,
        });
        match self.post(BYBIT_API_CANCEL_ORDER, &params).await {
            Ok(res) => {
                if is_cancel_ok(&res) {
                    let cid = res
                        .get("result")
                        .and_then(|r| r.get("orderLinkId"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    CancelOutcome::success(exchange_order_id.to_string(), cid)
                } else {
                    error!("cancel problem: {}", res);
                    CancelOutcome::retry(exchange_order_id.to_string(), String::new())
                }
            }
            // Python 的 except 分支只填 msg，code 保持初始 "-1"
            Err(e) => {
                CancelOutcome::unknown(exchange_order_id.to_string(), String::new(), e.to_string())
            }
        }
    }

    /// client.py:372-401
    pub async fn cancel_by_client_order_id(
        &self,
        client_order_id: &str,
        symbol: &str,
    ) -> CancelOutcome {
        let params = json!({
            "category": self.product_t,
            "symbol": symbol,
            "orderLinkId": client_order_id,
        });
        match self.post(BYBIT_API_CANCEL_ORDER, &params).await {
            Ok(res) => {
                if is_cancel_ok(&res) {
                    let eid = res
                        .get("result")
                        .and_then(|r| r.get("orderId"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    CancelOutcome::success(eid, client_order_id.to_string())
                } else {
                    error!("cancel problem: {}", res);
                    CancelOutcome::retry(String::new(), client_order_id.to_string())
                }
            }
            Err(e) => {
                CancelOutcome::unknown(String::new(), client_order_id.to_string(), e.to_string())
            }
        }
    }
}

/// client.py:361 —— retMsg == 'OK' && retCode == 0
fn is_cancel_ok(res: &Value) -> bool {
    res.get("retMsg").and_then(|v| v.as_str()) == Some("OK")
        && res.get("retCode").and_then(|v| v.as_i64()) == Some(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rest(product: &str) -> BybitRest {
        BybitRest::new(
            "https://api.bybit.com".into(),
            "key".into(),
            "sec".into(),
            product.into(),
            true,
        )
    }

    fn order(side: &str, offset: Option<&str>) -> Order {
        Order {
            symbol: "BRUSDT".into(),
            side: side.into(),
            offset: offset.map(str::to_string),
            price: "1.21".into(),
            size: "82".into(),
            order_type: "POST_ONLY".into(),
            client_order_id: "close-test".into(),
            ..Default::default()
        }
    }

    #[test]
    fn linear_close_is_reduce_only_for_both_sides_and_all_existing_order_types() {
        for side in ["BUY", "SELL"] {
            for offset in ["CLOSE", "close", "Close"] {
                for kind in ["POST_ONLY", "IOC", "GTC"] {
                    let mut o = order(side, Some(offset));
                    o.order_type = kind.into();
                    // An explicit CLOSE must not silently become an opening order.
                    o.reduce_only = Some(false);
                    let params = rest("linear").build_order_params(&o, true);
                    assert_eq!(params["reduceOnly"], true);
                    assert_eq!(params["qty"], "82");
                    assert_eq!(params["price"], "1.21");
                    assert_eq!(params["side"], if side == "BUY" { "Buy" } else { "Sell" });
                    assert_eq!(
                        params["timeInForce"],
                        match kind {
                            "POST_ONLY" => "PostOnly",
                            "IOC" => "IOC",
                            _ => "GTC",
                        }
                    );
                }
            }
        }
    }

    #[test]
    fn linear_open_and_missing_offset_keep_the_existing_request() {
        for offset in [None, Some("OPEN"), Some("open"), Some("")] {
            let params = rest("linear").build_order_params(&order("SELL", offset), false);
            assert_eq!(
                params,
                json!({
                    "category": "linear", "symbol": "BRUSDT", "side": "Sell",
                    "orderType": "Limit", "price": "1.21", "qty": "82",
                    "timeInForce": "PostOnly", "orderLinkId": "close-test",
                })
            );
        }
    }

    #[test]
    fn spot_and_margin_close_do_not_send_derivatives_flags() {
        for product in ["spot", "margin"] {
            let mut o = order("SELL", Some("CLOSE"));
            o.reduce_only = Some(true);
            let params = rest(product).build_order_params(&o, true);
            assert!(params.get("reduceOnly").is_none());
            assert!(params.get("positionIdx").is_none());
            assert_eq!(params["category"], "spot");
            if product == "margin" {
                assert_eq!(params["isLeverage"], 1);
            } else {
                assert!(params.get("isLeverage").is_none());
            }
        }
    }

    #[tokio::test]
    async fn close_request_reaches_exchange_with_reduce_only_and_open_is_unchanged() {
        use axum::{routing::post, Json, Router};
        use std::sync::{Arc, Mutex};

        let received = Arc::new(Mutex::new(Vec::new()));
        let captured = received.clone();
        let app = Router::new().route(
            BYBIT_API_ORDER,
            post(move |Json(body): Json<Value>| {
                let captured = captured.clone();
                async move {
                    captured.lock().unwrap().push(body.clone());
                    // Model the observed risk-tier rejection at the HTTP boundary.
                    if body["side"] == "Buy" && body["reduceOnly"] != true {
                        Json(json!({"retCode":110090,"retMsg":"only reduce-only orders allowed","result":{}}))
                    } else {
                        Json(json!({"retCode":0,"retMsg":"OK","result":{"orderId":"accepted-order"}}))
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = BybitRest::new(
            url,
            "test-key".into(),
            "test-secret".into(),
            "linear".into(),
            true,
        );
        assert_eq!(
            client
                .place_order(&order("BUY", Some("CLOSE")))
                .await
                .unwrap(),
            "accepted-order",
        );
        assert_eq!(
            client
                .place_order(&order("SELL", Some("OPEN")))
                .await
                .unwrap(),
            "accepted-order",
        );
        let bodies = received.lock().unwrap();
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[0]["reduceOnly"], true);
        assert!(bodies[1].get("reduceOnly").is_none());
        server.abort();
    }

    #[test]
    fn margin_maps_category_to_spot() {
        assert_eq!(rest("margin").product_t, "spot");
        assert_eq!(rest("spot").product_t, "spot");
        assert_eq!(rest("linear").product_t, "linear");
    }

    #[test]
    fn cancel_ok_detection() {
        assert!(is_cancel_ok(&json!({"retMsg":"OK","retCode":0})));
        assert!(!is_cancel_ok(&json!({"retMsg":"OK","retCode":10001})));
        assert!(!is_cancel_ok(&json!({"retMsg":"fail","retCode":0})));
        assert!(!is_cancel_ok(&json!({})));
        // retCode 是字符串时不应误判为成功
        assert!(!is_cancel_ok(&json!({"retMsg":"OK","retCode":"0"})));
    }
    #[tokio::test]
    async fn spot_mode_is_selected_before_exactly_one_order_submission() {
        use axum::{
            extract::Query,
            routing::{get, post},
            Json, Router,
        };
        use std::{
            collections::HashMap,
            sync::{
                atomic::{AtomicUsize, Ordering},
                Arc, Mutex,
            },
        };
        for (product, flag, leverage) in [
            ("margin", "utaOnly", Some(1)),
            ("margin", "none", Some(0)),
            ("spot", "utaOnly", None),
        ] {
            let received = Arc::new(Mutex::new(Vec::new()));
            let captured = received.clone();
            let gets = Arc::new(AtomicUsize::new(0));
            let get_count = gets.clone();
            let app = Router::new()
                .route("/v5/market/instruments-info", get(move |Query(query): Query<HashMap<String,String>>| {
                    get_count.fetch_add(1,Ordering::SeqCst);
                    async move {
                        assert_eq!(query["category"], "spot");
                        assert_eq!(query["symbol"], "BRUSDT");
                        Json(json!({"retCode":0,"result":{"category":"spot","list":[{"symbol":"BRUSDT","marginTrading":flag}]}}))
                    }
                }))
                .route(BYBIT_API_ORDER, post(move |Json(body): Json<Value>| {
                    captured.lock().unwrap().push(body);
                    async { Json(json!({"retCode":0,"result":{"orderId":"accepted"}})) }
                }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let client = BybitRest::new(url, "key".into(), "secret".into(), product.into(), true);
            for side in ["BUY", "SELL"] {
                assert_eq!(
                    client.place_order(&order(side, None)).await.unwrap(),
                    "accepted"
                );
            }
            let bodies = received.lock().unwrap();
            assert_eq!(bodies.len(), 2);
            for body in bodies.iter() {
                assert_eq!(body["category"], "spot");
                assert_eq!(body.get("isLeverage").and_then(Value::as_u64), leverage);
                assert_eq!(body["qty"], "82");
                assert_eq!(body["price"], "1.21");
                assert_eq!(body["orderLinkId"], "close-test");
                assert!(body.get("reduceOnly").is_none());
            }
            assert_eq!(
                gets.load(Ordering::SeqCst),
                usize::from(product == "margin")
            );
            server.abort();
        }
    }

    #[tokio::test]
    async fn unavailable_capability_blocks_submission_and_exchange_rejections_are_not_retried() {
        use axum::{
            routing::{get, post},
            Json, Router,
        };
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };
        for metadata_ok in [false, true] {
            let posts = Arc::new(AtomicUsize::new(0));
            let post_count = posts.clone();
            let gets = Arc::new(AtomicUsize::new(0));
            let get_count = gets.clone();
            let app=Router::new()
                .route("/v5/market/instruments-info",get(move || {
                    get_count.fetch_add(1,Ordering::SeqCst);
                    async move {Json(if metadata_ok {
                        json!({"retCode":0,"result":{"category":"spot","list":[{"symbol":"BRUSDT","marginTrading":"utaOnly"}]}})
                    } else { json!({"retCode":10006,"retMsg":"Too many visits"}) })}
                }))
                .route(BYBIT_API_ORDER,post(move || {
                    post_count.fetch_add(1,Ordering::SeqCst);
                    async {Json(json!({"retCode":170344,"retMsg":"Symbol is not supported on Margin Trading.","result":{}}))}
                }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let client = BybitRest::new(url, "key".into(), "secret".into(), "margin".into(), true);
            for attempt in 1..=2 {
                assert!(client.place_order(&order("BUY", None)).await.is_err());
                assert_eq!(
                    posts.load(Ordering::SeqCst),
                    if metadata_ok { attempt } else { 0 }
                );
                assert_eq!(gets.load(Ordering::SeqCst), attempt);
            }
            server.abort();
        }
    }
}
