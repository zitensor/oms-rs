//! Cross-margin routing. A route is fixed before submitting an order and retained
//! until the order is confirmed terminal, including ambiguous submissions.
use super::rest::BinanceRest;
use crate::{
    core::order::Order,
    exchange::types::{AdapterError, CancelOutcome, CancelRequest, OrderUpdate},
};
use dashmap::{mapref::entry::Entry, DashMap};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::sync::Mutex;
use tracing::info;

#[derive(Clone, Copy, Debug)]
struct Support {
    margin: bool,
    buy: bool,
    sell: bool,
}

struct OrderRoute {
    symbol: String,
    margin: bool,
    finished_at: AtomicI64,
}
impl OrderRoute {
    fn finish(&self) {
        let _ = self.finished_at.compare_exchange(
            0,
            crate::core::order::now_ms(),
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
    }
    fn retained(&self, now: i64) -> bool {
        let finished = self.finished_at.load(Ordering::Relaxed);
        finished == 0 || now - finished < 3_600_000
    }
}

type Capabilities = Option<(Instant, HashMap<String, Support>)>;
pub struct MarginRouter {
    pub margin: Arc<BinanceRest>,
    pub cash: Arc<BinanceRest>,
    support: Mutex<Capabilities>,
    // Do not expire live/uncertain routes: a changed symbol capability must never
    // send a cancellation to a different wallet. Terminal routes outlive core GC.
    clients: DashMap<String, Arc<OrderRoute>>,
    exchanges: DashMap<(String, String), Arc<OrderRoute>>,
}
impl MarginRouter {
    pub fn new(margin: Arc<BinanceRest>, cash: Arc<BinanceRest>) -> Self {
        Self {
            margin,
            cash,
            support: Mutex::new(None),
            clients: DashMap::new(),
            exchanges: DashMap::new(),
        }
    }
    pub fn prune_terminal_routes(&self) {
        let now = crate::core::order::now_ms();
        self.clients.retain(|_, route| route.retained(now));
        self.exchanges.retain(|_, route| route.retained(now));
    }

    fn rest(&self, margin: bool) -> &BinanceRest {
        if margin {
            &self.margin
        } else {
            &self.cash
        }
    }

    async fn supports(&self, symbol: &str, side: &str) -> Result<bool, AdapterError> {
        if !matches!(side, "buy" | "sell" | "BUY" | "SELL") {
            return Err(AdapterError::Parse("invalid Binance order side".into()));
        }
        let mut cached = self.support.lock().await;
        if cached
            .as_ref()
            .is_none_or(|(at, _)| at.elapsed() >= Duration::from_secs(30))
        {
            // Fetch the full list: absence in a validated list means unsupported.
            // Errors/malformed data never become a cash fallback or stale cache.
            let data = self.cash.cross_margin_pairs().await?;
            let pairs = parse_pairs(&data)?;
            *cached = Some((Instant::now(), pairs));
        }
        let pair = cached.as_ref().unwrap().1.get(symbol);
        match pair {
            Some(p) if p.margin => {
                let allowed = if side.eq_ignore_ascii_case("buy") {
                    p.buy
                } else {
                    p.sell
                };
                if !allowed {
                    return Err(AdapterError::Exchange(format!(
                        "Binance cross margin {side} disabled for {symbol}"
                    )));
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    pub async fn place_order(&self, order: &Order) -> Result<String, AdapterError> {
        let margin = self.supports(&order.symbol, &order.side).await?;
        let route = Arc::new(OrderRoute {
            symbol: order.symbol.clone(),
            margin,
            finished_at: AtomicI64::new(0),
        });
        match self.clients.entry(order.client_order_id.clone()) {
            Entry::Vacant(entry) => {
                entry.insert(route.clone());
            }
            Entry::Occupied(_) => {
                return Err(AdapterError::Exchange(
                    "Binance client order ID already submitted; reconcile before retry".into(),
                ))
            }
        }
        info!(symbol=%order.symbol, client_order_id=%order.client_order_id, mode=if margin { "cross_margin_auto_borrow" } else { "cash" }, "Binance spot order mode selected");
        // Exactly one POST. A rejection/timeout never triggers another wallet or
        // another order. The client route remains available for reconciliation.
        let result = self.rest(margin).place_order(order).await;
        if let Err(AdapterError::Exchange(message)) = &result {
            // Timeout/unknown execution status must retain its route indefinitely.
            let code = message
                .strip_prefix("code: ")
                .and_then(|s| s.split(',').next())
                .and_then(|s| s.parse::<i64>().ok());
            if code.is_some_and(|c| c < 0 && c != -1006 && c != -1007) {
                route.finish();
            }
        }
        let id = result?;
        self.exchanges
            .insert((order.symbol.clone(), id.clone()), route);
        Ok(id)
    }

    pub async fn get_order_info(
        &self,
        id: &str,
        symbol: &str,
    ) -> Result<OrderUpdate, AdapterError> {
        let route = self
            .exchanges
            .get(&(symbol.into(), id.into()))
            .map(|v| v.clone())
            .ok_or_else(|| {
                AdapterError::Parse("unknown Binance order wallet; refusing to guess route".into())
            })?;
        let update = self.rest(route.margin).get_order_info(id, symbol).await?;
        if update.state == crate::constants::STATE_CLOSED {
            route.finish();
        }
        Ok(update)
    }

    pub async fn cancel_order(&self, req: &CancelRequest) -> CancelOutcome {
        let exchange_id = req.exchange_order_id.as_deref().filter(|s| !s.is_empty());
        let route = exchange_id
            .and_then(|id| {
                self.exchanges
                    .get(&(req.symbol.clone(), id.into()))
                    .map(|v| v.clone())
            })
            .or_else(|| {
                self.clients
                    .get(&req.client_order_id)
                    .filter(|v| v.symbol == req.symbol)
                    .map(|v| v.clone())
            });
        let Some(route) = route else {
            return CancelOutcome::retry(
                exchange_id.unwrap_or_default().into(),
                req.client_order_id.clone(),
            );
        };
        let outcome = match exchange_id {
            Some(id) => {
                self.rest(route.margin)
                    .cancel_by_exchange_order_id(id, &req.symbol)
                    .await
            }
            None => {
                self.rest(route.margin)
                    .cancel_by_client_order_id(&req.client_order_id, &req.symbol)
                    .await
            }
        };
        if outcome.is_success() {
            route.finish();
        }
        outcome
    }

    /// Stream events can arrive before the HTTP response (or after its timeout).
    /// Match by our client ID and wallet, then remember the exchange ID.
    pub fn record_update(&self, update: &OrderUpdate, margin: bool) -> bool {
        // OrderUpdate has no symbol; client IDs are unique in the core order book.
        let Some(entry) = self
            .clients
            .get(&update.client_order_id)
            .filter(|v| v.margin == margin)
        else {
            return false;
        };
        if update.state == crate::constants::STATE_CLOSED {
            entry.finish();
        }
        self.exchanges.insert(
            (entry.symbol.clone(), update.exchange_order_id.clone()),
            entry.clone(),
        );
        true
    }
}

fn parse_pairs(data: &Value) -> Result<HashMap<String, Support>, AdapterError> {
    let rows = data.as_array().filter(|v| !v.is_empty()).ok_or_else(|| {
        AdapterError::Parse("Binance cross margin pairs response is not a nonempty list".into())
    })?;
    let mut result = HashMap::new();
    for row in rows {
        let symbol = row["symbol"].as_str().filter(|s| !s.is_empty());
        let flags = (
            row["isMarginTrade"].as_bool(),
            row["isBuyAllowed"].as_bool(),
            row["isSellAllowed"].as_bool(),
        );
        let (Some(symbol), (Some(margin), Some(buy), Some(sell))) = (symbol, flags) else {
            return Err(AdapterError::Parse(
                "Binance cross margin pair is missing symbol/boolean flags".into(),
            ));
        };
        if result
            .insert(symbol.to_owned(), Support { margin, buy, sell })
            .is_some()
        {
            return Err(AdapterError::Parse("duplicate Binance margin pair".into()));
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        extract::{Query, State},
        http::{Method, StatusCode, Uri},
        routing::any,
        Json, Router,
    };
    use serde_json::json;
    use std::sync::Mutex as StdMutex;
    #[derive(Clone)]
    struct Mock {
        pairs: Arc<StdMutex<Value>>,
        requests: Arc<StdMutex<Vec<(Method, String, HashMap<String, String>)>>>,
        reject: bool,
    }
    async fn handler(
        State(m): State<Mock>,
        method: Method,
        uri: Uri,
        Query(q): Query<HashMap<String, String>>,
    ) -> (StatusCode, Json<Value>) {
        m.requests
            .lock()
            .unwrap()
            .push((method.clone(), uri.path().into(), q.clone()));
        if uri.path().ends_with("allPairs") {
            return (StatusCode::OK, Json(m.pairs.lock().unwrap().clone()));
        }
        if method == Method::POST && m.reject {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"code":-2010,"msg":"insufficient balance"})),
            );
        }
        let id = if q.get("symbol").is_some_and(|s| s == "CAPUSDT") {
            "42"
        } else {
            "41"
        };
        (
            StatusCode::OK,
            Json(
                json!({"orderId":id,"clientOrderId":q.get("newClientOrderId").or(q.get("origClientOrderId")).cloned().unwrap_or("c1".into()),"origQty":"2","executedQty":"1","cummulativeQuoteQty":"123.4","status":"PARTIALLY_FILLED"}),
            ),
        )
    }
    fn pairs() -> Value {
        json!([{"symbol":"BTCUSDT","isMarginTrade":true,"isBuyAllowed":true,"isSellAllowed":true}])
    }
    async fn setup(uni: bool, reject: bool) -> (MarginRouter, Mock, tokio::task::JoinHandle<()>) {
        let mock = Mock {
            pairs: Arc::new(StdMutex::new(pairs())),
            requests: Default::default(),
            reject,
        };
        let app = Router::new()
            .fallback(any(handler))
            .with_state(mock.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let margin = Arc::new(
            BinanceRest::new(
                url.clone(),
                "key".into(),
                "secret".into(),
                "margin".into(),
                uni,
            )
            .unwrap(),
        );
        let cash = Arc::new(
            BinanceRest::new(url, "key".into(), "secret".into(), "spot".into(), false).unwrap(),
        );
        (MarginRouter::new(margin, cash), mock, handle)
    }
    fn order(symbol: &str, side: &str, id: &str) -> Order {
        Order {
            symbol: symbol.into(),
            side: side.into(),
            client_order_id: id.into(),
            size: "2".into(),
            price: "123.4".into(),
            order_type: "IOC".into(),
            ..Default::default()
        }
    }
    #[tokio::test]
    async fn routes_buy_and_sell_with_auto_borrow_and_pins_lifecycle_to_wallet() {
        for uni in [false, true] {
            for side in ["buy", "sell"] {
                let (router, mock, server) = setup(uni, false).await;
                let margin_path = if uni {
                    "/papi/v1/margin/order"
                } else {
                    "/sapi/v1/margin/order"
                };
                assert_eq!(
                    router
                        .place_order(&order("BTCUSDT", side, "c1"))
                        .await
                        .unwrap(),
                    "41"
                );
                assert_eq!(
                    router
                        .place_order(&order("CAPUSDT", side, "c2"))
                        .await
                        .unwrap(),
                    "42"
                );
                // Capability flips after submission; old orders retain their wallet.
                *mock.pairs.lock().unwrap() = json!([{"symbol":"CAPUSDT","isMarginTrade":true,"isBuyAllowed":true,"isSellAllowed":true}]);
                *router.support.lock().await = None;
                for (symbol, id, client) in [("BTCUSDT", "41", "c1"), ("CAPUSDT", "42", "c2")] {
                    assert_eq!(
                        router.get_order_info(id, symbol).await.unwrap().avg_price,
                        "123.4"
                    );
                    assert!(router
                        .cancel_order(&CancelRequest {
                            symbol: symbol.into(),
                            exchange_order_id: Some(id.into()),
                            client_order_id: client.into()
                        })
                        .await
                        .is_success());
                    assert!(router
                        .cancel_order(&CancelRequest {
                            symbol: symbol.into(),
                            exchange_order_id: None,
                            client_order_id: client.into()
                        })
                        .await
                        .is_success());
                }
                let log = mock.requests.lock().unwrap();
                assert_eq!(
                    log.iter()
                        .filter(|(_, p, _)| p.ends_with("allPairs"))
                        .count(),
                    1
                );
                for (method, path, q) in log.iter().filter(|(_, p, _)| p.ends_with("/order")) {
                    assert_eq!(
                        path,
                        if q["symbol"] == "BTCUSDT" {
                            margin_path
                        } else {
                            "/api/v3/order"
                        }
                    );
                    if *method == Method::POST && q["symbol"] == "BTCUSDT" {
                        assert_eq!(q["sideEffectType"], "MARGIN_BUY");
                        assert_eq!(q["autoRepayAtCancel"], "true");
                        assert_eq!(
                            q.get("isIsolated").map(String::as_str),
                            if uni { None } else { Some("FALSE") }
                        );
                    } else {
                        assert!(!q.contains_key("sideEffectType"));
                    }
                }
                server.abort();
            }
        }
    }
    #[tokio::test]
    async fn metadata_failure_or_disabled_side_never_submits_or_uses_stale_cache() {
        for bad in [
            json!({"code":-1003}),
            json!([]),
            json!([{"symbol":"BTCUSDT"}]),
            json!([{"symbol":"BTCUSDT","isMarginTrade":true,"isBuyAllowed":false,"isSellAllowed":true}]),
        ] {
            let (router, mock, server) = setup(true, false).await;
            assert!(router.supports("BTCUSDT", "buy").await.unwrap());
            router.support.lock().await.as_mut().unwrap().0 =
                Instant::now() - Duration::from_secs(31);
            *mock.pairs.lock().unwrap() = bad;
            assert!(router
                .place_order(&order("BTCUSDT", "buy", "c1"))
                .await
                .is_err());
            assert!(!mock
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(m, _, _)| *m == Method::POST));
            server.abort();
        }
    }
    #[tokio::test]
    async fn rejected_submission_is_not_replayed_and_stream_can_recover_route() {
        let (router, mock, server) = setup(true, true).await;
        let o = order("BTCUSDT", "buy", "c1");
        assert!(router.place_order(&o).await.is_err());
        assert!(router.place_order(&o).await.is_err());
        assert_eq!(
            mock.requests
                .lock()
                .unwrap()
                .iter()
                .filter(|(m, _, _)| *m == Method::POST)
                .count(),
            1
        );
        let u = OrderUpdate {
            client_order_id: "c1".into(),
            exchange_order_id: "41".into(),
            ..Default::default()
        };
        assert!(!router.record_update(&u, false));
        assert!(router.record_update(&u, true));
        assert!(router.get_order_info("41", "BTCUSDT").await.is_ok());
        assert!(router.get_order_info("unknown", "BTCUSDT").await.is_err());
        server.abort();
    }
    #[tokio::test]
    async fn concurrent_capability_queries_share_one_fetch() {
        let (router, mock, server) = setup(false, false).await;
        let (a, b) = tokio::join!(
            router.supports("BTCUSDT", "buy"),
            router.supports("CAPUSDT", "sell")
        );
        assert!(a.unwrap());
        assert!(!b.unwrap());
        assert_eq!(mock.requests.lock().unwrap().len(), 1);
        server.abort();
    }
    #[tokio::test]
    async fn gc_only_removes_confirmed_terminal_routes() {
        let (router, _, server) = setup(true, false).await;
        router
            .place_order(&order("BTCUSDT", "buy", "c1"))
            .await
            .unwrap();
        router
            .place_order(&order("CAPUSDT", "buy", "c2"))
            .await
            .unwrap();
        router
            .clients
            .get("c1")
            .unwrap()
            .finished_at
            .store(crate::core::order::now_ms() - 3_600_001, Ordering::Relaxed);
        router.prune_terminal_routes();
        assert!(router.get_order_info("41", "BTCUSDT").await.is_err());
        assert!(router.get_order_info("42", "CAPUSDT").await.is_ok());
        assert!(!router.clients.contains_key("c1"));
        assert!(router.clients.contains_key("c2"));
        server.abort();
    }

    #[test]
    fn rejects_ambiguous_metadata() {
        assert!(parse_pairs(&json!([pairs()[0], pairs()[0]])).is_err());
        assert!(parse_pairs(&json!([{"symbol":"BTCUSDT","isMarginTrade":"true","isBuyAllowed":true,"isSellAllowed":true}])).is_err());
    }
}
