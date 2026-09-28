//! Cached exchange capability, separate from the account's permission to borrow.
use crate::exchange::{http::client, types::AdapterError};
use dashmap::DashMap;
use serde_json::Value;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

const TTL: Duration = Duration::from_secs(30);
const INSTRUMENTS: &str = "/v5/market/instruments-info";
type Entry = Arc<Mutex<Option<(Instant, bool)>>>;

#[derive(Default)]
pub struct SpotMarginSupport {
    entries: DashMap<String, Entry>,
}

impl SpotMarginSupport {
    pub async fn supported(
        &self,
        base_url: &str,
        symbol: &str,
        unified: bool,
    ) -> Result<bool, AdapterError> {
        let entry = self.entries.entry(symbol.to_owned()).or_default().clone();
        // Coalesce concurrent lookups for the same symbol without blocking other symbols.
        let mut cached = entry.lock().await;
        if let Some((at, supported)) = *cached {
            if at.elapsed() < TTL {
                return Ok(supported);
            }
        }
        let response = client()
            .get(format!("{base_url}{INSTRUMENTS}"))
            .query(&[("category", "spot"), ("symbol", symbol)])
            .timeout(Duration::from_secs(2))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let supported = parse_support(&response, symbol, unified)?;
        *cached = Some((Instant::now(), supported));
        Ok(supported)
    }

    pub async fn invalidate(&self, symbol: &str) {
        let entry = self.entries.get(symbol).map(|entry| entry.clone());
        if let Some(entry) = entry {
            *entry.lock().await = None;
        }
    }
}

fn parse_support(response: &Value, symbol: &str, unified: bool) -> Result<bool, AdapterError> {
    if response["retCode"].as_i64() != Some(0) {
        return Err(AdapterError::Exchange(format!(
            "Bybit spot margin capability query failed: {}",
            response
        )));
    }
    let instrument = response["result"]["list"]
        .as_array()
        .filter(|_| response["result"]["category"] == "spot")
        .and_then(|items| items.iter().find(|item| item["symbol"] == symbol))
        .ok_or_else(|| {
            AdapterError::Parse(format!("Bybit spot margin capability missing for {symbol}"))
        })?;
    match instrument["marginTrading"].as_str() {
        Some("both") => Ok(true),
        Some("utaOnly") => Ok(unified),
        Some("normalSpotOnly") => Ok(!unified),
        Some("none") => Ok(false),
        _ => Err(AdapterError::Parse(format!(
            "Bybit spot margin capability unknown for {symbol}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn distinguishes_account_modes_and_rejects_unknown_metadata() {
        for (flag, uta, classic) in [
            ("both", true, true),
            ("utaOnly", true, false),
            ("normalSpotOnly", false, true),
            ("none", false, false),
        ] {
            let response = json!({"retCode":0,"result":{"category":"spot","list":[{"symbol":"CAPUSDT","marginTrading":flag}]}});
            assert_eq!(parse_support(&response, "CAPUSDT", true).unwrap(), uta);
            assert_eq!(parse_support(&response, "CAPUSDT", false).unwrap(), classic);
            assert!(parse_support(&response, "BTCUSDT", true).is_err());
        }
        for response in [
            json!({"retCode":10006}),
            json!({"retCode":0,"result":{"category":"spot","list":[]}}),
            json!({"retCode":0,"result":{"category":"spot","list":[{"symbol":"CAPUSDT","marginTrading":"future-value"}]}}),
        ] {
            assert!(parse_support(&response, "CAPUSDT", true).is_err());
        }
    }

    #[tokio::test]
    async fn coalesces_lookups_and_refreshes_expired_capabilities() {
        use axum::{routing::get, Json, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let app=Router::new().route(INSTRUMENTS,get(move || {let count=count.clone();async move {
            let n=count.fetch_add(1,Ordering::SeqCst);
            Json(json!({"retCode":0,"result":{"category":"spot","list":[{"symbol":"CAPUSDT","marginTrading":if n==0 {"none"} else {"utaOnly"}}]}}))
        }}));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let cache = SpotMarginSupport::default();
        let (a, b) = tokio::join!(
            cache.supported(&url, "CAPUSDT", true),
            cache.supported(&url, "CAPUSDT", true)
        );
        assert!(!a.unwrap());
        assert!(!b.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let entry = cache.entries.get("CAPUSDT").unwrap().clone();
        *entry.lock().await = Some((Instant::now() - TTL, false));
        assert!(cache.supported(&url, "CAPUSDT", true).await.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        cache.invalidate("CAPUSDT").await;
        assert!(cache.supported(&url, "CAPUSDT", true).await.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        server.abort();
    }
}
