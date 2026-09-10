//! Binance OMS adapter, aligned with `exchange_adapter/binance_client.py`.
//!
//! Supported products: spot, USDⓈ-M (`swap`) and COIN-M (`fut`). Optional
//! `uni_account=true` supports portfolio-margin spot and USDⓈ-M routes.

pub mod rest;
pub mod sign;
pub mod wss;

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc;
use tracing::error;

use crate::config::OmsConfig;
use crate::constants::{PRODUCT_BINANCE_FUT, PRODUCT_BINANCE_SPOT, PRODUCT_BINANCE_SWAP};
use crate::core::order::Order;
use crate::exchange::types::{AdapterError, CancelOutcome, CancelRequest, OrderUpdate};
use crate::exchange::ExchangeAdapter;

use rest::BinanceRest;
use wss::BinanceWss;

pub struct BinanceAdapter {
    rest: Arc<BinanceRest>,
    wss_url: String,
    api_key: String,
    secret_key: String,
    product_type: String,
}

impl BinanceAdapter {
    pub fn new(cfg: &OmsConfig) -> Result<Self, String> {
        let allowed = [
            PRODUCT_BINANCE_SPOT,
            PRODUCT_BINANCE_SWAP,
            PRODUCT_BINANCE_FUT,
        ];
        if !allowed.contains(&cfg.product_type.as_str()) {
            return Err(format!("product_type must in {:?}", allowed));
        }
        if cfg.uni_account && cfg.product_type == PRODUCT_BINANCE_FUT {
            return Err("Binance unified account supports only spot/swap in Python OMS".into());
        }
        if cfg.uni_account && cfg.simulated {
            return Err("Binance unified account has no configured simulated endpoint".into());
        }

        let rest = Arc::new(BinanceRest::new(
            cfg.rest_base_url(),
            cfg.api_key.clone(),
            cfg.secret_key.clone(),
            cfg.product_type.clone(),
            cfg.uni_account,
        )?);
        Ok(Self {
            rest,
            wss_url: cfg.wss_private_url(),
            api_key: cfg.api_key.clone(),
            secret_key: cfg.secret_key.clone(),
            product_type: cfg.product_type.clone(),
        })
    }
}

#[async_trait]
impl ExchangeAdapter for BinanceAdapter {
    async fn create_order(&self, order: &Order) -> Result<String, AdapterError> {
        self.rest.place_order(order).await
    }

    async fn cancel_order(&self, req: &CancelRequest) -> CancelOutcome {
        match req.exchange_order_id.as_deref().filter(|s| !s.is_empty()) {
            Some(exchange_order_id) => {
                self.rest
                    .cancel_by_exchange_order_id(exchange_order_id, &req.symbol)
                    .await
            }
            None => {
                self.rest
                    .cancel_by_client_order_id(&req.client_order_id, &req.symbol)
                    .await
            }
        }
    }

    async fn get_order_info(&self, exchange_order_id: &str, symbol: &str) -> Option<OrderUpdate> {
        match self.rest.get_order_info(exchange_order_id, symbol).await {
            Ok(update) => Some(update),
            Err(e) => {
                error!(
                    "get Binance order info problem, exchange_order_id: {}, {}",
                    exchange_order_id, e
                );
                None
            }
        }
    }

    fn spawn_order_update_stream(&self, tx: mpsc::UnboundedSender<OrderUpdate>, metrics: Arc<crate::metrics::ServiceMetrics>) {
        let wss = BinanceWss::new_with_metrics(
            self.wss_url.clone(),
            self.api_key.clone(),
            self.secret_key.clone(),
            self.product_type.clone(),
            self.rest.clone(),
            metrics,
        );
        tokio::spawn(async move { wss.run(tx).await });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(product: &str, uni: bool, simulated: bool) -> OmsConfig {
        OmsConfig::from_json_str(&format!(
            r#"{{"port":6100,"exchange":"binance","product_type":"{}",
                 "api_key":"k","secret_key":"s","uni_account":{},"simulated":{}}}"#,
            product, uni, simulated
        ))
        .unwrap()
    }

    #[test]
    fn accepts_classic_products() {
        for product in ["spot", "swap", "fut"] {
            assert!(BinanceAdapter::new(&cfg(product, false, false)).is_ok());
        }
    }

    #[test]
    fn validates_unified_account_scope() {
        assert!(BinanceAdapter::new(&cfg("spot", true, false)).is_ok());
        assert!(BinanceAdapter::new(&cfg("swap", true, false)).is_ok());
        assert!(BinanceAdapter::new(&cfg("fut", true, false)).is_err());
        assert!(BinanceAdapter::new(&cfg("swap", true, true)).is_err());
    }

    #[test]
    fn rejects_unknown_product() {
        assert!(BinanceAdapter::new(&cfg("margin", false, false)).is_err());
    }
}
