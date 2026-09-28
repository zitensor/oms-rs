//! Bybit 适配器，对齐 exchange_adapter/bybit/client.py::ExchWorker

pub mod rest;
pub mod sign;
mod spot_margin;
pub mod wss;

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc;
use tracing::error;

use crate::config::OmsConfig;
use crate::constants::{PRODUCT_BYBIT_LINEAR, PRODUCT_BYBIT_SPOT, PRODUCT_BYBIT_SPOT_MARGIN};
use crate::core::order::Order;
use crate::exchange::types::{AdapterError, CancelOutcome, CancelRequest, OrderUpdate};
use crate::exchange::ExchangeAdapter;

use rest::BybitRest;
use wss::BybitWss;

pub struct BybitAdapter {
    rest: Arc<BybitRest>,
    wss_url: String,
    api_key: String,
    secret_key: String,
    product_type: String,
}

impl BybitAdapter {
    /// client.py:406-415，含 product_type 白名单校验
    pub fn new(cfg: &OmsConfig) -> Result<Self, String> {
        let allowed = [
            PRODUCT_BYBIT_SPOT,
            PRODUCT_BYBIT_LINEAR,
            PRODUCT_BYBIT_SPOT_MARGIN,
        ];
        if !allowed.contains(&cfg.product_type.as_str()) {
            return Err(format!("product_type must in {:?}", allowed));
        }

        Ok(Self {
            rest: Arc::new(BybitRest::new(
                cfg.rest_base_url(),
                cfg.api_key.clone(),
                cfg.secret_key.clone(),
                cfg.product_type.clone(),
                cfg.uni_account,
            )),
            wss_url: cfg.wss_private_url(),
            api_key: cfg.api_key.clone(),
            secret_key: cfg.secret_key.clone(),
            product_type: cfg.product_type.clone(),
        })
    }
}

#[async_trait]
impl ExchangeAdapter for BybitAdapter {
    async fn create_order(&self, order: &Order) -> Result<String, AdapterError> {
        self.rest.place_order(order).await
    }

    /// client.py:440-453
    ///
    /// 有 exchange_order_id 时按它撤，否则按 client_order_id 撤。
    async fn cancel_order(&self, req: &CancelRequest) -> CancelOutcome {
        match req.exchange_order_id.as_deref().filter(|s| !s.is_empty()) {
            Some(eid) => self.rest.cancel_by_exchange_order_id(eid, &req.symbol).await,
            None => {
                self.rest
                    .cancel_by_client_order_id(&req.client_order_id, &req.symbol)
                    .await
            }
        }
    }

    /// client.py:429-438 —— 异常时只记日志并返回 None
    async fn get_order_info(&self, exchange_order_id: &str, symbol: &str) -> Option<OrderUpdate> {
        match self.rest.get_order_info(exchange_order_id, symbol).await {
            Ok(u) => Some(u),
            Err(e) => {
                error!(
                    "get_order_info problem, exchange_order_id: {}, {}",
                    exchange_order_id, e
                );
                None
            }
        }
    }

    fn spawn_order_update_stream(&self, tx: mpsc::UnboundedSender<OrderUpdate>, metrics: Arc<crate::metrics::ServiceMetrics>) {
        let wss = BybitWss::new_with_metrics(
            self.wss_url.clone(),
            self.api_key.clone(),
            self.secret_key.clone(),
            &self.product_type,
            metrics,
        );
        tokio::spawn(async move { wss.run(tx).await });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(product: &str) -> OmsConfig {
        let raw = format!(
            r#"{{"port":6017,"exchange":"bybit","product_type":"{}",
                 "api_key":"k","secret_key":"s"}}"#,
            product
        );
        OmsConfig::from_json_str(&raw).unwrap()
    }

    #[test]
    fn accepts_supported_product_types() {
        for p in ["spot", "linear", "margin"] {
            assert!(BybitAdapter::new(&cfg(p)).is_ok(), "product {}", p);
        }
    }

    #[test]
    fn rejects_unsupported_product_type() {
        let Err(err) = BybitAdapter::new(&cfg("inverse")) else {
            panic!("expected error for unsupported product_type");
        };
        assert!(err.contains("product_type must in"), "got {}", err);
    }
}
