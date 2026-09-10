//! OKEX 适配器，对齐 exchange_adapter/okex/client.py::ExchWorker
//!
//! 四种 product_type 全走 OKX V5：spot / swap / fut / option。

pub mod rest;
pub mod sign;
pub mod wss;

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc;
use tracing::error;

use crate::config::OmsConfig;
use crate::constants::{
    okex_instrument_type, PRODUCT_OKEX_FUT, PRODUCT_OKEX_OPT, PRODUCT_OKEX_SPOT, PRODUCT_OKEX_SWAP,
};
use crate::core::order::Order;
use crate::exchange::types::{AdapterError, CancelOutcome, CancelRequest, OrderUpdate};
use crate::exchange::ExchangeAdapter;

use rest::OkexRest;
use wss::OkexWss;

pub struct OkexAdapter {
    rest: Arc<OkexRest>,
    wss_url: String,
    api_key: String,
    secret_key: String,
    pass_phrase: String,
    instrument_type: String,
}

impl OkexAdapter {
    /// client.py:405-409
    ///
    /// 启动时探测持仓模式（net_mode / long_short_mode），决定下单时
    /// posSide 的取值。
    pub async fn new(cfg: &OmsConfig) -> Result<Self, String> {
        let Some(instrument_type) = okex_instrument_type(&cfg.product_type) else {
            return Err(format!(
                "product_type must in [{:?}, {:?}, {:?}, {:?}]",
                PRODUCT_OKEX_SPOT, PRODUCT_OKEX_SWAP, PRODUCT_OKEX_FUT, PRODUCT_OKEX_OPT
            ));
        };

        if cfg.pass_phrase.is_empty() {
            return Err("okex requires pass_phrase".to_string());
        }

        let mut rest = OkexRest::new(
            cfg.rest_base_url(),
            cfg.api_key.clone(),
            cfg.secret_key.clone(),
            cfg.pass_phrase.clone(),
            cfg.simulated,
            instrument_type.to_string(),
            cfg.broker_code.clone(),
        );
        // 合约才需要 posSide，现货/期权探测也无害但没必要
        if crate::constants::okex_is_contract(instrument_type) {
            rest.detect_net_mode().await;
        }

        Ok(Self {
            rest: Arc::new(rest),
            wss_url: cfg.wss_private_url(),
            api_key: cfg.api_key.clone(),
            secret_key: cfg.secret_key.clone(),
            pass_phrase: cfg.pass_phrase.clone(),
            instrument_type: instrument_type.to_string(),
        })
    }
}

#[async_trait]
impl ExchangeAdapter for OkexAdapter {
    async fn create_order(&self, order: &Order) -> Result<String, AdapterError> {
        self.rest.place_order(order).await
    }

    /// client.py:426-444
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

    /// client.py:471-478 —— 异常时记日志并返回 None
    ///
    /// Python 版对「订单不存在」错误码返回 `state: closed` 的伪造更新，
    /// 但那用的是 v3 错误码（35029 / 36216），V5 已改为 51603 且语义不同。
    /// 这里统一返回 None，由 core 侧不做状态推进（更安全）。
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
        let wss = OkexWss::new_with_metrics(
            self.wss_url.clone(),
            self.api_key.clone(),
            self.secret_key.clone(),
            self.pass_phrase.clone(),
            &self.instrument_type,
            metrics,
        );
        tokio::spawn(async move { wss.run(tx).await });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(product: &str, pass: &str) -> OmsConfig {
        let raw = format!(
            r#"{{"port":6500,"exchange":"okex","product_type":"{}",
                 "api_key":"k","secret_key":"s","pass_phrase":"{}"}}"#,
            product, pass
        );
        OmsConfig::from_json_str(&raw).unwrap()
    }

    /// spot / option 不触网（不探测 net_mode），可直接构造验证
    #[tokio::test]
    async fn spot_maps_to_spot_instrument() {
        let Ok(a) = OkexAdapter::new(&cfg("spot", "p")).await else {
            panic!("spot adapter should build without network");
        };
        assert_eq!(a.instrument_type, "spot");
        assert!(!a.rest.net_mode());
    }

    #[tokio::test]
    async fn option_maps_to_option_instrument() {
        let Ok(a) = OkexAdapter::new(&cfg("option", "p")).await else {
            panic!("option adapter should build without network");
        };
        assert_eq!(a.instrument_type, "option");
    }

    #[tokio::test]
    async fn rejects_unsupported_product_type() {
        let Err(err) = OkexAdapter::new(&cfg("linear", "p")).await else {
            panic!("expected error for unsupported product_type");
        };
        assert!(err.contains("product_type must in"), "got {}", err);
    }

    /// OKEX 三要素齐全才能签名，缺 pass_phrase 要早失败而不是等下单被拒
    #[tokio::test]
    async fn requires_pass_phrase() {
        let Err(err) = OkexAdapter::new(&cfg("spot", "")).await else {
            panic!("expected error when pass_phrase missing");
        };
        assert!(err.contains("pass_phrase"), "got {}", err);
    }
}
