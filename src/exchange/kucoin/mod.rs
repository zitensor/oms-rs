//! KuCoin 适配器，对齐 exchange_adapter/kucoin/client.py::ExchWorker

pub mod rest;
pub mod sign;
pub mod symbols;
pub mod wss;

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc;
use tracing::error;

use crate::config::OmsConfig;
use crate::constants::{PRODUCT_KUCOIN_FUT, PRODUCT_KUCOIN_SPOT};
use crate::core::order::Order;
use crate::exchange::types::{AdapterError, CancelOutcome, CancelRequest, OrderUpdate};
use crate::exchange::ExchangeAdapter;

use rest::{KucoinRest, Market};
use symbols::{PositionTable, SymbolInfo};
use wss::KucoinWss;

pub struct KucoinAdapter {
    rest: Arc<KucoinRest>,
    market: Market,
}

impl KucoinAdapter {
    /// client.py:722-738
    ///
    /// 启动时预热两张表：合约面值（算 avg_price 用）与持仓（判 reduceOnly 用）。
    pub async fn new(cfg: &OmsConfig) -> Result<Self, String> {
        let market = match cfg.product_type.as_str() {
            PRODUCT_KUCOIN_FUT => Market::Fut,
            PRODUCT_KUCOIN_SPOT => Market::Spot,
            _ => {
                return Err(format!(
                    "product_type must in [{:?}, {:?}]",
                    PRODUCT_KUCOIN_SPOT, PRODUCT_KUCOIN_FUT
                ))
            }
        };

        // client.py:731 —— 合约面值表，交易所可能更新，暂不做动态刷新
        let symbol_info = if market == Market::Fut {
            SymbolInfo::fetch(crate::config::REST_API_FUT_KUCOIN)
                .await
                .map_err(|e| format!("cannot initialize KuCoin contract multipliers: {}", e))?
        } else {
            SymbolInfo::default()
        };

        let rest = Arc::new(KucoinRest::new(
            cfg.rest_base_url(),
            cfg.api_key.clone(),
            cfg.secret_key.clone(),
            cfg.pass_phrase.clone(),
            market,
            cfg.margin_mode.clone(),
            symbol_info,
            PositionTable::default(),
        ));

        // client.py:314 —— 合约要预热持仓
        if market == Market::Fut {
            let positions = rest
                .fetch_positions()
                .await
                .map_err(|e| format!("cannot initialize KuCoin positions: {}", e))?;
            *rest.positions.write().await = positions;
        }

        Ok(Self { rest, market })
    }
}

#[async_trait]
impl ExchangeAdapter for KucoinAdapter {
    async fn create_order(&self, order: &Order) -> Result<String, AdapterError> {
        self.rest.place_order(order).await
    }

    /// client.py:763-776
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

    /// client.py:752-761 —— 异常时记日志并返回 None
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
        let wss = KucoinWss::new_with_metrics(self.rest.clone(), self.market, metrics);
        tokio::spawn(async move { wss.run(tx).await });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(product: &str) -> OmsConfig {
        let raw = format!(
            r#"{{"port":8620,"exchange":"kucoin","product_type":"{}",
                 "api_key":"k","secret_key":"s","pass_phrase":"p"}}"#,
            product
        );
        OmsConfig::from_json_str(&raw).unwrap()
    }

    /// spot 不触网（不拉合约面值表），可以直接构造验证
    #[tokio::test]
    async fn spot_market_maps_correctly() {
        let Ok(a) = KucoinAdapter::new(&cfg("spot")).await else {
            panic!("spot adapter should build without network");
        };
        assert_eq!(a.market, Market::Spot);
    }

    #[tokio::test]
    async fn rejects_unsupported_product_type() {
        let Err(err) = KucoinAdapter::new(&cfg("swap")).await else {
            panic!("expected error for unsupported product_type");
        };
        assert!(err.contains("product_type must in"), "got {}", err);
    }
}
