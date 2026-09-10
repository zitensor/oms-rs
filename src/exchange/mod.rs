//! 交易所适配层。
//!
//! Python 用 importlib 动态加载 `exchange_adapter.<exch>.client::ExchWorker`
//! （exchange_adapter/__init__.py:20-23）。Rust 侧用 trait + enum dispatch
//! 代替，避免 mds-rs 那种 match 分支复制粘贴。

pub mod http;
pub mod types;
pub mod ws;

pub mod binance;
pub mod bybit;
pub mod kucoin;
pub mod okex;

#[cfg(any(test, feature = "test-util"))]
pub mod mock;

use async_trait::async_trait;
use tokio::sync::mpsc;

use crate::config::OmsConfig;
use crate::core::order::Order;
use crate::metrics::ServiceMetrics;
use types::{AdapterError, CancelOutcome, CancelRequest, OrderUpdate};

/// 对应 base_client.py::BaseExchWorker 中 orderService 实际调用的方法。
///
/// 其余方法（batch_*、check_liquidation_orders、check_rate_limit 等）
/// 在 orderService.py 中从未被调用，不纳入接口。
#[async_trait]
pub trait ExchangeAdapter: Send + Sync {
    /// 下单，成功返回 exchange_order_id
    async fn create_order(&self, order: &Order) -> Result<String, AdapterError>;

    /// 撤单。Python 版即使内部异常也返回 dict 而不抛，故这里也返回 Outcome
    async fn cancel_order(&self, req: &CancelRequest) -> CancelOutcome;

    /// 查单。Python 版 get_order_info 吞掉异常返回 None（bybit/client.py:429-438）
    async fn get_order_info(&self, exchange_order_id: &str, symbol: &str) -> Option<OrderUpdate>;

    /// 启动私有 WS 订阅循环，把归一化后的订单事件推入 tx。
    /// 内部自带重连，永不返回。
    fn spawn_order_update_stream(
        &self,
        tx: mpsc::UnboundedSender<OrderUpdate>,
        metrics: std::sync::Arc<ServiceMetrics>,
    );
}

/// 静态分发，避免 Box<dyn> 的动态开销与生命周期噪音
pub enum Adapter {
    Bybit(bybit::BybitAdapter),
    Binance(binance::BinanceAdapter),
    Kucoin(kucoin::KucoinAdapter),
    Okex(okex::OkexAdapter),
    /// 集成测试用的可编程假 adapter
    #[cfg(any(test, feature = "test-util"))]
    Mock(mock::MockAdapter),
}

#[async_trait]
impl ExchangeAdapter for Adapter {
    async fn create_order(&self, order: &Order) -> Result<String, AdapterError> {
        match self {
            Adapter::Bybit(a) => a.create_order(order).await,
            Adapter::Binance(a) => a.create_order(order).await,
            Adapter::Kucoin(a) => a.create_order(order).await,
            Adapter::Okex(a) => a.create_order(order).await,
            #[cfg(any(test, feature = "test-util"))]
            Adapter::Mock(a) => a.create_order(order).await,
        }
    }

    async fn cancel_order(&self, req: &CancelRequest) -> CancelOutcome {
        match self {
            Adapter::Bybit(a) => a.cancel_order(req).await,
            Adapter::Binance(a) => a.cancel_order(req).await,
            Adapter::Kucoin(a) => a.cancel_order(req).await,
            Adapter::Okex(a) => a.cancel_order(req).await,
            #[cfg(any(test, feature = "test-util"))]
            Adapter::Mock(a) => a.cancel_order(req).await,
        }
    }

    async fn get_order_info(&self, exchange_order_id: &str, symbol: &str) -> Option<OrderUpdate> {
        match self {
            Adapter::Bybit(a) => a.get_order_info(exchange_order_id, symbol).await,
            Adapter::Binance(a) => a.get_order_info(exchange_order_id, symbol).await,
            Adapter::Kucoin(a) => a.get_order_info(exchange_order_id, symbol).await,
            Adapter::Okex(a) => a.get_order_info(exchange_order_id, symbol).await,
            #[cfg(any(test, feature = "test-util"))]
            Adapter::Mock(a) => a.get_order_info(exchange_order_id, symbol).await,
        }
    }

    fn spawn_order_update_stream(&self, tx: mpsc::UnboundedSender<OrderUpdate>, metrics: std::sync::Arc<ServiceMetrics>) {
        match self {
            Adapter::Bybit(a) => a.spawn_order_update_stream(tx, metrics),
            Adapter::Binance(a) => a.spawn_order_update_stream(tx, metrics),
            Adapter::Kucoin(a) => a.spawn_order_update_stream(tx, metrics),
            Adapter::Okex(a) => a.spawn_order_update_stream(tx, metrics),
            #[cfg(any(test, feature = "test-util"))]
            Adapter::Mock(a) => a.spawn_order_update_stream(tx, metrics),
        }
    }
}

/// 对应 exchange_adapter/__init__.py::exchange_service 的工厂分发。
///
/// product_type 校验对齐各 ExchWorker.__init__ 的 exit() 检查
/// （bybit/client.py:410-412、kucoin/client.py:726-728）。
pub async fn build_adapter(cfg: &OmsConfig) -> Result<Adapter, String> {
    match cfg.exchange.to_lowercase().as_str() {
        "bybit" => Ok(Adapter::Bybit(bybit::BybitAdapter::new(cfg)?)),
        "binance" => Ok(Adapter::Binance(binance::BinanceAdapter::new(cfg)?)),
        "kucoin" => Ok(Adapter::Kucoin(kucoin::KucoinAdapter::new(cfg).await?)),
        // constants.py 里 EX_NAME_OKX = 'OKEX'，两种拼写都接受
        "okex" | "okx" => Ok(Adapter::Okex(okex::OkexAdapter::new(cfg).await?)),
        other => Err(format!(
            "unsupported exchange: {} (supported: bybit, binance, kucoin, okex)",
            other
        )),
    }
}
