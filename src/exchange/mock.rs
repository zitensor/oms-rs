//! 可编程的假交易所，供 core 状态机集成测试使用。
//!
//! 只在 test 或 `test-util` feature 下编译，不进生产二进制。

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::sync::mpsc;

use crate::core::order::Order;
use crate::exchange::types::{AdapterError, CancelOutcome, CancelRequest, OrderUpdate};
use crate::exchange::ExchangeAdapter;

/// 预设的下单响应
#[derive(Debug, Clone)]
pub enum CreateBehavior {
    Ok(String),
    Err(String),
}

/// 记录被调用的 REST 请求，便于断言
#[derive(Debug, Default)]
pub struct Calls {
    pub creates: Vec<Order>,
    pub cancels: Vec<CancelRequest>,
    pub infos: Vec<(String, String)>,
}

pub struct MockAdapter {
    create: Mutex<Vec<CreateBehavior>>,
    cancel: Mutex<Vec<CancelOutcome>>,
    info: Mutex<Vec<Option<OrderUpdate>>>,
    pub calls: Arc<Mutex<Calls>>,
}

impl MockAdapter {
    pub fn new() -> Self {
        Self {
            create: Mutex::new(Vec::new()),
            cancel: Mutex::new(Vec::new()),
            info: Mutex::new(Vec::new()),
            calls: Arc::new(Mutex::new(Calls::default())),
        }
    }

    /// 按调用顺序消费；用尽后重复最后一个
    pub fn push_create(self, b: CreateBehavior) -> Self {
        self.create.lock().unwrap().push(b);
        self
    }

    pub fn push_cancel(self, o: CancelOutcome) -> Self {
        self.cancel.lock().unwrap().push(o);
        self
    }

    pub fn push_info(self, u: Option<OrderUpdate>) -> Self {
        self.info.lock().unwrap().push(u);
        self
    }

    pub fn calls(&self) -> Arc<Mutex<Calls>> {
        self.calls.clone()
    }
}

impl Default for MockAdapter {
    fn default() -> Self {
        Self::new()
    }
}

fn pop_front<T: Clone>(q: &Mutex<Vec<T>>, fallback: T) -> T {
    let mut g = q.lock().unwrap();
    if g.is_empty() {
        return fallback;
    }
    if g.len() == 1 {
        return g[0].clone();
    }
    g.remove(0)
}

#[async_trait]
impl ExchangeAdapter for MockAdapter {
    async fn create_order(&self, order: &Order) -> Result<String, AdapterError> {
        self.calls.lock().unwrap().creates.push(order.clone());
        match pop_front(
            &self.create,
            CreateBehavior::Ok("mock-exchange-oid".to_string()),
        ) {
            CreateBehavior::Ok(id) => Ok(id),
            CreateBehavior::Err(e) => Err(AdapterError::Exchange(e)),
        }
    }

    async fn cancel_order(&self, req: &CancelRequest) -> CancelOutcome {
        self.calls.lock().unwrap().cancels.push(req.clone());
        pop_front(
            &self.cancel,
            CancelOutcome::success(
                req.exchange_order_id.clone().unwrap_or_default(),
                req.client_order_id.clone(),
            ),
        )
    }

    async fn get_order_info(&self, exchange_order_id: &str, symbol: &str) -> Option<OrderUpdate> {
        self.calls
            .lock()
            .unwrap()
            .infos
            .push((exchange_order_id.to_string(), symbol.to_string()));
        pop_front(&self.info, None)
    }

    fn spawn_order_update_stream(&self, _tx: mpsc::UnboundedSender<OrderUpdate>, _metrics: Arc<crate::metrics::ServiceMetrics>) {
        // 测试里直接投递 CoreEvent::ExchangeUpdate，无需真实流
    }
}
