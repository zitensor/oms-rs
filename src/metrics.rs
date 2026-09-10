use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::RwLock;

use serde::Serialize;

#[derive(Debug, Clone, Default, Serialize)]
pub struct OpenOrderSnapshot {
    pub strategy_order_id: String,
    pub exchange_order_id: String,
    pub symbol: String,
    pub side: String,
    pub price: String,
    pub size: String,
    pub unfilled_amount: String,
    pub state: String,
    pub strategy: String,
    pub last_update_timestamp: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct OrderSnapshot {
    pub pending_orders: usize,
    pub open_orders: usize,
    pub visible_open_orders: Vec<OpenOrderSnapshot>,
    pub truncated: bool,
    pub updated_at_ms: Option<i64>,
}

#[derive(Default)]
pub struct ServiceMetrics {
    exchange_connected: AtomicBool,
    last_exchange_event_ms: AtomicI64,
    orders: RwLock<OrderSnapshot>,
}

impl ServiceMetrics {
    pub fn set_exchange_connected(&self, connected: bool) {
        self.exchange_connected.store(connected, Ordering::Relaxed);
    }

    pub fn exchange_connected(&self) -> bool {
        self.exchange_connected.load(Ordering::Relaxed)
    }

    pub fn mark_exchange_event(&self) {
        self.last_exchange_event_ms
            .store(chrono::Utc::now().timestamp_millis(), Ordering::Relaxed);
    }

    pub fn update_orders(&self, orders: OrderSnapshot) {
        if let Ok(mut current) = self.orders.write() {
            *current = orders;
        }
    }

    pub fn snapshot(&self, strategy_connections: usize) -> StatusSnapshot {
        let last = self.last_exchange_event_ms.load(Ordering::Relaxed);
        let orders = self.orders.read().map(|value| value.clone()).unwrap_or_default();
        StatusSnapshot {
            role: "OMS",
            process_healthy: true,
            exchange_connected: self.exchange_connected.load(Ordering::Relaxed),
            strategy_connections,
            last_exchange_event_ms: (last > 0).then_some(last),
            orders,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct StatusSnapshot {
    pub role: &'static str,
    pub process_healthy: bool,
    pub exchange_connected: bool,
    pub strategy_connections: usize,
    pub last_exchange_event_ms: Option<i64>,
    pub orders: OrderSnapshot,
}
