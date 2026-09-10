//! OMS 核心 actor，对齐 infrastructure/TradingUtils/orderService.py::OrderService
//!
//! Python 版是「单线程 event loop + 3 个协程 + 2 个 asyncio.Queue」，
//! 语义上就是 actor：状态永不被抢占式并发修改。这里直译为单 owner，
//! 全部状态由 `OmsCore` 独占，零锁。
//!
//! REST 调用在独立 task 中并发执行（对应 Python 的 ensure_future），
//! 结果作为 `CoreEvent::RestResult` 回灌，保证状态转换只发生在一处。

pub mod cache;
pub mod client_handler;
pub mod exchange_handler;
pub mod id_card;
pub mod order;
pub mod order_pool;
pub mod rest_outcome;
pub mod send_order;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use serde_json::Value;
use tokio::sync::mpsc;
use tracing::info;

use crate::exchange::types::OrderUpdate;
use crate::exchange::Adapter;
use crate::protocol::ClientRequest;
use crate::metrics::{OpenOrderSnapshot, OrderSnapshot, ServiceMetrics};
use id_card::OrderIdCardPack;
use order_pool::{ConnKey, OrderPool};
use rest_outcome::RestOutcome;

/// 所有输入事件汇聚到这一个枚举。
#[derive(Debug)]
pub enum CoreEvent {
    /// 策略端消息，对应 thr_client_handler 消费的 client_queue
    ClientMsg { conn_id: String, data: String },
    /// 交易所私有 WS 推送，对应 thr_exchange_wss_handler 消费的 msg_queue
    ExchangeUpdate(OrderUpdate),
    /// REST 回执，对应 _send_order 的后半段
    RestResult(RestOutcome),
    /// 定时 GC，对应 thr_cache_handler
    CacheTick,
    /// 客户端断连
    ClientClosed(String),
    /// 低频生成只读监控快照，不在 HTTP 请求线程中扫描订单状态。
    MetricsTick,
}

/// 发消息给策略端的出口。抽成 trait 以便测试时捕获输出。
pub trait ClientSink: Send + Sync + 'static {
    fn send(&self, conn_id: &str, msg: &Value) -> bool;
}

impl ClientSink for crate::server::WsServer {
    fn send(&self, conn_id: &str, msg: &Value) -> bool {
        self.send_message_to_client(conn_id, msg)
    }
}

/// 测试用 sink，按顺序记录所有发给策略端的消息。
#[cfg(any(test, feature = "test-util"))]
#[derive(Default)]
pub struct CaptureSink {
    pub sent: std::sync::Mutex<Vec<(String, Value)>>,
}

#[cfg(any(test, feature = "test-util"))]
impl CaptureSink {
    pub fn new() -> Self {
        Self::default()
    }

    /// 取出所有消息的 (message_type, data) 摘要
    pub fn messages(&self) -> Vec<Value> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .map(|(_, v)| v.clone())
            .collect()
    }

    /// 只保留指定 message_type 的消息
    pub fn of_type(&self, t: &str) -> Vec<Value> {
        self.messages()
            .into_iter()
            .filter(|m| m["message_type"] == t)
            .collect()
    }

    pub fn clear(&self) {
        self.sent.lock().unwrap().clear();
    }
}

#[cfg(any(test, feature = "test-util"))]
impl ClientSink for CaptureSink {
    fn send(&self, conn_id: &str, msg: &Value) -> bool {
        self.sent
            .lock()
            .unwrap()
            .push((conn_id.to_string(), msg.clone()));
        true
    }
}

pub struct OmsCore<S: ClientSink> {
    /// connection_id -> pool。None key 是哨兵 pool（orderService.py:147）
    pub orders: HashMap<ConnKey, OrderPool>,
    pub oid_card_pack: OrderIdCardPack,
    /// exchange_order_id -> client_order_id（orderService.py:149）
    pub exchange_to_client_order_id: HashMap<String, String>,

    pub sink: Arc<S>,
    pub adapter: Arc<Adapter>,
    /// REST task 把结果回灌到这里
    pub event_tx: mpsc::UnboundedSender<CoreEvent>,
    pub metrics: Arc<ServiceMetrics>,
}

impl<S: ClientSink> OmsCore<S> {
    pub fn new(
        sink: Arc<S>,
        adapter: Arc<Adapter>,
        event_tx: mpsc::UnboundedSender<CoreEvent>,
    ) -> Self {
        Self::new_with_metrics(sink, adapter, event_tx, Arc::new(ServiceMetrics::default()))
    }

    pub fn new_with_metrics(
        sink: Arc<S>,
        adapter: Arc<Adapter>,
        event_tx: mpsc::UnboundedSender<CoreEvent>,
        metrics: Arc<ServiceMetrics>,
    ) -> Self {
        let mut orders = HashMap::new();
        // orderService.py:147 —— self.orders = {None: OrderPool(None)}
        orders.insert(None, OrderPool::new());
        Self {
            orders,
            oid_card_pack: OrderIdCardPack::new(),
            exchange_to_client_order_id: HashMap::new(),
            sink,
            adapter,
            event_tx,
            metrics,
        }
    }

    /// 主循环。事件按到达顺序串行处理。
    pub async fn run(mut self, mut rx: mpsc::UnboundedReceiver<CoreEvent>) {
        info!("OmsCore started");
        while let Some(ev) = rx.recv().await {
            self.handle(ev);
        }
        info!("OmsCore stopped: event channel closed");
    }

    pub fn handle(&mut self, ev: CoreEvent) {
        match ev {
            CoreEvent::ClientMsg { conn_id, data } => self.on_client_message(conn_id, data),
            CoreEvent::ExchangeUpdate(u) => self.on_exchange_update(u),
            CoreEvent::RestResult(o) => self.on_rest_outcome(o),
            CoreEvent::CacheTick => self.on_cache_tick(),
            CoreEvent::ClientClosed(conn_id) => {
                // Python 的 connection_close_callback 恒为 None，
                // OrderPool 故意保留以便 client 用同 session 重连后续用上下文。
                info!("client {} closed, keeping its order pool", conn_id);
            }
            CoreEvent::MetricsTick => self.publish_metrics(),
        }
    }

    fn publish_metrics(&self) {
        const MAX_VISIBLE_ORDERS: usize = 100;
        let pending_orders = self
            .orders
            .values()
            .map(|pool| pool.strategy_intended_orders.len())
            .sum();
        let open_orders = self
            .orders
            .values()
            .map(|pool| pool.exchange_open_orders.len())
            .sum();
        // 只保留最新的 100 个引用，避免为了监控先复制全部订单。遍历为 O(n)，
        // 额外内存和字符串复制严格限制在 MAX_VISIBLE_ORDERS 内。
        let mut recent_orders = BTreeMap::new();
        for (index, order) in self
            .orders
            .values()
            .flat_map(|pool| pool.exchange_open_orders.values())
            .enumerate()
        {
            recent_orders.insert((order.last_update_timestamp, index), order);
            if recent_orders.len() > MAX_VISIBLE_ORDERS {
                recent_orders.pop_first();
            }
        }
        let visible_open_orders: Vec<OpenOrderSnapshot> = recent_orders
            .into_iter()
            .rev()
            .map(|(_, order)| OpenOrderSnapshot {
                strategy_order_id: order.strategy_order_id.clone(),
                exchange_order_id: order.exchange_order_id.clone(),
                symbol: order.symbol.clone(),
                side: order.side.clone(),
                price: order.price.clone(),
                size: order.size.clone(),
                unfilled_amount: order.unfilled_amount.clone(),
                state: order.state.clone(),
                strategy: order.strategy.clone(),
                last_update_timestamp: order.last_update_timestamp,
            })
            .collect();
        self.metrics.update_orders(OrderSnapshot {
            pending_orders,
            open_orders,
            truncated: open_orders > visible_open_orders.len(),
            visible_open_orders,
            updated_at_ms: Some(chrono::Utc::now().timestamp_millis()),
        });
    }

    /// orderService.py:319-329 —— on_client_message
    fn on_client_message(&mut self, conn_id: String, data: String) {
        let msg: ClientRequest = match serde_json::from_str(&data) {
            Ok(m) => m,
            Err(e) => {
                tracing::error!(
                    "receive message error from conn-{}: {} ({})",
                    conn_id,
                    data,
                    e
                );
                return;
            }
        };
        info!(
            "Connection:{}[ReceiveMsg][{:?}]",
            conn_id, msg.data.strategy_order_id
        );
        self.handle_client_request(conn_id, msg);
    }

    /// orderService.py:245-247
    pub fn send_to_client(&self, conn_key: &ConnKey, msg: &Value) {
        // connection_i 为 None 时 Python 也会调 send_message_to_client(None, ...)，
        // 那边查不到连接只记 error。这里直接跳过发送但保留日志。
        match conn_key {
            Some(id) => {
                info!("send to {}: {}", id, msg);
                self.sink.send(id, msg);
            }
            None => {
                tracing::error!("no connection (None) when sending: {}", msg);
            }
        }
    }

    /// 确保该 connection 的 pool 存在（orderService.py:339-340）
    pub fn pool_mut(&mut self, key: &ConnKey) -> &mut OrderPool {
        self.orders.entry(key.clone()).or_default()
    }
}
