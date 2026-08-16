//! 全局常量，对齐 infrastructure/utils/constants.py

// ── 消息类型 (constants.py:42-47) ────────────────────────────────────
pub const CANCEL_ORDER: &str = "cancel_order";
pub const CREATE_ORDER: &str = "create_order";
pub const COMPLETED_ORDER: &str = "completed_order";
pub const ORDER_UPDATE: &str = "order_update";
pub const MSG_TYPE_ERROR: &str = "error";

pub const ALL_MESSAGE_TYPE: [&str; 3] = [CANCEL_ORDER, CREATE_ORDER, COMPLETED_ORDER];

// ── 订单状态 (constants.py:49-50 + orderService.py:596) ──────────────
pub const STATE_OPEN: &str = "open";
pub const STATE_CLOSED: &str = "closed";
pub const STATE_INTERNAL_CLOSED: &str = "internal_closed";

// ── 校验错误串 (constants.py:52-55) ──────────────────────────────────
pub const ERR_UNKNOWN_MESSAGE_TYPE: &str = "UnknownMessageType";
pub const ERR_WRONG_STRATEGY_ORDER_ID: &str = "WrongStrategyOrderId";
pub const ERR_WRONG_SESSION_ID: &str = "WrongSessionId";
pub const ERR_DUPLICATE_ORDER: &str = "DuplicateOrder";

// ── OMS 内部错误串 (orderService.py:19-28) ───────────────────────────
pub const ERR_ORDER_NO_CLIENT_ID_RECORD: &str = "NoClientOrderId";
pub const ERR_ORDER_NO_STRATEGY_ID_RECORD: &str = "NoStrategyOrderId";
pub const ERR_ORDER_NOT_EXIST: &str = "OrderNotExist";
pub const ERR_ORDER_CLIENT_ID_DUP: &str = "ClientOrderIdDup";
pub const ERR_ORDER_PLACE_FAILED: &str = "OrderPlaceFailed";

// ── 产品类型 (constants.py:32-37) ────────────────────────────────────
pub const PRODUCT_BYBIT_SPOT: &str = "spot";
pub const PRODUCT_BYBIT_LINEAR: &str = "linear";
pub const PRODUCT_BYBIT_SPOT_MARGIN: &str = "margin";

pub const PRODUCT_KUCOIN_SPOT: &str = "spot";
pub const PRODUCT_KUCOIN_FUT: &str = "fut";

// ── 缓存清理参数 (orderService.py:14-17) ─────────────────────────────
/// thr_cache_handler 运行周期（分钟）
pub const MAX_UPDATE_DELAY_IN_MINUTE: u64 = 5;
/// 订单已完成但策略端未确认时的最长保留时间（分钟）
pub const MAX_COMPLETE_CACHE_IN_MINUTE: i64 = 30;

// ── 时间戳偏移 ───────────────────────────────────────────────────────
/// Python 版所有 last_update_timestamp / submit_timestamp 都用
/// `int((time.time() - 8 * 60 * 60) * 1000)`，即刻意减去 8 小时。
/// 策略端依赖该偏移做时间判断，drop-in 替换必须保留。
/// 见 orderPool.py:100、orderService.py:595,733
pub const TIMESTAMP_OFFSET_SECS: i64 = 8 * 60 * 60;
