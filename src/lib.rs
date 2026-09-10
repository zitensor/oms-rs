//! Rust 版 OMS（订单管理服务）
//!
//! 替换 infrastructure/TradingUtils/wssServer.py + orderService.py，
//! 支持 Bybit(spot/linear/margin) 与 KuCoin(spot/fut)。
//!
//! 详见 docs/superpowers/specs/2026-08-16-rust-oms-design.md

pub mod config;
pub mod constants;
pub mod core;
pub mod exchange;
pub mod logging;
pub mod metrics;
pub mod nacos;
pub mod pg_config;
pub mod protocol;
pub mod server;
