//! OMS 进程入口，对齐 infrastructure/TradingUtils/wssServer.py
//!
//! 启动方式与 Python 版完全一致：
//!   oms-rs -ncs OMS_BYBIT_MX_LINEAR_6017
//!   oms-rs -f /path/to/config.json
//!   NCS=OMS_BYBIT_MX_LINEAR_6017 oms-rs

use std::sync::Arc;

use clap::Parser;
use tokio::sync::mpsc;
use tracing::{error, info};

use oms_rs::config::OmsConfig;
use oms_rs::constants::MAX_UPDATE_DELAY_IN_MINUTE;
use oms_rs::core::{CoreEvent, OmsCore};
use oms_rs::exchange::{build_adapter, ExchangeAdapter};
use oms_rs::logging::setup_logging;
use oms_rs::nacos::NacosClient;
use oms_rs::server::WsServer;

#[derive(Parser, Debug)]
#[command(name = "oms-rs", about = "Rust OMS service")]
struct Args {
    /// Nacos dataId，等价 wssServer.py 的 -ncs
    #[arg(short = 'n', long = "config_nacos", visible_alias = "ncs", default_value = "")]
    config_nacos: String,

    /// 本地 JSON 配置文件路径，等价 wssServer.py 的 -f
    #[arg(short = 'f', long = "config_file", default_value = "")]
    config_file: String,
}

#[tokio::main]
async fn main() {
    let args = Args::parse();

    // wssServer.py:33-39 —— 未给 -ncs 时回落环境变量 NCS
    let mut config_nacos = args.config_nacos.clone();
    if config_nacos.is_empty() {
        if let Ok(v) = std::env::var("NCS") {
            config_nacos = v;
        }
    }

    if config_nacos.is_empty() && args.config_file.is_empty() {
        eprintln!("ERROR: No Config Specified, set -ncs or -f");
        std::process::exit(1);
    }

    let raw = load_raw_config(&config_nacos, &args.config_file).await;
    let cfg = match OmsConfig::from_json_str(&raw) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("Invalid config: {}\nraw: {}", e, raw);
            std::process::exit(400);
        }
    };

    setup_logging(
        cfg.log_file.as_deref(),
        cfg.log_stream,
        cfg.tracing_level(),
    );
    info!(
        "wssServer start [nacos: {}] [file: {}] exchange={} product={} port={}",
        config_nacos, args.config_file, cfg.exchange, cfg.product_type, cfg.port
    );

    // 构造交易所适配器（KuCoin fut 会在此预热合约面值与持仓表）
    let adapter = match build_adapter(&cfg).await {
        Ok(a) => Arc::new(a),
        Err(e) => {
            error!("Cannot build adapter: {}", e);
            std::process::exit(1);
        }
    };

    // ── 事件总线 ──
    let (event_tx, event_rx) = mpsc::unbounded_channel::<CoreEvent>();

    // 策略端 WS 服务
    let (client_tx, mut client_rx) = mpsc::unbounded_channel();
    let (close_tx, mut close_rx) = mpsc::unbounded_channel();
    let ws_server = Arc::new(WsServer::new(client_tx, close_tx));

    // client 消息 -> CoreEvent
    {
        let tx = event_tx.clone();
        tokio::spawn(async move {
            while let Some(m) = client_rx.recv().await {
                let _ = tx.send(CoreEvent::ClientMsg {
                    conn_id: m.connection_id,
                    data: m.data,
                });
            }
        });
    }

    // 断连通知 -> CoreEvent
    {
        let tx = event_tx.clone();
        tokio::spawn(async move {
            while let Some(id) = close_rx.recv().await {
                let _ = tx.send(CoreEvent::ClientClosed(id));
            }
        });
    }

    // 交易所私有 WS -> CoreEvent
    {
        let (upd_tx, mut upd_rx) = mpsc::unbounded_channel();
        adapter.spawn_order_update_stream(upd_tx);
        let tx = event_tx.clone();
        tokio::spawn(async move {
            while let Some(u) = upd_rx.recv().await {
                info!("order manager receive wss: {:?}", u);
                let _ = tx.send(CoreEvent::ExchangeUpdate(u));
            }
        });
    }

    // 定时 GC（orderService.py:311）
    {
        let tx = event_tx.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(std::time::Duration::from_secs(
                MAX_UPDATE_DELAY_IN_MINUTE * 60,
            ));
            // 首个 tick 立即触发，跳过它以对齐 Python 的先睡后跑
            ticker.tick().await;
            loop {
                ticker.tick().await;
                let _ = tx.send(CoreEvent::CacheTick);
            }
        });
    }

    // core actor
    let core = OmsCore::new(ws_server.clone(), adapter, event_tx);
    tokio::spawn(core.run(event_rx));

    // HTTP/WS 监听
    let addr = format!("{}:{}", cfg.ip, cfg.port);
    let listener = match tokio::net::TcpListener::bind(&addr).await {
        Ok(l) => l,
        Err(e) => {
            error!("Cannot bind {}: {}", addr, e);
            std::process::exit(1);
        }
    };
    info!("start web.Application on {}", addr);

    if let Err(e) = axum::serve(listener, ws_server.router()).await {
        error!("server error: {}", e);
        std::process::exit(1);
    }
}

/// wssServer.py:41-54 —— 先 Nacos 后本地文件
async fn load_raw_config(config_nacos: &str, config_file: &str) -> String {
    if !config_nacos.is_empty() {
        match NacosClient::from_env() {
            Ok(client) => match client.get_config(config_nacos).await {
                Ok(raw) => {
                    println!("Got config from Nacos, dataId: {}", config_nacos);
                    return raw;
                }
                Err(e) => eprintln!("Nacos fetch failed for {}: {}", config_nacos, e),
            },
            Err(e) => eprintln!("Nacos client unavailable: {}", e),
        }
    }

    if !config_file.is_empty() {
        match std::fs::read_to_string(config_file) {
            Ok(raw) => {
                println!("Got config from file, {}", config_file);
                return raw;
            }
            Err(e) => {
                eprintln!("Cannot read {}: {}", config_file, e);
                std::process::exit(1);
            }
        }
    }

    eprintln!("Can Not Get Any Config, Please Confirm The Parameter");
    std::process::exit(400);
}
