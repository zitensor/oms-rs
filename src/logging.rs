//! 日志初始化，移植自 mds-rs/src/main.rs 的 setup_logging。
//!
//! Python 版用 CustomJsonFormatter 写文件、纯文本写 stdout
//! （utils.py:61-99），这里保持同样的双 layer 结构。

use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{fmt, EnvFilter, Layer, Registry};

type BoxedLayer = Box<dyn Layer<Registry> + Send + Sync>;

/// `log_file` 为 None 时只写 stdout。
/// `level` 是 tracing filter 字符串，由 OmsConfig::tracing_level() 从
/// Python logging 数值映射而来。
pub fn setup_logging(log_file: Option<&str>, log_stream: bool, level: &str) {
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(level));

    let mut layers: Vec<BoxedLayer> = Vec::new();

    if let Some(path) = log_file {
        let file_path = std::path::Path::new(path);
        let dir = file_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("logs"));
        let _ = std::fs::create_dir_all(dir);

        let prefix = file_path
            .file_name()
            .map(|s| s.to_os_string())
            .unwrap_or_else(|| "oms.log".into());

        let appender = tracing_appender::rolling::daily(dir, prefix);
        let (non_blocking, guard) = tracing_appender::non_blocking(appender);
        // guard 必须活到进程结束，否则退出时日志会丢
        Box::leak(Box::new(guard));

        // 文件走 JSON，对齐 Python 的 log_format='json'
        layers.push(Box::new(
            fmt::layer()
                .json()
                .with_current_span(false)
                .with_span_list(false)
                .with_writer(non_blocking),
        ));
    }

    // 没有文件输出时必须留 stdout，否则日志全丢
    if log_stream || log_file.is_none() {
        layers.push(Box::new(fmt::layer().with_writer(std::io::stdout)));
    }

    tracing_subscriber::registry()
        .with(layers)
        .with(env_filter)
        .init();
}
