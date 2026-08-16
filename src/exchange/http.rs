//! 共享 HTTP 客户端。
//!
//! Python 各 adapter 每次请求都 `aiohttp.ClientSession()` 新建 session
//! （bybit/utils.py:188），既无连接复用也无超时。这里改为进程级共享
//! Client + 显式超时 —— 这是行为改进而非协议改动，不影响 drop-in 等价性。

use std::sync::OnceLock;
use std::time::Duration;

/// KuCoin SDK 默认 timeout=5s（base_request.py:53），Bybit 无显式超时。
/// 取 10s 作为统一上限，兼顾下单不宜过早放弃与不能无限挂起。
const HTTP_TIMEOUT_SECS: u64 = 10;
const CONNECT_TIMEOUT_SECS: u64 = 5;

static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();

/// 进程级共享 client，带连接池与超时。
pub fn client() -> &'static reqwest::Client {
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(HTTP_TIMEOUT_SECS))
            .connect_timeout(Duration::from_secs(CONNECT_TIMEOUT_SECS))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_nodelay(true)
            .build()
            .expect("failed to build reqwest client")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_is_shared_singleton() {
        let a = client();
        let b = client();
        assert!(std::ptr::eq(a, b));
    }
}
