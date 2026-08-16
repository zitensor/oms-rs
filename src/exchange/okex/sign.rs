//! OKX V5 签名，对齐 exchange_adapter/okex/utils.py:81-88, 324-343
//!
//! 与 Bybit（hex）和 KuCoin（base64 但 timestamp 是毫秒整数）都不同：
//! OKX 的 timestamp 是 **ISO8601 毫秒字符串**，签名结果 base64。

use base64::Engine;
use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

// utils.py:31-36
pub const OK_ACCESS_KEY: &str = "OK-ACCESS-KEY";
pub const OK_ACCESS_SIGN: &str = "OK-ACCESS-SIGN";
pub const OK_ACCESS_TIMESTAMP: &str = "OK-ACCESS-TIMESTAMP";
pub const OK_ACCESS_PASSPHRASE: &str = "OK-ACCESS-PASSPHRASE";
/// 模拟盘必须带这个头（utils.py:338-339）
pub const OK_SIMULATED_TRADING: &str = "x-simulated-trading";

/// utils.py:137-143 —— `datetime.utcnow().isoformat("T", "milliseconds") + "Z"`
///
/// 形如 `2026-08-16T09:28:52.302Z`。注意必须是毫秒精度（3 位小数），
/// 多一位或少一位 OKX 都会拒签。
pub fn iso_timestamp_ms() -> String {
    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

/// utils.py:87-88 —— `timestamp + METHOD + request_path + body`
///
/// `request_path` 必须含 querystring，且与实际请求 URL 完全一致。
/// GET 请求 body 为空串。
pub fn pre_hash(timestamp: &str, method: &str, request_path: &str, body: &str) -> String {
    format!(
        "{}{}{}{}",
        timestamp,
        method.to_uppercase(),
        request_path,
        body
    )
}

/// utils.py:81-84 —— base64(hmac_sha256(secret, message))
pub fn sign(message: &str, secret_key: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(secret_key.as_bytes())
        .expect("HMAC accepts keys of any length");
    mac.update(message.as_bytes());
    base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
}

/// 一次性算出请求签名
pub fn sign_request(
    secret_key: &str,
    timestamp: &str,
    method: &str,
    request_path: &str,
    body: &str,
) -> String {
    sign(&pre_hash(timestamp, method, request_path, body), secret_key)
}

/// utils.py:168-180 —— 私有 WS 的 login 帧签名
///
/// 与 REST 不同：message 是 `{timestamp}GET/users/self/verify`，
/// 且 timestamp 用**秒级整数**（utils.py:383 的 `get_local_timestamp()`）。
pub fn sign_ws_login(secret_key: &str, timestamp_secs: i64) -> String {
    sign(
        &format!("{}GET/users/self/verify", timestamp_secs),
        secret_key,
    )
}

/// utils.py:73-78 —— GET 请求的 querystring
///
/// Python 版按 dict 插入顺序拼接（不排序），签名与 URL 用的是同一个字符串，
/// 所以只要调用方顺序固定即可。这里也不排序，保持一致。
pub fn parse_params_to_str(pairs: &[(&str, String)]) -> String {
    if pairs.is_empty() {
        return String::new();
    }
    let joined = pairs
        .iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect::<Vec<_>>()
        .join("&");
    format!("?{}", joined)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 固定向量：等价 Python
    /// ```python
    /// base64.b64encode(hmac.new(b"sec",
    ///     b"2026-08-16T09:28:52.302ZGET/api/v5/trade/order?instId=BTC-USDT",
    ///     hashlib.sha256).digest())
    /// ```
    #[test]
    fn sign_request_vector() {
        let sig = sign_request(
            "sec",
            "2026-08-16T09:28:52.302Z",
            "GET",
            "/api/v5/trade/order?instId=BTC-USDT",
            "",
        );
        assert_eq!(
            sig,
            sign(
                "2026-08-16T09:28:52.302ZGET/api/v5/trade/order?instId=BTC-USDT",
                "sec"
            )
        );
        // base64 of 32-byte digest
        assert_eq!(sig.len(), 44);
        assert!(sig.ends_with('='));
    }

    /// POST 时 body 参与签名
    #[test]
    fn post_body_is_signed() {
        let body = r#"{"instId":"BTC-USDT-SWAP","sz":"1"}"#;
        let sig = sign_request("sec", "2026-01-01T00:00:00.000Z", "POST", "/api/v5/trade/order", body);
        let expect = sign(
            &format!(
                "2026-01-01T00:00:00.000ZPOST/api/v5/trade/order{}",
                body
            ),
            "sec",
        );
        assert_eq!(sig, expect);
        // body 不同则签名不同
        assert_ne!(
            sig,
            sign_request("sec", "2026-01-01T00:00:00.000Z", "POST", "/api/v5/trade/order", "{}")
        );
    }

    /// method 会被转大写后参与签名（utils.py:88 的 str.upper）
    #[test]
    fn method_is_uppercased() {
        let a = pre_hash("T", "get", "/p", "");
        let b = pre_hash("T", "GET", "/p", "");
        assert_eq!(a, b);
        assert_eq!(a, "TGET/p");
    }

    /// timestamp 必须是 ISO8601 毫秒精度 + Z 后缀
    #[test]
    fn timestamp_format_is_iso8601_millis() {
        let ts = iso_timestamp_ms();
        assert!(ts.ends_with('Z'), "got {}", ts);
        // 2026-08-16T09:28:52.302Z == 24 字符
        assert_eq!(ts.len(), 24, "got {}", ts);
        // 毫秒部分恰好 3 位
        let frac = ts.split('.').nth(1).unwrap().trim_end_matches('Z');
        assert_eq!(frac.len(), 3, "got {}", ts);
        // 可被重新解析
        assert!(chrono::DateTime::parse_from_rfc3339(&ts).is_ok(), "got {}", ts);
    }

    /// WS login 签的是固定路径，且用秒级 timestamp
    #[test]
    fn ws_login_signature_vector() {
        let sig = sign_ws_login("sec", 1700000000);
        assert_eq!(sig, sign("1700000000GET/users/self/verify", "sec"));
        assert_ne!(sig, sign_ws_login("sec", 1700000001));
    }

    #[test]
    fn querystring_preserves_order_and_prefixes_question_mark() {
        let s = parse_params_to_str(&[
            ("instId", "BTC-USDT".to_string()),
            ("ordId", "123".to_string()),
        ]);
        assert_eq!(s, "?instId=BTC-USDT&ordId=123");
        assert_eq!(parse_params_to_str(&[]), "");
    }

    #[test]
    fn signature_is_key_sensitive() {
        let a = sign_request("secret-a", "T", "GET", "/p", "");
        let b = sign_request("secret-b", "T", "GET", "/p", "");
        assert_ne!(a, b);
    }
}
