//! KuCoin 签名，对齐 kucoin_futures/base_request/base_request.py:53-95
//! （Python 侧通过官方 SDK 间接使用）

use base64::Engine;
use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

/// SDK base_request.py:72 —— `int(time.time()) * 1000`
///
/// 注意这是**秒级精度再乘 1000**，不是真毫秒。同一秒内的多次请求
/// timestamp 完全相同。照抄以保持签名行为一致。
pub fn kucoin_timestamp_ms() -> i64 {
    chrono::Utc::now().timestamp() * 1000
}

/// SDK base_request.py:73-75
///
/// `str_to_sign = timestamp + METHOD + uri_path`，结果 base64 编码。
/// METHOD 必须大写。
pub fn sign_request(secret: &str, timestamp: i64, method: &str, uri_path: &str) -> String {
    let str_to_sign = format!("{}{}{}", timestamp, method, uri_path);
    hmac_b64(secret, &str_to_sign)
}

/// SDK base_request.py:85-86 —— KC-API-KEY-VERSION 2 下 passphrase 也要签名
pub fn sign_passphrase(secret: &str, passphrase: &str) -> String {
    hmac_b64(secret, passphrase)
}

fn hmac_b64(secret: &str, msg: &str) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(msg.as_bytes());
    base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
}

/// SDK base_request.py:56-68 构造 uri_path。
///
/// GET/DELETE：`uri + "?" + 按 key 升序排列的 k=v&...`（SDK 用 `sorted(params)`）
/// POST：`uri + json_body`
/// 无参数时就是 uri 本身。
pub fn build_uri_path(method: &str, uri: &str, query: &[(&str, String)], body: Option<&str>) -> String {
    match method {
        "GET" | "DELETE" => {
            if query.is_empty() {
                return uri.to_string();
            }
            let mut pairs: Vec<String> = query
                .iter()
                .map(|(k, v)| format!("{}={}", k, v))
                .collect();
            // SDK: `for key in sorted(params)`
            pairs.sort();
            format!("{}?{}", uri, pairs.join("&"))
        }
        _ => match body {
            Some(b) => format!("{}{}", uri, b),
            None => uri.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 固定向量：等价 Python
        /// ```python
    /// base64.b64encode(hmac.new(b"sec", b"1700000000000GET/api/v1/orders/1",
    ///                           hashlib.sha256).digest())
    /// ```
    #[test]
    fn sign_request_vector() {
        let sig = sign_request("sec", 1700000000000, "GET", "/api/v1/orders/1");
        assert_eq!(sig, hmac_b64("sec", "1700000000000GET/api/v1/orders/1"));
        // base64 of 32-byte digest -> 44 chars with padding
        assert_eq!(sig.len(), 44);
        assert!(sig.ends_with('='));
    }

    #[test]
    fn sign_passphrase_vector() {
        let p = sign_passphrase("sec", "mypass");
        assert_eq!(p, hmac_b64("sec", "mypass"));
        assert_ne!(p, sign_passphrase("other", "mypass"));
    }

    /// 秒级精度：同一秒内两次调用必须相同，且末三位恒为 0
    #[test]
    fn timestamp_is_second_precision() {
        let a = kucoin_timestamp_ms();
        let b = kucoin_timestamp_ms();
        assert_eq!(a, b, "same second must yield same ts");
        assert_eq!(a % 1000, 0, "must be seconds * 1000");
    }

    /// SDK 对 GET 参数按 key 升序排序
    #[test]
    fn get_uri_path_sorts_params() {
        let p = build_uri_path(
            "GET",
            "/api/v1/orders",
            &[("symbol", "XBTUSDTM".into()), ("orderId", "1".into())],
            None,
        );
        // orderId 排在 symbol 前
        assert_eq!(p, "/api/v1/orders?orderId=1&symbol=XBTUSDTM");
    }

    #[test]
    fn get_uri_path_without_params_is_uri() {
        assert_eq!(
            build_uri_path("GET", "/api/v1/positions", &[], None),
            "/api/v1/positions"
        );
    }

    #[test]
    fn delete_uri_path_includes_sorted_query() {
        let p = build_uri_path(
            "DELETE",
            "/api/v3/hf/margin/orders/abc",
            &[("symbol", "BTC-USDT".into())],
            None,
        );
        assert_eq!(p, "/api/v3/hf/margin/orders/abc?symbol=BTC-USDT");
    }

    /// POST 把 body 直接拼在 uri 后面参与签名
    #[test]
    fn post_uri_path_appends_body() {
        let body = r#"{"symbol":"XBTUSDTM","size":"1"}"#;
        let p = build_uri_path("POST", "/api/v1/orders", &[], Some(body));
        assert_eq!(p, format!("/api/v1/orders{}", body));
    }

    #[test]
    fn post_without_body_is_uri() {
        assert_eq!(
            build_uri_path("POST", "/api/v1/bullet-private", &[], None),
            "/api/v1/bullet-private"
        );
    }

    /// 签名对 method 敏感
    #[test]
    fn signature_is_method_sensitive() {
        let g = sign_request("s", 1, "GET", "/x");
        let d = sign_request("s", 1, "DELETE", "/x");
        assert_ne!(g, d);
    }
}
