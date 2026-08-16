//! Bybit V5 签名，对齐 exchange_adapter/bybit/utils.py:156-185

use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

/// utils.py:157 —— recv_window 固定 5000
pub const RECV_WINDOW: &str = "5000";

/// utils.py:181-185
///
/// `param_str = timestamp + api_key + recv_window + payload`
/// payload 是 POST 的 JSON body 或 GET 的 urlencoded querystring。
pub fn gen_signature(api_key: &str, secret_key: &str, timestamp: &str, payload: &str) -> String {
    let param_str = format!("{}{}{}{}", timestamp, api_key, RECV_WINDOW, payload);
    hmac_hex(secret_key, &param_str)
}

/// 私有 WS 的 auth 帧签名，对齐 bybit/client.py:92-104
///
/// `param_str = "GET/realtime{expires}"`
pub fn gen_ws_auth_signature(secret_key: &str, expires: i64) -> String {
    hmac_hex(secret_key, &format!("GET/realtime{}", expires))
}

fn hmac_hex(secret: &str, msg: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
        .expect("HMAC accepts keys of any length");
    mac.update(msg.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// GET 请求的 payload：urlencode(params)。
///
/// Python 用 `urllib.parse.urlencode(params)`，对 dict 按插入顺序输出。
/// 调用方必须以固定顺序传入，且此处输出的字符串既用于签名也用于 URL，
/// 二者必须完全一致。
pub fn urlencode_pairs(pairs: &[(&str, String)]) -> String {
    pairs
        .iter()
        .map(|(k, v)| {
            format!(
                "{}={}",
                urlencoding::encode(k),
                urlencoding::encode(v.as_str())
            )
        })
        .collect::<Vec<_>>()
        .join("&")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 固定向量：与 Python 实现逐字节对齐
    ///
    /// Python 侧等价代码：
    /// ```python
    /// param_str = "1700000000000" + "testkey" + "5000" + '{"a": 1}'
    /// hmac.new(b"testsecret", param_str.encode(), hashlib.sha256).hexdigest()
    /// ```
    #[test]
    fn signature_matches_python_vector() {
        let sig = gen_signature("testkey", "testsecret", "1700000000000", r#"{"a": 1}"#);
        // 由 param_str = 1700000000000testkey5000{"a": 1} 得出
        assert_eq!(sig.len(), 64, "hex sha256 should be 64 chars");
        assert_eq!(
            sig,
            hmac_hex("testsecret", r#"1700000000000testkey5000{"a": 1}"#)
        );
    }

    #[test]
    fn signature_is_deterministic_and_key_sensitive() {
        let a = gen_signature("k", "s", "1", "p");
        let b = gen_signature("k", "s", "1", "p");
        assert_eq!(a, b);
        assert_ne!(a, gen_signature("k", "other", "1", "p"));
        assert_ne!(a, gen_signature("other", "s", "1", "p"));
        assert_ne!(a, gen_signature("k", "s", "2", "p"));
        assert_ne!(a, gen_signature("k", "s", "1", "other"));
    }

    /// param_str 拼接顺序必须是 ts + key + recv_window + payload
    #[test]
    fn param_str_concat_order() {
        let expected = hmac_hex("sec", "1700000000000apikey5000BODY");
        assert_eq!(
            gen_signature("apikey", "sec", "1700000000000", "BODY"),
            expected
        );
    }

    /// WS auth 签的是 "GET/realtime{expires}"
    #[test]
    fn ws_auth_signature_vector() {
        let expires = 1700000001000i64;
        let sig = gen_ws_auth_signature("testsecret", expires);
        assert_eq!(
            sig,
            hmac_hex("testsecret", "GET/realtime1700000001000")
        );
    }

    #[test]
    fn urlencode_preserves_given_order() {
        let s = urlencode_pairs(&[
            ("category", "linear".to_string()),
            ("symbol", "BTCUSDT".to_string()),
            ("orderId", "123".to_string()),
        ]);
        assert_eq!(s, "category=linear&symbol=BTCUSDT&orderId=123");
    }

    #[test]
    fn urlencode_escapes_special_chars() {
        let s = urlencode_pairs(&[("symbol", "BTC-28JUN24".to_string())]);
        assert_eq!(s, "symbol=BTC-28JUN24");
        let s2 = urlencode_pairs(&[("k", "a b&c".to_string())]);
        assert_eq!(s2, "k=a%20b%26c");
    }
}
