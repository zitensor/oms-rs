//! Binance HMAC-SHA256 signing.
//!
//! REST signs the exact URL-encoded query string. Spot WebSocket API signed
//! requests sort parameters by name before signing.

use std::collections::BTreeMap;

use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

pub fn hmac_hex(secret: &str, payload: &str) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(payload.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// Encode in the supplied order; the returned bytes are used both in the URL
/// and as the signature payload.
pub fn encode_query(params: &[(String, String)]) -> String {
    params
        .iter()
        .map(|(key, value)| {
            format!(
                "{}={}",
                urlencoding::encode(key),
                urlencoding::encode(value)
            )
        })
        .collect::<Vec<_>>()
        .join("&")
}

pub fn sign_rest(secret: &str, params: &[(String, String)]) -> (String, String) {
    let query = encode_query(params);
    let signature = hmac_hex(secret, &query);
    (query, signature)
}

/// WebSocket API security signs alphabetically sorted `key=value` pairs,
/// excluding the signature itself.
pub fn sign_ws_params(secret: &str, params: &BTreeMap<String, String>) -> String {
    let payload = params
        .iter()
        .map(|(key, value)| format!("{}={}", key, value))
        .collect::<Vec<_>>()
        .join("&");
    hmac_hex(secret, &payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_matches_standard_sha256_vector() {
        assert_eq!(
            hmac_hex("key", "The quick brown fox jumps over the lazy dog"),
            "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        );
    }

    #[test]
    fn rest_signature_uses_exact_encoded_query() {
        let params = vec![
            ("symbol".into(), "BTC USDT".into()),
            ("timestamp".into(), "1700000000000".into()),
        ];
        let (query, sig) = sign_rest("secret", &params);
        assert_eq!(query, "symbol=BTC%20USDT&timestamp=1700000000000");
        assert_eq!(sig, hmac_hex("secret", &query));
    }

    #[test]
    fn websocket_params_are_sorted_before_signing() {
        let mut params = BTreeMap::new();
        params.insert("timestamp".into(), "1700000000000".into());
        params.insert("apiKey".into(), "key".into());
        assert_eq!(
            sign_ws_params("secret", &params),
            hmac_hex("secret", "apiKey=key&timestamp=1700000000000")
        );
    }
}
