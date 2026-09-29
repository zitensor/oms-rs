//! Load one TradingUnit and its active trade credential from PostgreSQL.

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use tokio_postgres::NoTls;

use crate::config::OmsConfig;

const AAD: &[u8] = b"trading-control:exchange-credential:v1";

pub async fn load_trading_unit(trading_unit_id: &str) -> Result<OmsConfig, String> {
    let database_url = std::env::var("DATABASE_URL")
        .map_err(|_| "DATABASE_URL is required for TradingUnit startup".to_string())?;
    let master_key = std::env::var("OMS_CREDENTIAL_MASTER_KEY")
        .map_err(|_| "OMS_CREDENTIAL_MASTER_KEY is required for TradingUnit startup".to_string())?;

    let (client, connection) = tokio_postgres::connect(&database_url, NoTls)
        .await
        .map_err(|e| format!("cannot connect PostgreSQL: {e}"))?;
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            tracing::error!("PostgreSQL connection error: {}", error);
        }
    });

    let rows = client
        .query(
            r#"
            SELECT tu.id, a.name, a.exchange, a.simulated, a.unified_margin,
                   tu.market_type, tu.spot_mode, tu.margin_mode, tu.broker_code,
                   tu.rest_url, tu.wss_url,
                   k.api_key_ciphertext, k.secret_key_ciphertext,
                   k.pass_phrase_ciphertext
            FROM trading_units tu
            JOIN exchange_accounts a ON a.id = tu.account_id
            JOIN funds f ON f.id = a.fund_id
            JOIN exchange_api_keys k
              ON k.account_id = a.id
             AND k.key_type = 'TRADE'
             AND k.status = 'ACTIVE'
            WHERE tu.id = $1
              AND tu.status = 'ENABLED'
              AND a.status = 'ENABLED'
              AND f.status = 'ENABLED'
            "#,
            &[&trading_unit_id],
        )
        .await
        .map_err(|e| format!("cannot load TradingUnit: {e}"))?;

    if rows.is_empty() {
        return Err(format!(
            "TradingUnit {trading_unit_id} is missing, disabled, or has no ACTIVE trade key"
        ));
    }
    if rows.len() != 1 {
        return Err(format!(
            "TradingUnit {trading_unit_id} resolved multiple ACTIVE trade keys"
        ));
    }
    let row = &rows[0];
    let exchange: String = row.get("exchange");
    let market_type: String = row.get("market_type");
    let spot_mode: String = row.get("spot_mode");
    let product_type = adapter_product_type(&exchange, &market_type, &spot_mode)?;

    Ok(OmsConfig {
        ip: "0.0.0.0".to_string(),
        port: 8000,
        account: row.get("name"),
        exchange,
        product_type,
        simulated: row.get("simulated"),
        api_key: decrypt(row.get("api_key_ciphertext"), &master_key)?,
        secret_key: decrypt(row.get("secret_key_ciphertext"), &master_key)?,
        pass_phrase: decrypt(row.get("pass_phrase_ciphertext"), &master_key)?,
        log_level: 20,
        log_file: None,
        log_stream: true,
        margin_mode: row.get::<_, String>("margin_mode").to_lowercase(),
        broker_code: row.get("broker_code"),
        uni_account: row.get("unified_margin"),
        rest_url: row.get("rest_url"),
        wss_url: row.get("wss_url"),
    })
}

fn adapter_product_type(
    exchange: &str,
    market_type: &str,
    spot_mode: &str,
) -> Result<String, String> {
    let product = match (exchange, market_type, spot_mode) {
        ("bybit", "SPOT", "MARGIN") => "margin",
        ("bybit", "SPOT", _) => "spot",
        ("bybit", "SWAP", _) => "linear",
        ("binance", "SPOT", "MARGIN") => "margin",
        ("binance", "SPOT", _) => "spot",
        ("binance", "SWAP", _) => "swap",
        ("binance", "FUTURE", _) => "fut",
        ("kucoin", "SPOT", _) => "spot",
        ("kucoin", "SWAP" | "FUTURE", _) => "fut",
        ("okex", "SPOT", _) => "spot",
        ("okex", "SWAP", _) => "swap",
        ("okex", "FUTURE", _) => "fut",
        ("okex", "OPTION", _) => "option",
        _ => {
            return Err(format!(
                "unsupported TradingUnit mapping: {exchange}/{market_type}/{spot_mode}"
            ))
        }
    };
    Ok(product.to_string())
}

fn decrypt(ciphertext: String, encoded_key: &str) -> Result<String, String> {
    if ciphertext.is_empty() {
        return Ok(String::new());
    }
    let encoded = ciphertext
        .strip_prefix("v1:")
        .ok_or_else(|| "unsupported credential ciphertext version".to_string())?;
    let payload = STANDARD
        .decode(encoded)
        .map_err(|e| format!("invalid credential ciphertext: {e}"))?;
    if payload.len() < 12 + 16 {
        return Err("credential ciphertext is too short".to_string());
    }
    let key = STANDARD
        .decode(encoded_key)
        .map_err(|e| format!("invalid credential master key: {e}"))?;
    if key.len() != 32 {
        return Err("credential master key must decode to 32 bytes".to_string());
    }
    let cipher =
        Aes256Gcm::new_from_slice(&key).map_err(|_| "invalid credential master key".to_string())?;
    let plaintext = cipher
        .decrypt(
            Nonce::from_slice(&payload[..12]),
            aes_gcm::aead::Payload {
                msg: &payload[12..],
                aad: AAD,
            },
        )
        .map_err(|_| "cannot decrypt exchange credential".to_string())?;
    String::from_utf8(plaintext).map_err(|_| "credential is not valid UTF-8".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binance_margin_is_explicitly_distinct_from_cash() {
        assert_eq!(
            adapter_product_type("binance", "SPOT", "MARGIN").unwrap(),
            "margin"
        );
        assert_eq!(
            adapter_product_type("binance", "SPOT", "CASH").unwrap(),
            "spot"
        );
    }

    #[test]
    fn maps_canonical_products() {
        assert_eq!(
            adapter_product_type("bybit", "SPOT", "MARGIN").unwrap(),
            "margin"
        );
        assert_eq!(
            adapter_product_type("bybit", "SWAP", "CASH").unwrap(),
            "linear"
        );
        assert_eq!(
            adapter_product_type("kucoin", "SWAP", "CASH").unwrap(),
            "fut"
        );
        assert_eq!(
            adapter_product_type("okex", "OPTION", "CASH").unwrap(),
            "option"
        );
        assert!(adapter_product_type("bybit", "OPTION", "CASH").is_err());
    }

    #[test]
    fn decrypts_python_aes_gcm_envelope() {
        let encoded_key = "a2tra2tra2tra2tra2tra2tra2tra2tra2tra2tra2s=";
        let ciphertext = "v1:bm5ubm5ubm5ubm5u616EwnTAqK8tSH4h+WwWl/o3V6AFfcxD62zm9A==";
        assert_eq!(
            decrypt(ciphertext.to_string(), encoded_key).unwrap(),
            "secret-value"
        );
    }
}
