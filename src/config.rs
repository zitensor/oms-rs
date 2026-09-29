//! OMS 配置，字段对齐 Nacos 上 OMS_* dataId 的 JSON 结构。
//!
//! 生产快照参考 infrastructure/nacos-data/snapshot/OMS_BYBIT_MX_LINEAR_6017+DEFAULT_GROUP+public

use serde::Deserialize;

// ── Bybit URL (constants.py:117-129) ─────────────────────────────────
pub const REST_API_BYBIT: &str = "https://api.bybit.com";
pub const WSS_API_BYBIT_PRI: &str = "wss://stream.bybit.com/v5/private";
// Nacos 中的 `simulated=true` 账号来自 Bybit 主站的 Demo Trading。
// Demo key 与 Testnet key 隔离，必须使用 api-demo / stream-demo 域名。
pub const SIMULATED_REST_API_BYBIT: &str = "https://api-demo.bybit.com";
pub const SIMULATED_WSS_API_BYBIT_PRI: &str = "wss://stream-demo.bybit.com/v5/private";

// ── KuCoin URL (constants.py:137-138) ────────────────────────────────
pub const REST_API_FUT_KUCOIN: &str = "https://api-futures.kucoin.com";
pub const REST_API_SPOT_KUCOIN: &str = "https://api.kucoin.com";

// ── OKEX URL (constants.py:92-100) ───────────────────────────────────
//
// OKX 已停用 aws.okx.com；Global 生产 REST 使用官方推荐域名。
pub const REST_API_OKEX: &str = "https://openapi.okx.com";
pub const WSS_API_OKEX_PRI: &str = "wss://ws.okx.com:8443/ws/v5/private";
pub const SIMULATED_REST_API_OKEX: &str = "https://www.okx.com";
pub const SIMULATED_WSS_API_OKEX_PRI: &str = "wss://wspap.okx.com:8443/ws/v5/private?brokerId=9999";

// ── Binance URL (constants.py:66-84) ────────────────────────────────
pub const REST_API_SPOT_BINANCE: &str = "https://api.binance.com";
pub const REST_API_SWAP_BINANCE: &str = "https://fapi.binance.com";
pub const REST_API_FUT_BINANCE: &str = "https://dapi.binance.com";
pub const REST_API_PM_BINANCE: &str = "https://papi.binance.com";
// Binance Demo Trading key 与旧 Spot Testnet key 隔离。
pub const SIMULATED_REST_API_SPOT_BINANCE: &str = "https://demo-api.binance.com";
pub const SIMULATED_REST_API_DERIVATIVES_BINANCE: &str = "https://testnet.binancefuture.com";

/// Spot listenKey 已退役；现货私有流改走 WebSocket API 签名订阅。
pub const WSS_API_SPOT_BINANCE: &str = "wss://ws-api.binance.com:443/ws-api/v3";
pub const WSS_API_SWAP_BINANCE: &str = "wss://fstream.binance.com";
pub const WSS_API_FUT_BINANCE: &str = "wss://dstream.binance.com";
pub const WSS_API_PM_BINANCE: &str = "wss://fstream.binance.com/pm";
pub const SIMULATED_WSS_API_SPOT_BINANCE: &str = "wss://demo-ws-api.binance.com/ws-api/v3";
pub const SIMULATED_WSS_API_SWAP_BINANCE: &str = "wss://stream.binancefuture.com";
pub const SIMULATED_WSS_API_FUT_BINANCE: &str = "wss://dstream.binancefuture.com";

/// 与 Python 版 `cfg` dict 一一对应。
#[derive(Debug, Clone, Deserialize)]
pub struct OmsConfig {
    #[serde(default = "default_ip")]
    pub ip: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default)]
    pub account: String,
    /// "bybit" | "kucoin" | "okex" | "binance"
    pub exchange: String,
    /// bybit: spot/linear/margin；kucoin: spot/fut；binance: spot/margin/swap/fut
    pub product_type: String,
    #[serde(default)]
    pub simulated: bool,

    pub api_key: String,
    pub secret_key: String,
    #[serde(default)]
    pub pass_phrase: String,

    /// Python logging 数值：10=DEBUG 20=INFO 30=WARNING 40=ERROR
    #[serde(default = "default_log_level")]
    pub log_level: u32,
    #[serde(default)]
    pub log_file: Option<String>,
    #[serde(default)]
    pub log_stream: bool,

    /// KuCoin fut 全仓/逐仓，默认 cross（client.py:308 取值后 .upper()）
    #[serde(default = "default_margin_mode")]
    pub margin_mode: String,

    /// OKEX 的 broker 返佣码，写入下单参数的 tag（okex/client.py:107-109）
    #[serde(default)]
    pub broker_code: Option<String>,

    /// Binance 统一账户。Python 版在同一 binance adapter 中用此开关切换
    /// `/papi` 的 margin/UM 端点。
    #[serde(default)]
    pub uni_account: bool,

    /// 覆盖 REST base url，缺省按 exchange + simulated 推导
    #[serde(default)]
    pub rest_url: Option<String>,
    /// 覆盖私有 WS url
    #[serde(default)]
    pub wss_url: Option<String>,
}

fn default_ip() -> String {
    "0.0.0.0".to_string()
}

fn default_port() -> u16 {
    8000
}

fn default_log_level() -> u32 {
    20
}

fn default_margin_mode() -> String {
    "cross".to_string()
}

impl OmsConfig {
    pub fn from_json_str(s: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(s)
    }

    /// Python logging 数值 -> tracing filter 字符串
    pub fn tracing_level(&self) -> &'static str {
        match self.log_level {
            0..=10 => "debug",
            11..=20 => "info",
            21..=30 => "warn",
            _ => "error",
        }
    }

    pub fn rest_base_url(&self) -> String {
        if let Some(u) = &self.rest_url {
            return u.clone();
        }
        match self.exchange.to_lowercase().as_str() {
            "bybit" => {
                if self.simulated {
                    SIMULATED_REST_API_BYBIT.to_string()
                } else {
                    REST_API_BYBIT.to_string()
                }
            }
            "kucoin" => {
                // fut 与 spot 走不同域名 (constants.py:137-138)
                if self.product_type == crate::constants::PRODUCT_KUCOIN_FUT {
                    REST_API_FUT_KUCOIN.to_string()
                } else {
                    REST_API_SPOT_KUCOIN.to_string()
                }
            }
            // 模拟盘用主站域名，Global 生产用 openapi 域名。
            "okex" | "okx" => {
                if self.simulated {
                    SIMULATED_REST_API_OKEX.to_string()
                } else {
                    REST_API_OKEX.to_string()
                }
            }
            "binance" => {
                if self.uni_account {
                    REST_API_PM_BINANCE.to_string()
                } else if self.simulated {
                    match self.product_type.as_str() {
                        crate::constants::PRODUCT_BINANCE_SPOT => {
                            SIMULATED_REST_API_SPOT_BINANCE.to_string()
                        }
                        _ => SIMULATED_REST_API_DERIVATIVES_BINANCE.to_string(),
                    }
                } else {
                    match self.product_type.as_str() {
                        crate::constants::PRODUCT_BINANCE_SPOT
                        | crate::constants::PRODUCT_BINANCE_MARGIN => {
                            REST_API_SPOT_BINANCE.to_string()
                        }
                        crate::constants::PRODUCT_BINANCE_SWAP => REST_API_SWAP_BINANCE.to_string(),
                        crate::constants::PRODUCT_BINANCE_FUT => REST_API_FUT_BINANCE.to_string(),
                        other => panic!("unsupported Binance product_type: {}", other),
                    }
                }
            }
            other => panic!("unsupported exchange: {}", other),
        }
    }

    /// Bybit 与 OKEX 用；KuCoin 的 WS 端点由 bullet-private 动态下发。
    pub fn wss_private_url(&self) -> String {
        if let Some(u) = &self.wss_url {
            return u.clone();
        }
        match self.exchange.to_lowercase().as_str() {
            "okex" | "okx" => {
                if self.simulated {
                    SIMULATED_WSS_API_OKEX_PRI.to_string()
                } else {
                    WSS_API_OKEX_PRI.to_string()
                }
            }
            "binance" => {
                if self.uni_account {
                    WSS_API_PM_BINANCE.to_string()
                } else if self.simulated {
                    match self.product_type.as_str() {
                        crate::constants::PRODUCT_BINANCE_SPOT => {
                            SIMULATED_WSS_API_SPOT_BINANCE.to_string()
                        }
                        crate::constants::PRODUCT_BINANCE_SWAP => {
                            SIMULATED_WSS_API_SWAP_BINANCE.to_string()
                        }
                        crate::constants::PRODUCT_BINANCE_FUT => {
                            SIMULATED_WSS_API_FUT_BINANCE.to_string()
                        }
                        other => panic!("unsupported Binance product_type: {}", other),
                    }
                } else {
                    match self.product_type.as_str() {
                        crate::constants::PRODUCT_BINANCE_SPOT
                        | crate::constants::PRODUCT_BINANCE_MARGIN => {
                            WSS_API_SPOT_BINANCE.to_string()
                        }
                        crate::constants::PRODUCT_BINANCE_SWAP => WSS_API_SWAP_BINANCE.to_string(),
                        crate::constants::PRODUCT_BINANCE_FUT => WSS_API_FUT_BINANCE.to_string(),
                        other => panic!("unsupported Binance product_type: {}", other),
                    }
                }
            }
            _ => {
                if self.simulated {
                    SIMULATED_WSS_API_BYBIT_PRI.to_string()
                } else {
                    WSS_API_BYBIT_PRI.to_string()
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 生产快照 OMS_BYBIT_MX_LINEAR_6017 的结构（凭据已替换为假值）
    #[test]
    fn parses_bybit_linear_snapshot() {
        let raw = r#"{
            "ip":"0.0.0.0",
            "port":6017,
            "account":"",
            "exchange":"bybit",
            "product_type":"linear",
            "simulated": false,
            "api_key":"EXAMPLE_API_KEY",
            "secret_key":"EXAMPLE_SECRET_KEY",
            "log_level":20,
            "log_file":"/home/ec2-user/log/oms/wssServer_bybit_mx_linear_6017.log",
            "log_stream":true
        }"#;
        let cfg = OmsConfig::from_json_str(raw).unwrap();
        assert_eq!(cfg.port, 6017);
        assert_eq!(cfg.exchange, "bybit");
        assert_eq!(cfg.product_type, "linear");
        assert!(!cfg.simulated);
        assert_eq!(cfg.rest_base_url(), REST_API_BYBIT);
        assert_eq!(cfg.wss_private_url(), WSS_API_BYBIT_PRI);
        assert_eq!(cfg.tracing_level(), "info");
        // pass_phrase 缺省应为空串而非报错
        assert_eq!(cfg.pass_phrase, "");
    }

    /// 生产快照 OMS_KUCOIN_QDSK_FUT_8620 的结构（凭据已替换为假值）
    #[test]
    fn parses_kucoin_fut_snapshot() {
        let raw = r#"{
            "ip":"0.0.0.0",
            "port":8620,
            "account":"",
            "exchange":"kucoin",
            "product_type":"fut",
            "simulated": false,
            "api_key" : "EXAMPLE_API_KEY",
            "secret_key" : "EXAMPLE_SECRET_KEY",
            "pass_phrase" : "EXAMPLE_PASSPHRASE",
            "log_level":20,
            "log_file":"/home/ec2-user/log/oms/wssServer_kucoin_mm_fut_8620.log",
            "log_stream":true
        }"#;
        let cfg = OmsConfig::from_json_str(raw).unwrap();
        assert_eq!(cfg.port, 8620);
        assert_eq!(cfg.product_type, "fut");
        assert_eq!(cfg.rest_base_url(), REST_API_FUT_KUCOIN);
        assert_eq!(cfg.margin_mode, "cross");
    }

    #[test]
    fn kucoin_spot_uses_spot_domain() {
        let raw = r#"{"port":8623,"exchange":"kucoin","product_type":"spot",
                      "api_key":"k","secret_key":"s","pass_phrase":"p"}"#;
        let cfg = OmsConfig::from_json_str(raw).unwrap();
        assert_eq!(cfg.rest_base_url(), REST_API_SPOT_KUCOIN);
    }

    #[test]
    fn bybit_simulated_uses_demo_trading() {
        let raw = r#"{"port":6017,"exchange":"bybit","product_type":"linear",
                      "simulated":true,"api_key":"k","secret_key":"s"}"#;
        let cfg = OmsConfig::from_json_str(raw).unwrap();
        assert_eq!(cfg.rest_base_url(), SIMULATED_REST_API_BYBIT);
        assert_eq!(cfg.wss_private_url(), SIMULATED_WSS_API_BYBIT_PRI);
    }

    /// OKEX 生产走 aws 域名，模拟盘走主站域名
    #[test]
    fn okex_urls_switch_on_simulated() {
        let raw = r#"{"port":6500,"exchange":"okex","product_type":"swap",
                      "api_key":"k","secret_key":"s","pass_phrase":"p"}"#;
        let cfg = OmsConfig::from_json_str(raw).unwrap();
        assert_eq!(cfg.rest_base_url(), REST_API_OKEX);
        assert_eq!(cfg.wss_private_url(), WSS_API_OKEX_PRI);

        let raw_sim = r#"{"port":6500,"exchange":"okex","product_type":"swap",
                          "simulated":true,"api_key":"k","secret_key":"s","pass_phrase":"p"}"#;
        let sim = OmsConfig::from_json_str(raw_sim).unwrap();
        assert_eq!(sim.rest_base_url(), SIMULATED_REST_API_OKEX);
        assert_eq!(sim.wss_private_url(), SIMULATED_WSS_API_OKEX_PRI);
    }

    /// exchange 名允许写 okx（constants.py 里 EX_NAME_OKX = 'OKEX'，
    /// 但 mds-rs 用 "OKEX" | "OKX" 两种都收，这里保持宽容）
    #[test]
    fn okx_alias_is_accepted() {
        let raw = r#"{"port":6500,"exchange":"okx","product_type":"spot",
                      "api_key":"k","secret_key":"s","pass_phrase":"p"}"#;
        let cfg = OmsConfig::from_json_str(raw).unwrap();
        assert_eq!(cfg.rest_base_url(), REST_API_OKEX);
        assert_eq!(cfg.wss_private_url(), WSS_API_OKEX_PRI);
    }

    /// broker_code 可选，缺省为 None（不写 tag 参数）
    #[test]
    fn broker_code_is_optional() {
        let raw = r#"{"port":6500,"exchange":"okex","product_type":"swap",
                      "api_key":"k","secret_key":"s","pass_phrase":"p"}"#;
        assert!(OmsConfig::from_json_str(raw).unwrap().broker_code.is_none());

        let raw2 = r#"{"port":6500,"exchange":"okex","product_type":"swap",
                       "api_key":"k","secret_key":"s","pass_phrase":"p",
                       "broker_code":"abc123"}"#;
        assert_eq!(
            OmsConfig::from_json_str(raw2)
                .unwrap()
                .broker_code
                .as_deref(),
            Some("abc123")
        );
    }

    #[test]
    fn binance_classic_urls_follow_product_and_simulated() {
        let cases = [
            ("spot", REST_API_SPOT_BINANCE, WSS_API_SPOT_BINANCE),
            ("swap", REST_API_SWAP_BINANCE, WSS_API_SWAP_BINANCE),
            ("fut", REST_API_FUT_BINANCE, WSS_API_FUT_BINANCE),
        ];
        for (product, rest, wss) in cases {
            let raw = format!(
                r#"{{"port":6100,"exchange":"binance","product_type":"{}",
                     "api_key":"k","secret_key":"s"}}"#,
                product
            );
            let cfg = OmsConfig::from_json_str(&raw).unwrap();
            assert_eq!(cfg.rest_base_url(), rest, "product {}", product);
            assert_eq!(cfg.wss_private_url(), wss, "product {}", product);
        }

        let spot = OmsConfig::from_json_str(
            r#"{"port":6100,"exchange":"binance","product_type":"spot",
                 "simulated":true,"api_key":"k","secret_key":"s"}"#,
        )
        .unwrap();
        assert_eq!(spot.rest_base_url(), SIMULATED_REST_API_SPOT_BINANCE);
        assert_eq!(spot.wss_private_url(), SIMULATED_WSS_API_SPOT_BINANCE);

        let fut = OmsConfig::from_json_str(
            r#"{"port":6100,"exchange":"binance","product_type":"fut",
                 "simulated":true,"api_key":"k","secret_key":"s"}"#,
        )
        .unwrap();
        assert_eq!(fut.rest_base_url(), SIMULATED_REST_API_DERIVATIVES_BINANCE);
        assert_eq!(fut.wss_private_url(), SIMULATED_WSS_API_FUT_BINANCE);
    }

    #[test]
    fn binance_unified_account_uses_portfolio_endpoints() {
        let cfg = OmsConfig::from_json_str(
            r#"{"port":6100,"exchange":"binance","product_type":"swap",
                 "uni_account":true,"api_key":"k","secret_key":"s"}"#,
        )
        .unwrap();
        assert_eq!(cfg.rest_base_url(), REST_API_PM_BINANCE);
        assert_eq!(cfg.wss_private_url(), WSS_API_PM_BINANCE);
    }
}
