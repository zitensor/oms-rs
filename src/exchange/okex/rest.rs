//! OKX V5 REST，对齐 exchange_adapter/okex/{client,utils}.py

use serde_json::{json, Value};
use tracing::{error, info, warn};

use super::sign::{
    iso_timestamp_ms, parse_params_to_str, sign_request, OK_ACCESS_KEY, OK_ACCESS_PASSPHRASE,
    OK_ACCESS_SIGN, OK_ACCESS_TIMESTAMP, OK_SIMULATED_TRADING,
};
use super::wss::format_order_info;
use crate::constants::{okex_is_contract, OKEX_INSTRUMENT_SPOT};
use crate::core::order::Order;
use crate::exchange::http::client;
use crate::exchange::types::{AdapterError, CancelOutcome, OrderUpdate};

// utils.py:41-45
pub const OKEX_API_ORDER: &str = "/api/v5/trade/order";
pub const OKEX_API_CANCEL_ORDER: &str = "/api/v5/trade/cancel-order";
pub const OKEX_ACCOUNT_CONFIG: &str = "/api/v5/account/config";

pub struct OkexRest {
    base_url: String,
    api_key: String,
    secret_key: String,
    pass_phrase: String,
    simulated: bool,
    /// spot / swap / futures / option
    instrument_type: String,
    broker_code: Option<String>,
    /// 净持仓模式下 posSide 必须传 "net"（client.py:115-118）
    net_mode: bool,
}

impl OkexRest {
    pub fn new(
        base_url: String,
        api_key: String,
        secret_key: String,
        pass_phrase: String,
        simulated: bool,
        instrument_type: String,
        broker_code: Option<String>,
    ) -> Self {
        Self {
            base_url,
            api_key,
            secret_key,
            pass_phrase,
            simulated,
            instrument_type,
            broker_code,
            net_mode: false,
        }
    }

    pub fn instrument_type(&self) -> &str {
        &self.instrument_type
    }

    pub fn net_mode(&self) -> bool {
        self.net_mode
    }

    /// client.py:99-105 —— 启动时探测持仓模式。
    /// 失败只记日志（Python 亦如此），net_mode 保持 false。
    pub async fn detect_net_mode(&mut self) {
        match self.get(OKEX_ACCOUNT_CONFIG, &[]).await {
            Ok(data) => {
                let mode = data
                    .as_array()
                    .and_then(|a| a.first())
                    .and_then(|c| c.get("posMode"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                self.net_mode = mode == "net_mode";
                info!("okex posMode={} net_mode={}", mode, self.net_mode);
            }
            Err(e) => warn!("cannot get account config: {}", e),
        }
    }

    /// utils.py:324-358 的 api_key_request
    ///
    /// 返回 `data` 字段内容（code == "0"），否则 Err。
    async fn request(
        &self,
        method: &str,
        path: &str,
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> Result<Value, AdapterError> {
        // GET 的 querystring 要拼进 request_path 一起签名（utils.py:325-326）
        let request_path = format!("{}{}", path, parse_params_to_str(query));
        let body_str = body.map(|b| b.to_string()).unwrap_or_default();
        let ts = iso_timestamp_ms();
        let sig = sign_request(&self.secret_key, &ts, method, &request_path, &body_str);

        let url = format!("{}{}", self.base_url, request_path);
        let mut req = match method {
            "GET" => client().get(url),
            _ => client().post(url),
        }
        .header("Content-Type", "application/json")
        .header(OK_ACCESS_KEY, &self.api_key)
        .header(OK_ACCESS_SIGN, sig)
        .header(OK_ACCESS_TIMESTAMP, &ts)
        .header(OK_ACCESS_PASSPHRASE, &self.pass_phrase);

        if self.simulated {
            req = req.header(OK_SIMULATED_TRADING, "1");
        }
        if !body_str.is_empty() {
            req = req.body(body_str);
        }

        let resp = req.send().await?;
        let status = resp.status();
        let text = resp.text().await?;

        if !status.is_success() {
            error!("okex http {} body {}", status, text);
            return Err(AdapterError::Http(format!("{}-{}", status, text)));
        }

        let parsed: Value = serde_json::from_str(&text)
            .map_err(|e| AdapterError::Parse(format!("{}: {}", e, text)))?;

        match parsed.get("code").and_then(|v| v.as_str()) {
            Some("0") => Ok(parsed.get("data").cloned().unwrap_or(Value::Null)),
            _ => Err(AdapterError::Exchange(first_error_message(&parsed))),
        }
    }

    async fn get(&self, path: &str, query: &[(&str, String)]) -> Result<Value, AdapterError> {
        self.request("GET", path, query, None).await
    }

    async fn post(&self, path: &str, body: &Value) -> Result<Value, AdapterError> {
        self.request("POST", path, &[], Some(body)).await
    }

    /// client.py:112-120 + utils.py:442-491
    pub async fn place_order(&self, o: &Order) -> Result<String, AdapterError> {
        let params = self.build_order_params(o)?;
        info!("Current Params: {}", params);
        let data = self.post(OKEX_API_ORDER, &params).await?;

        // utils.py:488-491 —— code=="0" 时取 data[0].ordId
        data.as_array()
            .and_then(|a| a.first())
            .and_then(|d| d.get("ordId"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .ok_or_else(|| AdapterError::Exchange(format!("no ordId in {}", data)))
    }

    /// utils.py:442-485 的 param_to_exchange
    fn build_order_params(&self, o: &Order) -> Result<Value, AdapterError> {
        let side = o.side.to_lowercase();
        let ord_type = convert_order_type(&o.order_type)?;
        let is_contract = okex_is_contract(&self.instrument_type);

        let mut param = json!({
            "instId": o.symbol,
            "clOrdId": o.client_order_id,
            "px": o.price,
            "ordType": ord_type,
            "side": side,
            "sz": o.size,
        });

        // utils.py:449-459 —— option 不设 tdMode（现金账户下单），其余为 cross
        if is_contract || self.instrument_type == OKEX_INSTRUMENT_SPOT {
            param["tdMode"] = json!("cross");
        } else {
            // option：V5 要求必填 tdMode，逐仓/全仓均可，取 cross 与其他类型一致
            param["tdMode"] = json!("cross");
        }

        // utils.py:453-457 —— 单币种保证金模式下的全仓杠杆单需带 ccy
        if self.instrument_type == OKEX_INSTRUMENT_SPOT
            && o.margin_trade.as_deref() == Some("cross-margin")
        {
            if let Some(ccy) = &o.ccy {
                if !ccy.is_empty() {
                    param["ccy"] = json!(ccy);
                }
            }
        }

        // utils.py:471-478 —— 合约方向
        if is_contract {
            if self.net_mode {
                // client.py:115-118 —— 净持仓模式固定 net
                param["posSide"] = json!("net");
            } else if let Some(pos_side) = pos_side_of(&side, o.offset.as_deref()) {
                param["posSide"] = json!(pos_side);
            }
        }

        // utils.py:482-483
        if let Some(tag) = &self.broker_code {
            if !tag.is_empty() {
                param["tag"] = json!(tag);
            }
        }

        Ok(param)
    }

    /// client.py:270-273 + utils.py:335-343
    pub async fn get_order_info(
        &self,
        exchange_order_id: &str,
        symbol: &str,
    ) -> Result<OrderUpdate, AdapterError> {
        let data = self
            .get(
                OKEX_API_ORDER,
                &[
                    ("instId", symbol.to_string()),
                    ("ordId", exchange_order_id.to_string()),
                ],
            )
            .await?;

        let order = data
            .as_array()
            .and_then(|a| a.first())
            .ok_or_else(|| AdapterError::Parse(format!("no order in {}", data)))?;

        format_order_info(order)
            .ok_or_else(|| AdapterError::Parse(format!("cannot normalize: {}", order)))
    }

    /// client.py:260-263 + utils.py:315-325
    pub async fn cancel_by_exchange_order_id(
        &self,
        exchange_order_id: &str,
        symbol: &str,
    ) -> CancelOutcome {
        let body = json!({"instId": symbol, "ordId": exchange_order_id});
        self.do_cancel(&body, exchange_order_id.to_string(), String::new())
            .await
    }

    /// client.py:265-268
    pub async fn cancel_by_client_order_id(
        &self,
        client_order_id: &str,
        symbol: &str,
    ) -> CancelOutcome {
        let body = json!({"instId": symbol, "clOrdId": client_order_id});
        self.do_cancel(&body, String::new(), client_order_id.to_string())
            .await
    }

    /// 撤单结果归一到 CancelOutcome 的 code 语义。
    ///
    /// OKX 的「订单已成交/不存在」也返回 HTTP 200 但 code != "0"，
    /// 对应 orderService.py:523-551 的 code=="1" 分支（撤单失败需重查）。
    async fn do_cancel(
        &self,
        body: &Value,
        exchange_order_id: String,
        client_order_id: String,
    ) -> CancelOutcome {
        match self.post(OKEX_API_CANCEL_ORDER, body).await {
            Ok(data) => {
                let first = data.as_array().and_then(|a| a.first());
                let s_code = first
                    .and_then(|d| d.get("sCode"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("0");
                if s_code == "0" {
                    let eid = pick(first, "ordId", &exchange_order_id);
                    let cid = pick(first, "clOrdId", &client_order_id);
                    CancelOutcome::success(eid, cid)
                } else {
                    error!("cancel problem: {}", data);
                    CancelOutcome::retry(exchange_order_id, client_order_id)
                }
            }
            Err(e) => {
                error!("cancel problem: {}", e);
                CancelOutcome::retry(exchange_order_id, client_order_id)
            }
        }
    }
}

fn pick(first: Option<&Value>, key: &str, fallback: &str) -> String {
    first
        .and_then(|d| d.get(key))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback)
        .to_string()
}

/// utils.py:91-106 —— 全部走 V5 的 ordType 取值。
///
/// Python 版对 option 返回 '0'（旧 v3 格式），V5 已统一为
/// limit / post_only / ioc / market，这里对四种 instrument 一致处理。
pub fn convert_order_type(order_type: &str) -> Result<&'static str, AdapterError> {
    match order_type {
        "GTC" => Ok("limit"),
        "POST_ONLY" => Ok("post_only"),
        "IOC" => Ok("ioc"),
        "MARKET" => Ok("market"),
        // FOK 在 V5 里也是合法值，Python 版没映射，这里补上更安全
        "FOK" => Ok("fok"),
        other => Err(AdapterError::Parse(format!("UnknownOrderType {}", other))),
    }
}

/// utils.py:473-478 —— 由 side + offset 推出 posSide
///
/// 卖开 / 买平 -> short；卖平 / 买开 -> long；offset 缺失则不带该参数。
pub fn pos_side_of(side: &str, offset: Option<&str>) -> Option<&'static str> {
    let offset = offset?;
    match (side, offset) {
        ("sell", "OPEN") | ("buy", "CLOSE") => Some("short"),
        ("sell", "CLOSE") | ("buy", "OPEN") => Some("long"),
        _ => None,
    }
}

/// 从 OKX 错误响应里挑出最有信息量的文本。
///
/// 下单失败时 Python 抛的是 `"sCode: {}, sMsg: {}"`（utils.py:491），
/// 该文本会拼进发给策略端的 error 消息，保持格式一致。
fn first_error_message(resp: &Value) -> String {
    if let Some(d) = resp
        .get("data")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
    {
        let s_code = d.get("sCode").and_then(|v| v.as_str()).unwrap_or("");
        let s_msg = d.get("sMsg").and_then(|v| v.as_str()).unwrap_or("");
        if !s_code.is_empty() || !s_msg.is_empty() {
            return format!("sCode: {}, sMsg: {}", s_code, s_msg);
        }
    }
    let code = resp.get("code").and_then(|v| v.as_str()).unwrap_or("");
    let msg = resp.get("msg").and_then(|v| v.as_str()).unwrap_or("");
    format!("code: {}, msg: {}", code, msg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants::{OKEX_INSTRUMENT_FUT, OKEX_INSTRUMENT_OPT, OKEX_INSTRUMENT_SWAP};

    fn rest(instrument: &str) -> OkexRest {
        OkexRest::new(
            "https://aws.okx.com".into(),
            "key".into(),
            "sec".into(),
            "pass".into(),
            false,
            instrument.into(),
            None,
        )
    }

    fn order(side: &str, offset: Option<&str>, order_type: &str) -> Order {
        Order {
            symbol: "BTC-USDT-SWAP".into(),
            side: side.into(),
            offset: offset.map(|s| s.to_string()),
            price: "60000.5".into(),
            size: "1".into(),
            order_type: order_type.into(),
            client_order_id: "cid123".into(),
            ..Default::default()
        }
    }

    /// V5 ordType 映射，option 也用 limit 而非旧的 '0'
    #[test]
    fn order_type_uses_v5_values() {
        assert_eq!(convert_order_type("GTC").unwrap(), "limit");
        assert_eq!(convert_order_type("POST_ONLY").unwrap(), "post_only");
        assert_eq!(convert_order_type("IOC").unwrap(), "ioc");
        assert_eq!(convert_order_type("MARKET").unwrap(), "market");
        assert_eq!(convert_order_type("FOK").unwrap(), "fok");
        assert!(convert_order_type("WEIRD").is_err());
    }

    /// option 与其他 instrument 用同一套 V5 ordType
    #[test]
    fn option_order_type_is_v5_limit_not_zero() {
        let r = rest(OKEX_INSTRUMENT_OPT);
        let p = r.build_order_params(&order("buy", None, "GTC")).unwrap();
        assert_eq!(p["ordType"], "limit", "V5 下 option 也应是 limit 而非 '0'");
        assert_eq!(p["tdMode"], "cross");
    }

    #[test]
    fn pos_side_mapping_matches_python() {
        assert_eq!(pos_side_of("sell", Some("OPEN")), Some("short"));
        assert_eq!(pos_side_of("buy", Some("CLOSE")), Some("short"));
        assert_eq!(pos_side_of("sell", Some("CLOSE")), Some("long"));
        assert_eq!(pos_side_of("buy", Some("OPEN")), Some("long"));
        // offset 缺失或非法 -> 不带 posSide
        assert_eq!(pos_side_of("buy", None), None);
        assert_eq!(pos_side_of("buy", Some("WEIRD")), None);
    }

    #[test]
    fn swap_order_includes_pos_side_and_cross() {
        let r = rest(OKEX_INSTRUMENT_SWAP);
        let p = r.build_order_params(&order("buy", Some("OPEN"), "GTC")).unwrap();
        assert_eq!(p["posSide"], "long");
        assert_eq!(p["tdMode"], "cross");
        assert_eq!(p["instId"], "BTC-USDT-SWAP");
        assert_eq!(p["clOrdId"], "cid123");
        // 价格数量原样透传
        assert_eq!(p["px"], "60000.5");
        assert_eq!(p["sz"], "1");
    }

    /// client.py:115-118 —— 净持仓模式固定 net，覆盖 offset 推导
    #[test]
    fn net_mode_forces_pos_side_net() {
        let mut r = rest(OKEX_INSTRUMENT_SWAP);
        r.net_mode = true;
        let p = r.build_order_params(&order("sell", Some("OPEN"), "GTC")).unwrap();
        assert_eq!(p["posSide"], "net");
    }

    #[test]
    fn futures_is_treated_as_contract() {
        let r = rest(OKEX_INSTRUMENT_FUT);
        let p = r.build_order_params(&order("sell", Some("OPEN"), "GTC")).unwrap();
        assert_eq!(p["posSide"], "short");
    }

    /// spot 不带 posSide
    #[test]
    fn spot_order_has_no_pos_side() {
        let r = rest(OKEX_INSTRUMENT_SPOT);
        let p = r.build_order_params(&order("buy", Some("OPEN"), "GTC")).unwrap();
        assert!(p.get("posSide").is_none());
        assert_eq!(p["tdMode"], "cross");
    }

    /// utils.py:453-457 —— cross-margin 现货单带 ccy
    #[test]
    fn spot_cross_margin_includes_ccy() {
        let r = rest(OKEX_INSTRUMENT_SPOT);
        let mut o = order("buy", None, "GTC");
        o.margin_trade = Some("cross-margin".into());
        o.ccy = Some("USDT".into());
        let p = r.build_order_params(&o).unwrap();
        assert_eq!(p["ccy"], "USDT");

        // 没有 margin_trade 时不带 ccy
        let mut o2 = order("buy", None, "GTC");
        o2.ccy = Some("USDT".into());
        let p2 = r.build_order_params(&o2).unwrap();
        assert!(p2.get("ccy").is_none());
    }

    #[test]
    fn broker_code_becomes_tag() {
        let mut r = rest(OKEX_INSTRUMENT_SWAP);
        r.broker_code = Some("brk1".into());
        let p = r.build_order_params(&order("buy", Some("OPEN"), "GTC")).unwrap();
        assert_eq!(p["tag"], "brk1");

        // 空串不应写入
        r.broker_code = Some(String::new());
        let p2 = r.build_order_params(&order("buy", Some("OPEN"), "GTC")).unwrap();
        assert!(p2.get("tag").is_none());
    }

    /// 下单失败的错误文本保持 Python 的 "sCode: x, sMsg: y" 格式
    #[test]
    fn error_message_keeps_scode_smsg_format() {
        let resp = json!({
            "code": "1",
            "msg": "All operations failed",
            "data": [{"sCode": "51400", "sMsg": "Order cancellation failed"}]
        });
        assert_eq!(
            first_error_message(&resp),
            "sCode: 51400, sMsg: Order cancellation failed"
        );
    }

    /// data 为空时回落到顶层 code/msg
    #[test]
    fn error_message_falls_back_to_top_level() {
        let resp = json!({"code": "50011", "msg": "Invalid Sign", "data": []});
        assert_eq!(first_error_message(&resp), "code: 50011, msg: Invalid Sign");
    }
}
