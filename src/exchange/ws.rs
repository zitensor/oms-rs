//! 交易所 WebSocket 客户端基类，移植自 mds-rs/src/exchange/ws_client.rs。
//!
//! OMS 只用它连私有频道（订单推送），不做行情。

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::net::TcpStream;
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};
use tracing::{error, info, warn};

pub type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// 收到的一帧。区分 Pong 是因为 KuCoin 用应用层 ping/pong 保活，
/// 需要能识别但不当业务消息处理。
#[derive(Debug)]
pub enum WsFrame {
    Json(Value),
    /// 非 JSON 文本
    Text(String),
    Other,
}

pub struct WsClient {
    url: String,
    ws: Option<WsStream>,
}

impl WsClient {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            ws: None,
        }
    }

    pub fn set_url(&mut self, url: String) {
        self.url = url;
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    /// 单次连接尝试。重连策略交由各 adapter 的外层循环决定
    /// （Bybit 固定 3s，KuCoin 用指数退避）。
    pub async fn connect(&mut self) -> bool {
        info!("Connecting to {}", self.url);
        match connect_async(&self.url).await {
            Ok((stream, _)) => {
                info!("Connected to {}", self.url);
                self.ws = Some(stream);
                true
            }
            Err(e) => {
                error!("Failed to connect to {}: {}", self.url, e);
                false
            }
        }
    }

    pub async fn send_json(&mut self, msg: &Value) -> bool {
        self.send_text(&msg.to_string()).await
    }

    pub async fn send_text(&mut self, text: &str) -> bool {
        let Some(ws) = &mut self.ws else {
            return false;
        };
        if let Err(e) = ws.send(Message::Text(text.to_string())).await {
            error!("Send error: {}", e);
            return false;
        }
        true
    }

    /// 读下一帧。返回 None 表示连接已断，调用方应重连。
    pub async fn recv(&mut self) -> Option<WsFrame> {
        let ws = self.ws.as_mut()?;
        match ws.next().await {
            Some(Ok(Message::Text(text))) => Some(match serde_json::from_str(&text) {
                Ok(v) => WsFrame::Json(v),
                Err(_) => WsFrame::Text(text),
            }),
            Some(Ok(Message::Binary(data))) => match serde_json::from_slice(&data) {
                Ok(v) => Some(WsFrame::Json(v)),
                Err(_) => Some(WsFrame::Other),
            },
            Some(Ok(Message::Close(_))) => {
                info!("WebSocket closed by server");
                None
            }
            Some(Ok(_)) => Some(WsFrame::Other),
            Some(Err(e)) => {
                warn!("WebSocket receive error: {}", e);
                None
            }
            None => None,
        }
    }

    pub async fn disconnect(&mut self) {
        if let Some(mut ws) = self.ws.take() {
            let _ = ws.close(None).await;
        }
    }

    pub fn is_connected(&self) -> bool {
        self.ws.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn not_connected_sends_fail() {
        let mut c = WsClient::new("wss://example.invalid/ws");
        assert!(!c.is_connected());
        assert!(!c.send_text("hi").await);
        assert!(c.recv().await.is_none());
    }
}
