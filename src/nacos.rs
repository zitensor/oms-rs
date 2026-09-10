//! Nacos 配置拉取。
//!
//! 使用 Nacos 3.x Client API，提供登录鉴权、namespace、响应解析和本地快照容灾。
//!
//! 凭据来自环境变量，不像 infrastructure/config.py 那样硬编码明文密码。

use std::path::{Path, PathBuf};
use std::time::Duration;

use tracing::{info, warn};

pub const ENV_SERVER: &str = "NCS_SERVER_ADDRESSES";
pub const ENV_NAMESPACE: &str = "NCS_NAMESPACE";
pub const ENV_USERNAME: &str = "NCS_USERNAME";
pub const ENV_PASSWORD: &str = "NCS_PASSWORD";

const DEFAULT_GROUP: &str = "DEFAULT_GROUP";
const SNAPSHOT_DIR: &str = "nacos-data/snapshot";
const REMOTE_FETCH_ATTEMPTS: usize = 3;
const REMOTE_FETCH_RETRY_DELAY: Duration = Duration::from_millis(500);

#[derive(Debug, Clone)]
pub struct NacosClient {
    server: String,
    namespace: String,
    username: Option<String>,
    password: Option<String>,
    http: reqwest::Client,
    snapshot_dir: PathBuf,
}

#[derive(Debug, thiserror::Error)]
pub enum NacosError {
    #[error("{ENV_SERVER} is not set")]
    MissingServer,
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("login failed: {0}")]
    Login(String),
    #[error("invalid Nacos response: {0}")]
    InvalidResponse(String),
    #[error("config not found for dataId {0}, and no local snapshot available")]
    NotFound(String),
}

impl NacosClient {
    /// 从环境变量构造。`NCS_SERVER_ADDRESSES` 必需，其余可选。
    pub fn from_env() -> Result<Self, NacosError> {
        let server = std::env::var(ENV_SERVER).map_err(|_| NacosError::MissingServer)?;
        let namespace = std::env::var(ENV_NAMESPACE).unwrap_or_else(|_| "public".to_string());
        let username = std::env::var(ENV_USERNAME).ok().filter(|s| !s.is_empty());
        let password = std::env::var(ENV_PASSWORD).ok().filter(|s| !s.is_empty());

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;

        Ok(Self {
            server: server.trim_end_matches('/').to_string(),
            namespace,
            username,
            password,
            http,
            snapshot_dir: PathBuf::from(SNAPSHOT_DIR),
        })
    }

    pub fn with_snapshot_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.snapshot_dir = dir.into();
        self
    }

    /// POST /nacos/v3/auth/user/login -> accessToken
    ///
    /// 未配置用户名密码时返回 None（Nacos 可能未开启鉴权）。
    async fn login(&self) -> Result<Option<String>, NacosError> {
        let (Some(user), Some(pass)) = (&self.username, &self.password) else {
            return Ok(None);
        };

        let url = format!("{}/nacos/v3/auth/user/login", self.server);
        let resp = self
            .http
            .post(&url)
            .form(&[("username", user.as_str()), ("password", pass.as_str())])
            .send()
            .await?;

        if !resp.status().is_success() {
            return Err(NacosError::Login(format!("status {}", resp.status())));
        }

        let body: serde_json::Value = resp.json().await?;
        let data = body.get("data").unwrap_or(&body);
        let token = data
            .get("accessToken")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());

        if token.is_none() {
            return Err(NacosError::Login(
                "response did not include accessToken".to_string(),
            ));
        }
        Ok(token)
    }

    /// 拉取配置。远端失败时回落本地快照，对齐 Python 版
    /// `firstGetConfig` 的「先线上后本地」语义。
    pub async fn get_config(&self, data_id: &str) -> Result<String, NacosError> {
        let mut last_error = None;
        for attempt in 1..=REMOTE_FETCH_ATTEMPTS {
            match self.fetch_remote(data_id).await {
                Ok(content) => {
                    self.save_snapshot(data_id, &content);
                    return Ok(content);
                }
                Err(error) => {
                    last_error = Some(error);
                    if attempt < REMOTE_FETCH_ATTEMPTS {
                        tokio::time::sleep(REMOTE_FETCH_RETRY_DELAY).await;
                    }
                }
            }
        }
        warn!(
            "Nacos remote fetch failed for {} after {} attempts: {}",
            data_id,
            REMOTE_FETCH_ATTEMPTS,
            last_error.expect("at least one fetch attempt")
        );
        match self.load_snapshot(data_id) {
            Some(content) => {
                info!("Loaded {} from local snapshot", data_id);
                Ok(content)
            }
            None => Err(NacosError::NotFound(data_id.to_string())),
        }
    }

    async fn fetch_remote(&self, data_id: &str) -> Result<String, NacosError> {
        let token = self.login().await?;

        let mut req = self
            .http
            .get(format!("{}/nacos/v3/client/cs/config", self.server))
            .query(&[
                ("dataId", data_id),
                ("groupName", DEFAULT_GROUP),
                ("namespaceId", self.namespace.as_str()),
            ]);
        if let Some(t) = &token {
            req = req.header("accessToken", t);
        }

        let resp = req.send().await?;
        let status = resp.status();
        let body: serde_json::Value = resp.json().await?;

        if !status.is_success() {
            return Err(NacosError::InvalidResponse(format!("status {}", status)));
        }
        if body.get("code").and_then(|value| value.as_i64()) != Some(0) {
            let message = body
                .get("message")
                .and_then(|value| value.as_str())
                .unwrap_or("request failed");
            return Err(NacosError::InvalidResponse(message.to_string()));
        }
        body.pointer("/data/content")
            .and_then(|value| value.as_str())
            .map(ToOwned::to_owned)
            .ok_or_else(|| NacosError::InvalidResponse("missing data.content".to_string()))
    }

    fn snapshot_path(&self, data_id: &str) -> PathBuf {
        // 与 nacos-sdk-python 的快照命名一致：<dataId>+<group>+<namespace>
        self.snapshot_dir
            .join(format!("{}+{}+{}", data_id, DEFAULT_GROUP, self.namespace))
    }

    fn save_snapshot(&self, data_id: &str, content: &str) {
        let path = self.snapshot_path(data_id);
        if let Some(parent) = path.parent() {
            if let Err(e) = std::fs::create_dir_all(parent) {
                warn!("Cannot create snapshot dir {:?}: {}", parent, e);
                return;
            }
        }
        if let Err(e) = std::fs::write(&path, content) {
            warn!("Cannot write snapshot {:?}: {}", path, e);
        }
    }

    fn load_snapshot(&self, data_id: &str) -> Option<String> {
        let path = self.snapshot_path(data_id);
        read_if_exists(&path).or_else(|| {
            // 兜底：也看一眼 infrastructure 的快照目录，方便本机迁移期共用
            let legacy = Path::new("/home/ec2-user/infrastructure/nacos-data/snapshot")
                .join(format!("{}+{}+{}", data_id, DEFAULT_GROUP, self.namespace));
            read_if_exists(&legacy)
        })
    }
}

fn read_if_exists(path: &Path) -> Option<String> {
    std::fs::read_to_string(path).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn test_client(dir: &Path) -> NacosClient {
        NacosClient {
            server: "http://127.0.0.1:1".to_string(),
            namespace: "public".to_string(),
            username: None,
            password: None,
            http: reqwest::Client::new(),
            snapshot_dir: dir.to_path_buf(),
        }
    }

    #[test]
    fn snapshot_naming_matches_python_sdk() {
        let c = test_client(Path::new("/tmp/oms-rs-test-snap"));
        let p = c.snapshot_path("OMS_BYBIT_MX_LINEAR_6017");
        assert!(p.ends_with("OMS_BYBIT_MX_LINEAR_6017+DEFAULT_GROUP+public"));
    }

    #[test]
    fn save_then_load_snapshot_roundtrip() {
        let dir = std::env::temp_dir().join("oms-rs-nacos-test");
        let _ = std::fs::remove_dir_all(&dir);
        let c = test_client(&dir);

        assert!(c.load_snapshot("NOPE_MISSING_ID").is_none());

        c.save_snapshot("SOME_ID", r#"{"port":1234}"#);
        assert_eq!(c.load_snapshot("SOME_ID").unwrap(), r#"{"port":1234}"#);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 远端不可达时应回落快照而非报错
    #[tokio::test]
    async fn falls_back_to_snapshot_when_remote_down() {
        let dir = std::env::temp_dir().join("oms-rs-nacos-fallback");
        let _ = std::fs::remove_dir_all(&dir);
        let c = test_client(&dir);
        c.save_snapshot("FALLBACK_ID", r#"{"port":9999}"#);

        let got = c.get_config("FALLBACK_ID").await.unwrap();
        assert_eq!(got, r#"{"port":9999}"#);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn fetches_config_through_nacos_v3_api() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&requests);

        let server = tokio::spawn(async move {
            let responses = [
                r#"{"accessToken":"test-token","tokenTtl":18000}"#,
                r#"{"code":0,"message":"success","data":{"content":"{\"port\":6017}","contentType":"json"}}"#,
            ];
            for response in responses {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buffer = vec![0_u8; 8192];
                let count = socket.read(&mut buffer).await.unwrap();
                captured
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buffer[..count]).into_owned());
                let message = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    response.len(),
                    response
                );
                socket.write_all(message.as_bytes()).await.unwrap();
            }
        });

        let client = NacosClient {
            server: format!("http://{}", address),
            namespace: "public".to_string(),
            username: Some("nacos".to_string()),
            password: Some("secret".to_string()),
            http: reqwest::Client::new(),
            snapshot_dir: std::env::temp_dir(),
        };

        assert_eq!(
            client.fetch_remote("OMS_TEST").await.unwrap(),
            r#"{"port":6017}"#
        );
        server.await.unwrap();

        let requests = requests.lock().unwrap();
        assert!(requests[0].starts_with("POST /nacos/v3/auth/user/login "));
        assert!(requests[0].contains("username=nacos&password=secret"));
        assert!(requests[1].starts_with("GET /nacos/v3/client/cs/config?"));
        assert!(requests[1].contains("dataId=OMS_TEST"));
        assert!(requests[1].contains("groupName=DEFAULT_GROUP"));
        assert!(requests[1].contains("namespaceId=public"));
        assert!(requests[1]
            .to_ascii_lowercase()
            .contains("accesstoken: test-token"));
    }
}
