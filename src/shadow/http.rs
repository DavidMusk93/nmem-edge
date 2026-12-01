use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use serde_json::{json, Value};
use tokio::sync::Mutex;
use uuid::Uuid;

use super::{ShadowCall, ShadowEndpoint, ShadowEndpointError, ShadowError};

const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone)]
pub struct HttpMcpEndpoint {
    url: String,
    bearer: Option<String>,
    client: reqwest::Client,
    session_id: Arc<Mutex<Option<String>>>,
}

impl HttpMcpEndpoint {
    pub fn new(
        url: impl Into<String>,
        credential_file: Option<&Path>,
    ) -> Result<Self, ShadowError> {
        let url = validate_endpoint_url(&url.into())?;
        let bearer = credential_file.map(read_owner_credential).transpose()?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|error| ShadowEndpointError::Request(error.to_string()))?;
        Ok(Self {
            url,
            bearer,
            client,
            session_id: Arc::new(Mutex::new(None)),
        })
    }

    async fn request(
        &self,
        payload: &Value,
        session_id: Option<&str>,
    ) -> Result<reqwest::Response, ShadowEndpointError> {
        let mut request = self
            .client
            .post(&self.url)
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json")
            .json(payload);
        if let Some(bearer) = &self.bearer {
            request = request.header(AUTHORIZATION, format!("Bearer {bearer}"));
        }
        if let Some(session_id) = session_id {
            request = request.header("mcp-session-id", session_id);
        }
        request.send().await.map_err(|error| {
            ShadowEndpointError::Request(format!("transport: {}", error.without_url()))
        })
    }

    async fn session(&self) -> Result<String, ShadowEndpointError> {
        let mut session = self.session_id.lock().await;
        if let Some(session_id) = session.as_ref() {
            return Ok(session_id.clone());
        }
        let response = self
            .request(
                &json!({
                    "jsonrpc": "2.0", "id": 1, "method": "initialize",
                    "params": {
                        "protocolVersion": "2024-11-05", "capabilities": {},
                        "clientInfo": {"name": "nmem-edge-shadow", "version": crate::BUILD_REVISION}
                    }
                }),
                None,
            )
            .await?;
        if !response.status().is_success() {
            return Err(ShadowEndpointError::Request(format!(
                "initialize returned HTTP {}",
                response.status().as_u16()
            )));
        }
        let session_id = response
            .headers()
            .get("mcp-session-id")
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                ShadowEndpointError::Request("initialize response has no session id".to_string())
            })?
            .to_string();
        let notification = self
            .request(
                &json!({
                    "jsonrpc": "2.0", "method": "notifications/initialized", "params": {}
                }),
                Some(&session_id),
            )
            .await?;
        if !notification.status().is_success() {
            return Err(ShadowEndpointError::Request(format!(
                "initialized notification returned HTTP {}",
                notification.status().as_u16()
            )));
        }
        *session = Some(session_id.clone());
        Ok(session_id)
    }
}

#[async_trait]
impl ShadowEndpoint for HttpMcpEndpoint {
    async fn call(&self, call: &ShadowCall) -> Result<Value, ShadowEndpointError> {
        let session_id = self.session().await?;
        let response = self
            .request(
                &json!({
                    "jsonrpc": "2.0", "id": Uuid::new_v4().simple().to_string(),
                    "method": "tools/call",
                    "params": {"name": call.name, "arguments": call.arguments}
                }),
                Some(&session_id),
            )
            .await?;
        if !response.status().is_success() {
            return Err(ShadowEndpointError::Request(format!(
                "tools/call returned HTTP {}",
                response.status().as_u16()
            )));
        }
        let bytes = response.bytes().await.map_err(|error| {
            ShadowEndpointError::Request(format!("response body: {}", error.without_url()))
        })?;
        if bytes.len() > MAX_RESPONSE_BYTES {
            return Err(ShadowEndpointError::Request(
                "response exceeds 4 MiB".to_string(),
            ));
        }
        serde_json::from_slice(&bytes)
            .map_err(|error| ShadowEndpointError::Request(format!("response JSON: {error}")))
    }
}

fn read_owner_credential(path: &Path) -> Result<String, ShadowError> {
    let metadata = fs::symlink_metadata(path).map_err(|source| ShadowError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if metadata.file_type().is_symlink()
        || !metadata.is_file()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.permissions().mode() & 0o077 != 0
    {
        return Err(ShadowError::InvalidTranscript(format!(
            "shadow credential file must be owner-only: {}",
            path.display()
        )));
    }
    let credential = fs::read_to_string(path).map_err(|source| ShadowError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let credential = credential.trim().to_string();
    if credential.is_empty() || credential.contains('\n') {
        return Err(ShadowError::InvalidTranscript(
            "shadow credential must be one non-empty line".to_string(),
        ));
    }
    Ok(credential)
}

fn validate_endpoint_url(value: &str) -> Result<String, ShadowError> {
    let url = reqwest::Url::parse(value)
        .map_err(|_| ShadowError::InvalidEndpoint("URL is malformed".to_string()))?;
    if !url.username().is_empty() || url.password().is_some() || url.fragment().is_some() {
        return Err(ShadowError::InvalidEndpoint(
            "userinfo and fragments are forbidden".to_string(),
        ));
    }
    if !matches!(url.scheme(), "http" | "https") {
        return Err(ShadowError::InvalidEndpoint(
            "scheme must be HTTP or HTTPS".to_string(),
        ));
    }
    let host = url
        .host_str()
        .ok_or_else(|| ShadowError::InvalidEndpoint("host is missing".to_string()))?;
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback());
    if url.scheme() != "https" && !loopback {
        return Err(ShadowError::InvalidEndpoint(
            "plaintext HTTP is allowed only on loopback".to_string(),
        ));
    }
    Ok(url.to_string())
}
