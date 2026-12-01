use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use reqwest::{Client, Url};
use serde_json::{json, Value};
use thiserror::Error;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AiRequest {
    pub operation: String,
    pub instruction: String,
    pub input: Value,
    pub max_output_tokens: u32,
}

#[derive(Debug, Error)]
pub enum AiError {
    #[error("edge model provider is not configured")]
    Unavailable,
    #[error("edge model provider configuration is invalid: {0}")]
    InvalidConfig(String),
    #[error("edge model provider timed out")]
    Timeout,
    #[error("edge model provider rejected the request: {0}")]
    Rejected(String),
    #[error("edge model provider returned malformed output: {0}")]
    Malformed(String),
}

#[async_trait]
pub trait AiProvider: Send + Sync {
    async fn infer(&self, request: AiRequest) -> Result<Value, AiError>;
}

#[derive(Default)]
pub struct UnavailableAiProvider;

#[async_trait]
impl AiProvider for UnavailableAiProvider {
    async fn infer(&self, _request: AiRequest) -> Result<Value, AiError> {
        Err(AiError::Unavailable)
    }
}

pub struct OpenAiProvider {
    client: Client,
    endpoint: Url,
    model: String,
    api_key: String,
}

impl OpenAiProvider {
    pub fn new(
        endpoint: &str,
        model: impl Into<String>,
        credential_file: impl AsRef<Path>,
        allowed_hosts: &[String],
        timeout: Duration,
    ) -> Result<Self, AiError> {
        let endpoint = Url::parse(endpoint)
            .map_err(|error| AiError::InvalidConfig(format!("invalid endpoint: {error}")))?;
        if endpoint.scheme() != "https"
            || endpoint.host_str().is_none()
            || !allowed_hosts
                .iter()
                .any(|host| Some(host.as_str()) == endpoint.host_str())
        {
            return Err(AiError::InvalidConfig(
                "endpoint must use HTTPS and an allowlisted host".to_string(),
            ));
        }
        let credential_file = credential_file.as_ref();
        validate_credential_file(credential_file)?;
        let api_key = fs::read_to_string(credential_file)
            .map_err(|error| AiError::InvalidConfig(format!("credential file: {error}")))?
            .trim()
            .to_string();
        if api_key.is_empty() {
            return Err(AiError::InvalidConfig(
                "credential file is empty".to_string(),
            ));
        }
        let model = model.into();
        if model.trim().is_empty() {
            return Err(AiError::InvalidConfig("model is empty".to_string()));
        }
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(timeout)
            .build()
            .map_err(|error| AiError::InvalidConfig(error.to_string()))?;
        Ok(Self {
            client,
            endpoint,
            model,
            api_key,
        })
    }
}

#[async_trait]
impl AiProvider for OpenAiProvider {
    async fn infer(&self, request: AiRequest) -> Result<Value, AiError> {
        let response = self
            .client
            .post(self.endpoint.clone())
            .bearer_auth(&self.api_key)
            .json(&json!({
                "model": self.model,
                "messages": [
                    {"role": "system", "content": request.instruction},
                    {"role": "user", "content": request.input.to_string()}
                ],
                "max_tokens": request.max_output_tokens,
                "temperature": 0
            }))
            .send()
            .await
            .map_err(|error| {
                if error.is_timeout() {
                    AiError::Timeout
                } else {
                    AiError::Rejected(error.without_url().to_string())
                }
            })?;
        if !response.status().is_success() {
            return Err(AiError::Rejected(response.status().to_string()));
        }
        let body: Value = response
            .json()
            .await
            .map_err(|error| AiError::Malformed(error.without_url().to_string()))?;
        let content = body
            .pointer("/choices/0/message/content")
            .and_then(Value::as_str)
            .ok_or_else(|| AiError::Malformed("missing choices[0].message.content".to_string()))?;
        serde_json::from_str(content).or_else(|_| Ok(json!({"content": content})))
    }
}

fn validate_credential_file(path: &Path) -> Result<(), AiError> {
    let path = PathBuf::from(path);
    let metadata = fs::symlink_metadata(&path)
        .map_err(|error| AiError::InvalidConfig(format!("credential file: {error}")))?;
    if metadata.file_type().is_symlink()
        || !metadata.is_file()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.permissions().mode() & 0o777 != 0o600
    {
        return Err(AiError::InvalidConfig(
            "credential file must be owner-owned mode 0600".to_string(),
        ));
    }
    Ok(())
}
