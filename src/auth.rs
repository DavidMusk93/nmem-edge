use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::fs::OpenOptions;
use std::io::Read;
use std::net::IpAddr;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;

use axum::http::{header, HeaderMap};
use serde::Deserialize;
use thiserror::Error;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Principal {
    pub id: String,
    pub default_space: String,
    pub spaces: BTreeSet<String>,
    pub agent_id: String,
    pub source_app: String,
}

impl Principal {
    pub fn new<I, S>(
        id: impl Into<String>,
        default_space: impl Into<String>,
        spaces: I,
        agent_id: impl Into<String>,
        source_app: impl Into<String>,
    ) -> Result<Self, AuthError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let principal = Self {
            id: id.into(),
            default_space: default_space.into(),
            spaces: spaces.into_iter().map(Into::into).collect(),
            agent_id: agent_id.into(),
            source_app: source_app.into(),
        };
        principal.validate()?;
        Ok(principal)
    }

    pub fn allows_space(&self, space_id: &str) -> bool {
        self.spaces.contains(space_id)
    }

    fn validate(&self) -> Result<(), AuthError> {
        if [
            self.id.as_str(),
            self.default_space.as_str(),
            self.agent_id.as_str(),
            self.source_app.as_str(),
        ]
        .into_iter()
        .any(str::is_empty)
        {
            return Err(AuthError::InvalidCredentials(
                "principal context fields must be non-empty".to_owned(),
            ));
        }
        if !self.spaces.contains(&self.default_space) {
            return Err(AuthError::InvalidCredentials(format!(
                "principal {} default Space is not granted",
                self.id
            )));
        }
        Ok(())
    }
}

const MAX_CREDENTIAL_FILE_BYTES: u64 = 1024 * 1024;

#[derive(Clone, Default)]
pub struct CredentialStore {
    by_token: HashMap<String, Principal>,
}

impl fmt::Debug for CredentialStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CredentialStore")
            .field("credential_count", &self.by_token.len())
            .finish()
    }
}

impl CredentialStore {
    pub fn from_entries<I, T>(entries: I) -> Result<Self, AuthError>
    where
        I: IntoIterator<Item = (T, Principal)>,
        T: Into<String>,
    {
        let mut by_token = HashMap::new();
        for (token, principal) in entries {
            let token = token.into();
            if token.is_empty() {
                return Err(AuthError::InvalidCredentials(
                    "bearer token must be non-empty".to_owned(),
                ));
            }
            principal.validate()?;
            if by_token.insert(token, principal).is_some() {
                return Err(AuthError::InvalidCredentials(
                    "duplicate bearer token".to_owned(),
                ));
            }
        }
        if by_token.is_empty() {
            return Err(AuthError::InvalidCredentials(
                "at least one bearer credential is required".to_owned(),
            ));
        }
        Ok(Self { by_token })
    }

    pub fn load(path: &Path) -> Result<Self, AuthError> {
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
            .open(path)
            .map_err(|source| AuthError::CredentialFile {
                path: path.display().to_string(),
                source,
            })?;
        let metadata = file
            .metadata()
            .map_err(|source| AuthError::CredentialFile {
                path: path.display().to_string(),
                source,
            })?;
        if !metadata.file_type().is_file()
            || metadata.mode() & 0o077 != 0
            || metadata.uid() != unsafe { libc::geteuid() }
            || metadata.len() > MAX_CREDENTIAL_FILE_BYTES
        {
            return Err(AuthError::NotOwnerOnly(path.display().to_string()));
        }
        let mut bytes = Vec::with_capacity(metadata.len() as usize);
        file.read_to_end(&mut bytes)
            .map_err(|source| AuthError::CredentialFile {
                path: path.display().to_string(),
                source,
            })?;
        let file: CredentialFile = serde_json::from_slice(&bytes)
            .map_err(|error| AuthError::InvalidCredentials(error.to_string()))?;
        Self::from_entries(file.credentials.into_iter().map(|entry| {
            let principal = Principal {
                id: entry.principal_id,
                default_space: entry.default_space,
                spaces: entry.spaces.into_iter().collect(),
                agent_id: entry.agent_id,
                source_app: entry.source_app,
            };
            (entry.token, principal)
        }))
    }

    fn authenticate(&self, token: &str) -> Option<Principal> {
        self.by_token.get(token).cloned()
    }
}

#[derive(Clone)]
pub struct Authenticator {
    loopback_principal: Principal,
    credentials: CredentialStore,
}

impl Authenticator {
    pub fn new(loopback_principal: Principal, credentials: CredentialStore) -> Self {
        Self {
            loopback_principal,
            credentials,
        }
    }

    pub fn authenticate(
        &self,
        peer_ip: IpAddr,
        headers: &HeaderMap,
        local_principal_allowed: bool,
    ) -> Result<Principal, AuthError> {
        reject_forwarded_identity(headers)?;
        match bearer_token(headers)? {
            Some(token) => self
                .credentials
                .authenticate(token)
                .ok_or(AuthError::InvalidBearer),
            None if peer_ip.is_loopback() || local_principal_allowed => {
                Ok(self.loopback_principal.clone())
            }
            None => Err(AuthError::BearerRequired),
        }
    }
}

#[derive(Debug, Error)]
pub enum AuthError {
    #[error("bearer authorization is required")]
    BearerRequired,
    #[error("bearer authorization is invalid")]
    InvalidBearer,
    #[error("forwarded identity headers are not accepted")]
    ForwardedIdentity,
    #[error("credential file {0} must be a regular owner-only file owned by this process")]
    NotOwnerOnly(String),
    #[error("cannot read credential file {path}: {source}")]
    CredentialFile {
        path: String,
        source: std::io::Error,
    },
    #[error("invalid credential file: {0}")]
    InvalidCredentials(String),
}

fn bearer_token(headers: &HeaderMap) -> Result<Option<&str>, AuthError> {
    let Some(value) = headers.get(header::AUTHORIZATION) else {
        return Ok(None);
    };
    let value = value.to_str().map_err(|_| AuthError::InvalidBearer)?;
    let Some(token) = value.strip_prefix("Bearer ") else {
        return Err(AuthError::InvalidBearer);
    };
    if token.is_empty() || token.contains(char::is_whitespace) {
        return Err(AuthError::InvalidBearer);
    }
    Ok(Some(token))
}

fn reject_forwarded_identity(headers: &HeaderMap) -> Result<(), AuthError> {
    let rejected = headers.keys().any(|name| {
        let name = name.as_str();
        name == "forwarded"
            || name.starts_with("x-forwarded-")
            || matches!(
                name,
                "x-real-ip"
                    | "x-nmem-principal"
                    | "x-nmem-space-id"
                    | "x-nmem-agent-id"
                    | "x-nmem-source-app"
            )
    });
    if rejected {
        Err(AuthError::ForwardedIdentity)
    } else {
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialFile {
    credentials: Vec<CredentialEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialEntry {
    token: String,
    principal_id: String,
    default_space: String,
    spaces: Vec<String>,
    agent_id: String,
    source_app: String,
}
