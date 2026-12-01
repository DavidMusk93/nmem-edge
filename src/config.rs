use std::collections::BTreeSet;
use std::env;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;

use thiserror::Error;

pub const DEFAULT_PROTOCOL_VERSION: &str = "2024-11-05";

#[derive(Clone, Debug)]
pub struct EdgeConfig {
    pub listen_addrs: Vec<SocketAddr>,
    pub max_request_bytes: usize,
    pub request_timeout: Duration,
    pub session_ttl: Duration,
    pub max_sessions: usize,
    pub state_root: PathBuf,
    pub loopback_principal_id: String,
    pub loopback_space_id: String,
    pub loopback_agent_id: String,
    pub loopback_source_app: String,
    pub credential_file: Option<PathBuf>,
    pub provider_endpoint: Option<String>,
    pub provider_model: Option<String>,
    pub provider_credential_file: Option<PathBuf>,
    pub provider_allowed_hosts: Vec<String>,
    pub production_owner: bool,
    pub remote_writes_enabled: bool,
    pub remote_identity: Option<String>,
    pub remote_tailscale_url: Option<String>,
    pub remote_cloudflare_url: Option<String>,
    pub remote_credential_file: Option<PathBuf>,
    pub remote_sync_interval: Duration,
    pub sync_batch_size: usize,
    pub sync_max_in_flight: usize,
    /// Confirm pushed effects by re-downloading the remote snapshot instead of
    /// trusting the remote effect acknowledgement. Off by default: the edge is a
    /// gateway/cache; its ordinary repair path is incremental and read-only.
    /// Full exports are reserved for daily fallback.
    pub effect_export_verification: bool,
}

impl Default for EdgeConfig {
    fn default() -> Self {
        Self {
            listen_addrs: vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 14243)],
            max_request_bytes: 1024 * 1024,
            request_timeout: Duration::from_secs(30),
            session_ttl: Duration::from_secs(24 * 60 * 60),
            max_sessions: 256,
            state_root: PathBuf::from("/var/lib/nmem-edge"),
            loopback_principal_id: "nmem-edge-local".to_owned(),
            loopback_space_id: "default".to_owned(),
            loopback_agent_id: "nmem-edge".to_owned(),
            loopback_source_app: "local".to_owned(),
            credential_file: None,
            provider_endpoint: None,
            provider_model: None,
            provider_credential_file: None,
            provider_allowed_hosts: vec![],
            production_owner: false,
            remote_writes_enabled: false,
            remote_identity: None,
            remote_tailscale_url: None,
            remote_cloudflare_url: None,
            remote_credential_file: None,
            remote_sync_interval: Duration::from_secs(24 * 60 * 60),
            sync_batch_size: 16,
            sync_max_in_flight: 4,
            effect_export_verification: false,
        }
    }
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("{name} has invalid value {value:?}")]
    InvalidValue { name: &'static str, value: String },
    #[error("wildcard listener requires NMEM_EDGE_DOWNSTREAM_CREDENTIAL_FILE")]
    MissingRemoteCredentials,
    #[error(
        "NMEM_EDGE_LISTEN cannot be combined with NMEM_EDGE_LISTEN_ADDRESSES or NMEM_EDGE_LISTEN_PORT"
    )]
    ConflictingListenConfiguration,
    #[error(
        "model provider requires endpoint, model, credential file, and allowed hosts together"
    )]
    IncompleteProvider,
    #[error(
        "production ownership requires the established 127.0.0.1:14242 listener and port 14242"
    )]
    InvalidProductionEndpoint,
    #[error("remote writes require NMEM_EDGE_REMOTE_IDENTITY")]
    RemoteWritesWithoutIdentity,
    #[error(
        "remote synchronization requires Tailscale URL, Cloudflare URL, and credential file together"
    )]
    IncompleteRemoteSync,
    #[error("{name} is not a valid remote endpoint: {reason}")]
    InvalidRemoteEndpoint {
        name: &'static str,
        reason: &'static str,
    },
    #[error("production ownership requires NMEM_EDGE_REMOTE_IDENTITY")]
    ProductionWithoutRemoteIdentity,
}

impl EdgeConfig {
    pub fn owner_gateway(&self) -> bool {
        !self.production_owner
            && self.remote_identity.is_some()
            && self.remote_tailscale_url.is_some()
            && self.remote_cloudflare_url.is_some()
            && self.remote_credential_file.is_some()
    }

    pub fn state_root_from_env() -> PathBuf {
        env::var_os("NMEM_EDGE_STATE_ROOT")
            .filter(|value| !value.is_empty())
            .map_or_else(|| Self::default().state_root, PathBuf::from)
    }

    pub fn from_env() -> Result<Self, ConfigError> {
        let defaults = Self::default();
        let config = Self {
            listen_addrs: listen_addrs_from_env(&defaults.listen_addrs)?,
            max_request_bytes: parse_env(
                "NMEM_EDGE_MAX_REQUEST_BYTES",
                defaults.max_request_bytes,
            )?,
            request_timeout: Duration::from_secs(parse_env(
                "NMEM_EDGE_REQUEST_TIMEOUT_SECONDS",
                defaults.request_timeout.as_secs(),
            )?),
            session_ttl: Duration::from_secs(parse_env(
                "NMEM_EDGE_SESSION_TTL_SECONDS",
                defaults.session_ttl.as_secs(),
            )?),
            max_sessions: parse_env("NMEM_EDGE_MAX_SESSIONS", defaults.max_sessions)?,
            state_root: Self::state_root_from_env(),
            loopback_principal_id: env_or(
                "NMEM_EDGE_LOOPBACK_PRINCIPAL",
                &defaults.loopback_principal_id,
            ),
            loopback_space_id: env_or("NMEM_EDGE_LOOPBACK_SPACE", &defaults.loopback_space_id),
            loopback_agent_id: env_or("NMEM_EDGE_LOOPBACK_AGENT_ID", &defaults.loopback_agent_id),
            loopback_source_app: env_or(
                "NMEM_EDGE_LOOPBACK_SOURCE_APP",
                &defaults.loopback_source_app,
            ),
            credential_file: env::var_os("NMEM_EDGE_DOWNSTREAM_CREDENTIAL_FILE")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from),
            provider_endpoint: env::var("NMEM_EDGE_PROVIDER_ENDPOINT")
                .ok()
                .filter(|value| !value.is_empty()),
            provider_model: env::var("NMEM_EDGE_PROVIDER_MODEL")
                .ok()
                .filter(|value| !value.is_empty()),
            provider_credential_file: env::var_os("NMEM_EDGE_PROVIDER_CREDENTIAL_FILE")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from),
            provider_allowed_hosts: env::var("NMEM_EDGE_PROVIDER_ALLOWED_HOSTS")
                .ok()
                .map(|value| split_csv(&value))
                .unwrap_or_default(),
            production_owner: parse_env("NMEM_EDGE_PRODUCTION_OWNER", false)?,
            remote_writes_enabled: parse_env("NMEM_EDGE_REMOTE_WRITES_ENABLED", false)?,
            remote_identity: env::var("NMEM_EDGE_REMOTE_IDENTITY")
                .ok()
                .filter(|value| !value.is_empty()),
            remote_tailscale_url: env::var("NMEM_EDGE_REMOTE_TAILSCALE_URL")
                .ok()
                .filter(|value| !value.is_empty()),
            remote_cloudflare_url: env::var("NMEM_EDGE_REMOTE_CLOUDFLARE_URL")
                .ok()
                .filter(|value| !value.is_empty()),
            remote_credential_file: env::var_os("NMEM_EDGE_REMOTE_CREDENTIAL_FILE")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from),
            remote_sync_interval: Duration::from_secs(parse_env(
                "NMEM_EDGE_REMOTE_SYNC_INTERVAL_SECONDS",
                defaults.remote_sync_interval.as_secs(),
            )?),
            sync_batch_size: parse_env("NMEM_EDGE_SYNC_BATCH_SIZE", defaults.sync_batch_size)?,
            sync_max_in_flight: parse_env(
                "NMEM_EDGE_SYNC_MAX_IN_FLIGHT",
                defaults.sync_max_in_flight,
            )?,
            effect_export_verification: parse_env(
                "NMEM_EDGE_EFFECT_EXPORT_VERIFICATION",
                defaults.effect_export_verification,
            )?,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.listen_addrs.is_empty()
            || self
                .listen_addrs
                .iter()
                .copied()
                .collect::<BTreeSet<_>>()
                .len()
                != self.listen_addrs.len()
        {
            return Err(invalid(
                "NMEM_EDGE_LISTEN_ADDRESSES",
                format!("{:?}", self.listen_addrs),
            ));
        }
        if self.max_request_bytes == 0 {
            return Err(invalid("NMEM_EDGE_MAX_REQUEST_BYTES", "0"));
        }
        if self.request_timeout.is_zero() {
            return Err(invalid("NMEM_EDGE_REQUEST_TIMEOUT_SECONDS", "0"));
        }
        if self.session_ttl.is_zero() {
            return Err(invalid("NMEM_EDGE_SESSION_TTL_SECONDS", "0"));
        }
        if self.max_sessions == 0 {
            return Err(invalid("NMEM_EDGE_MAX_SESSIONS", "0"));
        }
        for (name, value) in [
            ("NMEM_EDGE_LOOPBACK_PRINCIPAL", &self.loopback_principal_id),
            ("NMEM_EDGE_LOOPBACK_SPACE", &self.loopback_space_id),
            ("NMEM_EDGE_LOOPBACK_AGENT_ID", &self.loopback_agent_id),
            ("NMEM_EDGE_LOOPBACK_SOURCE_APP", &self.loopback_source_app),
        ] {
            if value.trim().is_empty() {
                return Err(invalid(name, value));
            }
        }
        if self
            .listen_addrs
            .iter()
            .any(|address| address.ip().is_unspecified())
            && self.credential_file.is_none()
        {
            return Err(ConfigError::MissingRemoteCredentials);
        }
        let provider_fields = [
            self.provider_endpoint.is_some(),
            self.provider_model.is_some(),
            self.provider_credential_file.is_some(),
            !self.provider_allowed_hosts.is_empty(),
        ];
        if provider_fields.iter().any(|present| *present)
            && !provider_fields.iter().all(|present| *present)
        {
            return Err(ConfigError::IncompleteProvider);
        }
        let production_endpoint = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 14242);
        if self.production_owner
            && (!self.listen_addrs.contains(&production_endpoint)
                || self
                    .listen_addrs
                    .iter()
                    .any(|address| address.port() != 14242))
        {
            return Err(ConfigError::InvalidProductionEndpoint);
        }
        // The edge is the local gateway/cache, so serving the standard local
        // endpoint needs no audit attestation; only an explicit takeover
        // (`production_owner`) is bound to it, and remote writes are gated by the
        // remote identity plus transports rather than by ownership.
        if self.remote_writes_enabled && self.remote_identity.is_none() {
            return Err(ConfigError::RemoteWritesWithoutIdentity);
        }
        if self.remote_sync_interval.is_zero() {
            return Err(invalid("NMEM_EDGE_REMOTE_SYNC_INTERVAL_SECONDS", "0"));
        }
        if self.sync_batch_size == 0 || self.sync_batch_size > 256 {
            return Err(invalid(
                "NMEM_EDGE_SYNC_BATCH_SIZE",
                self.sync_batch_size.to_string(),
            ));
        }
        if self.sync_max_in_flight == 0
            || self.sync_max_in_flight > 32
            || self.sync_max_in_flight > self.sync_batch_size
        {
            return Err(invalid(
                "NMEM_EDGE_SYNC_MAX_IN_FLIGHT",
                self.sync_max_in_flight.to_string(),
            ));
        }
        let remote_fields = [
            self.remote_tailscale_url.is_some(),
            self.remote_cloudflare_url.is_some(),
            self.remote_credential_file.is_some(),
        ];
        if remote_fields.iter().any(|present| *present)
            && !remote_fields.iter().all(|present| *present)
        {
            return Err(ConfigError::IncompleteRemoteSync);
        }
        if self.remote_writes_enabled && !remote_fields.iter().all(|present| *present) {
            return Err(ConfigError::IncompleteRemoteSync);
        }
        if let Some(value) = &self.remote_tailscale_url {
            validate_remote_url("NMEM_EDGE_REMOTE_TAILSCALE_URL", value, true)?;
        }
        if let Some(value) = &self.remote_cloudflare_url {
            validate_remote_url("NMEM_EDGE_REMOTE_CLOUDFLARE_URL", value, false)?;
        }
        if self.production_owner && self.remote_identity.is_none() {
            return Err(ConfigError::ProductionWithoutRemoteIdentity);
        }
        Ok(())
    }

    pub fn permits_local_principal_on(&self, listener: SocketAddr) -> bool {
        self.credential_file.is_none()
            && self.listen_addrs.contains(&listener)
            && !listener.ip().is_unspecified()
    }
}

fn listen_addrs_from_env(defaults: &[SocketAddr]) -> Result<Vec<SocketAddr>, ConfigError> {
    let legacy = env::var_os("NMEM_EDGE_LISTEN");
    let addresses = env::var_os("NMEM_EDGE_LISTEN_ADDRESSES");
    let port = env::var_os("NMEM_EDGE_LISTEN_PORT");
    if legacy.is_some() && (addresses.is_some() || port.is_some()) {
        return Err(ConfigError::ConflictingListenConfiguration);
    }
    if let Some(addresses) = addresses {
        let port = parse_env("NMEM_EDGE_LISTEN_PORT", defaults[0].port())?;
        return parse_listen_addrs(&addresses.to_string_lossy(), port);
    }
    if port.is_some() {
        return Err(ConfigError::ConflictingListenConfiguration);
    }
    Ok(vec![parse_env("NMEM_EDGE_LISTEN", defaults[0])?])
}

fn parse_listen_addrs(value: &str, port: u16) -> Result<Vec<SocketAddr>, ConfigError> {
    let mut addresses = Vec::new();
    let mut unique = BTreeSet::new();
    for part in value
        .replace(',', " ")
        .split_whitespace()
        .map(str::trim)
        .filter(|part| !part.is_empty())
    {
        let ip = part
            .parse::<IpAddr>()
            .map_err(|_| ConfigError::InvalidValue {
                name: "NMEM_EDGE_LISTEN_ADDRESSES",
                value: value.to_owned(),
            })?;
        let address = SocketAddr::new(ip, port);
        if !unique.insert(address) {
            return Err(invalid("NMEM_EDGE_LISTEN_ADDRESSES", value));
        }
        addresses.push(address);
    }
    if addresses.is_empty() {
        return Err(invalid("NMEM_EDGE_LISTEN_ADDRESSES", value));
    }
    Ok(addresses)
}

fn validate_remote_url(
    name: &'static str,
    value: &str,
    tailscale: bool,
) -> Result<(), ConfigError> {
    let url = reqwest::Url::parse(value).map_err(|_| ConfigError::InvalidRemoteEndpoint {
        name,
        reason: "malformed URL",
    })?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.query().is_some()
        || !matches!(url.path(), "/mcp" | "/mcp/")
    {
        return Err(ConfigError::InvalidRemoteEndpoint {
            name,
            reason: "userinfo, query, fragment, or non-MCP path is forbidden",
        });
    }
    let host = url.host_str().ok_or(ConfigError::InvalidRemoteEndpoint {
        name,
        reason: "host is missing",
    })?;
    if tailscale {
        let tailnet_ip = host.parse::<Ipv4Addr>().is_ok_and(|address| {
            address.octets()[0] == 100 && (64..=127).contains(&address.octets()[1])
        });
        if url.scheme() != "https" && !(url.scheme() == "http" && tailnet_ip) {
            return Err(ConfigError::InvalidRemoteEndpoint {
                name,
                reason: "plaintext is allowed only for a Tailscale CGNAT address",
            });
        }
    } else if url.scheme() != "https" {
        return Err(ConfigError::InvalidRemoteEndpoint {
            name,
            reason: "Cloudflare transport requires HTTPS",
        });
    }
    Ok(())
}

fn parse_env<T>(name: &'static str, default: T) -> Result<T, ConfigError>
where
    T: std::str::FromStr,
{
    let Some(value) = env::var_os(name) else {
        return Ok(default);
    };
    let value = value.to_string_lossy().into_owned();
    value
        .parse()
        .map_err(|_| ConfigError::InvalidValue { name, value })
}

fn env_or(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}

fn invalid(name: &'static str, value: impl ToString) -> ConfigError {
    ConfigError::InvalidValue {
        name,
        value: value.to_string(),
    }
}

fn split_csv(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(str::to_string)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shim_listener_list_accepts_ipv4_and_bare_ipv6_addresses() {
        let addresses = parse_listen_addrs("127.0.0.1 172.17.0.1 2001:db8::54", 14242).unwrap();
        assert_eq!(
            addresses,
            vec![
                "127.0.0.1:14242".parse().unwrap(),
                "172.17.0.1:14242".parse().unwrap(),
                "[2001:db8::54]:14242".parse().unwrap(),
            ]
        );
    }

    #[test]
    fn explicit_interface_listeners_preserve_local_shim_access() {
        let config = EdgeConfig {
            listen_addrs: parse_listen_addrs("127.0.0.1 172.17.0.1 2001:db8::54", 14242).unwrap(),
            ..EdgeConfig::default()
        };
        config.validate().unwrap();
        for listener in &config.listen_addrs {
            assert!(config.permits_local_principal_on(*listener));
        }
    }

    #[test]
    fn wildcard_listener_still_requires_downstream_credentials() {
        let config = EdgeConfig {
            listen_addrs: vec!["0.0.0.0:14242".parse().unwrap()],
            ..EdgeConfig::default()
        };
        assert!(matches!(
            config.validate(),
            Err(ConfigError::MissingRemoteCredentials)
        ));
        assert!(!config.permits_local_principal_on("0.0.0.0:14242".parse().unwrap()));
    }
}
