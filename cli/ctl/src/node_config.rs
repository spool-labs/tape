//! Lightweight reader for `node.yaml` files.
//!
//! Deserializes only the sections needed by `tape-ctl` (`node`, `solana`,
//! `network`, `http`, `https`) and ignores all runtime-specific sections
//! (`store`, `recovery`, `gateway`, `metrics`, `logging`, `challenge`, etc.)
//! without depending on `tape-node`.

use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Deserializer};
use tape_cli_common::config::expand;
use tape_cli_common::load_signing_key;
use tape_core::types::BasisPoints;
use tape_crypto::SigningKey;
use tape_crypto::ed25519::Keypair as Ed25519Keypair;
use tape_rpc_client::RpcClient;
use tape_rpc_solana::{EndpointStrategy, RpcConfig, SolanaRpc};

use crate::error::{Error, Result};
use crate::node::GenesisPreset;

/// Errors produced when reading or validating a `node.yaml` file.
#[derive(Debug, thiserror::Error)]
pub enum NodeConfigError {
    #[error("failed to read node config {path}: {source}")]
    ReadFile {
        path: String,
        #[source]
        source: std::io::Error,
    },

    #[error("failed to parse node config YAML: {0}")]
    ParseYaml(#[from] serde_yaml::Error),

    #[error("invalid node config: {0}")]
    Invalid(String),
}

/// Subset of `node.yaml` relevant to `tape-ctl`.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
pub struct NodeConfig {
    #[serde(default)]
    pub node: IdentitySection,

    #[serde(default)]
    pub solana: SolanaSection,

    #[serde(default)]
    pub network: NetworkSection,

    #[serde(default)]
    pub http: HttpSection,

    #[serde(default)]
    pub https: HttpsSection,

    #[serde(default)]
    pub genesis_preset: GenesisPreset,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct IdentitySection {
    #[serde(default = "default_node_name")]
    pub name: String,

    #[serde(
        default = "default_node_keypair_path",
        deserialize_with = "deserialize_pathbuf"
    )]
    pub node_keypair: PathBuf,

    #[serde(
        default = "default_vote_keypair_path",
        deserialize_with = "deserialize_pathbuf"
    )]
    pub vote_keypair: PathBuf,

    #[serde(default = "default_commission")]
    pub commission: BasisPoints,
}

impl Default for IdentitySection {
    fn default() -> Self {
        Self {
            name: default_node_name(),
            node_keypair: default_node_keypair_path(),
            vote_keypair: default_vote_keypair_path(),
            commission: default_commission(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct SolanaSection {
    #[serde(default = "default_rpc")]
    pub rpc: Vec<String>,

    #[serde(default)]
    pub rpc_strategy: EndpointStrategy,
}

impl Default for SolanaSection {
    fn default() -> Self {
        Self {
            rpc: default_rpc(),
            rpc_strategy: EndpointStrategy::default(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct NetworkSection {
    #[serde(default)]
    pub host: Option<String>,

    #[serde(default = "default_network_port")]
    pub port: u16,
}

impl Default for NetworkSection {
    fn default() -> Self {
        Self {
            host: None,
            port: default_network_port(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct HttpSection {
    #[serde(
        default = "default_http_listen",
        deserialize_with = "deserialize_socket_addr"
    )]
    pub listen: SocketAddr,
}

impl Default for HttpSection {
    fn default() -> Self {
        Self {
            listen: default_http_listen(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct HttpsSection {
    #[serde(
        default = "default_https_identity_keypair",
        deserialize_with = "deserialize_pathbuf"
    )]
    pub identity_keypair: PathBuf,
}

impl Default for HttpsSection {
    fn default() -> Self {
        Self {
            identity_keypair: default_https_identity_keypair(),
        }
    }
}

/// Default node configuration file path (`~/.tape/node.yaml`).
pub fn default_node_config_path() -> PathBuf {
    dirs::home_dir()
        .map(|home| home.join(".tape").join("node.yaml"))
        .unwrap_or_else(|| PathBuf::from(".tape/node.yaml"))
}

/// Map a configured HTTP `listen` socket address to a reachable local URL.
pub fn local_http_url_from_listen(listen: SocketAddr) -> String {
    match listen {
        SocketAddr::V4(address) => {
            let host = if address.ip().is_unspecified() {
                Ipv4Addr::LOCALHOST
            } else {
                *address.ip()
            };
            format!("http://{host}:{}", address.port())
        }
        SocketAddr::V6(address) => {
            let host = if address.ip().is_unspecified() {
                Ipv6Addr::LOCALHOST
            } else {
                *address.ip()
            };
            format!("http://[{host}]:{}", address.port())
        }
    }
}

impl NodeConfig {
    /// Load a `node.yaml` file from disk, expanding a leading `~`.
    pub fn from_yaml_file<P: AsRef<Path>>(path: P) -> std::result::Result<Self, NodeConfigError> {
        let expanded = expand(path.as_ref());
        let contents =
            fs::read_to_string(&expanded).map_err(|source| NodeConfigError::ReadFile {
                path: expanded.display().to_string(),
                source,
            })?;
        Self::from_yaml_str(&contents)
    }

    /// Parse and validate a `node.yaml` string.
    pub fn from_yaml_str(yaml: &str) -> std::result::Result<Self, NodeConfigError> {
        let config: Self = serde_yaml::from_str(yaml)?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> std::result::Result<(), NodeConfigError> {
        if self.solana.rpc.is_empty() || self.solana.rpc.iter().any(|url| url.trim().is_empty()) {
            return Err(NodeConfigError::Invalid(
                "solana.rpc must list at least one endpoint".into(),
            ));
        }
        Ok(())
    }

    /// Load `node.node_keypair` as a `SigningKey` (Ed25519 or ML-DSA-44).
    pub fn load_identity_key(&self) -> Result<SigningKey> {
        load_signing_key(&self.node.node_keypair).map_err(|err| {
            Error::Keypair(format!(
                "failed to load identity keypair from {}: {err}",
                self.node.node_keypair.display()
            ))
        })
    }

    /// Load `node.vote_keypair` as a `SigningKey` (Ed25519 or ML-DSA-44).
    pub fn load_vote_key(&self) -> Result<SigningKey> {
        load_signing_key(&self.node.vote_keypair).map_err(|err| {
            Error::Keypair(format!(
                "failed to load vote keypair from {}: {err}",
                self.node.vote_keypair.display()
            ))
        })
    }

    /// Load `https.identity_keypair` strictly as an Ed25519 keypair.
    pub fn load_tls_key(&self) -> Result<Ed25519Keypair> {
        Ed25519Keypair::try_load_json_file(&self.https.identity_keypair).map_err(|err| {
            Error::Keypair(format!(
                "failed to load TLS keypair from {}: {err}",
                self.https.identity_keypair.display()
            ))
        })
    }

    /// Local HTTP URL derived from `http.listen`.
    pub fn local_http_url(&self) -> String {
        local_http_url_from_listen(self.http.listen)
    }

    /// Advertised `host:port` when `network.host` is configured.
    pub fn advertised_address(&self) -> Option<String> {
        self.network
            .host
            .as_deref()
            .map(str::trim)
            .filter(|host| !host.is_empty())
            .map(|host| format!("{host}:{}", self.network.port))
    }

    /// Build an `RpcClient<SolanaRpc>` from this config's `solana` section
    /// (or an explicit single-URL override).
    pub fn build_rpc_client(&self, override_url: Option<&str>) -> Result<RpcClient<SolanaRpc>> {
        let endpoints = match override_url {
            Some(url) => vec![url.to_string()],
            None => self.solana.rpc.clone(),
        };
        let rpc_config = RpcConfig {
            endpoints,
            strategy: self.solana.rpc_strategy,
            ..RpcConfig::default()
        };
        RpcClient::new(rpc_config).map_err(Error::Rpc)
    }
}

fn default_node_name() -> String {
    "tape-node".to_string()
}

fn default_node_keypair_path() -> PathBuf {
    expand(Path::new("~/.config/solana/id.json"))
}

fn default_vote_keypair_path() -> PathBuf {
    expand(Path::new("~/.tape/vote.json"))
}

fn default_https_identity_keypair() -> PathBuf {
    expand(Path::new("~/.tape/tls.json"))
}

fn default_commission() -> BasisPoints {
    BasisPoints::zero()
}

fn default_rpc() -> Vec<String> {
    vec!["http://127.0.0.1:8899".to_string()]
}

fn default_http_listen() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 3420)
}

fn default_network_port() -> u16 {
    3430
}

fn deserialize_pathbuf<'de, D>(deserializer: D) -> std::result::Result<PathBuf, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = String::deserialize(deserializer)?;
    Ok(expand(Path::new(&raw)))
}

fn deserialize_socket_addr<'de, D>(deserializer: D) -> std::result::Result<SocketAddr, D::Error>
where
    D: Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    value.parse().map_err(serde::de::Error::custom)
}

#[cfg(test)]
mod tests {
    use super::*;

    const FULL_NODE_YAML: &str = r#"
node:
  name: "tape-node-1"
  node_keypair: "/etc/tape/identity.json"
  vote_keypair: "/etc/tape/vote.json"
  commission: 250
solana:
  rpc:
    - "http://cache:8899"
    - "https://devnet.example.com"
  rpc_strategy: round-robin
  start_slot: 12
network:
  host: "10.0.0.1"
  port: 3430
http:
  listen: "0.0.0.0:3420"
  timeout_secs: 7
  concurrency: 1024
  admission:
    anonymous_write_per_sec: 2
https:
  listen: "0.0.0.0:3430"
  identity_keypair: "/etc/tape/tls.json"
  auto_update: false
challenge:
  enabled: false
store:
  path: "/var/lib/tape/data"
  io_backend: posix
gateway:
  cache:
    max_bytes: 1073741824
recovery:
  max_fetches: 42
logging:
  filter: "debug"
metrics:
  enabled: false
"#;

    #[test]
    fn parses_real_node_yaml_and_ignores_runtime_sections() {
        let cfg = NodeConfig::from_yaml_str(FULL_NODE_YAML).expect("parse full node.yaml");
        assert_eq!(cfg.node.name, "tape-node-1");
        assert_eq!(
            cfg.node.node_keypair,
            PathBuf::from("/etc/tape/identity.json")
        );
        assert_eq!(cfg.node.vote_keypair, PathBuf::from("/etc/tape/vote.json"));
        assert_eq!(cfg.node.commission, BasisPoints(250));
        assert_eq!(
            cfg.solana.rpc,
            vec!["http://cache:8899", "https://devnet.example.com"]
        );
        assert_eq!(cfg.solana.rpc_strategy, EndpointStrategy::RoundRobin);
        assert_eq!(cfg.https.identity_keypair, PathBuf::from("/etc/tape/tls.json"));
        assert_eq!(cfg.local_http_url(), "http://127.0.0.1:3420");
        assert_eq!(cfg.advertised_address().as_deref(), Some("10.0.0.1:3430"));
    }

    #[test]
    fn expands_tilde_paths() {
        let cfg = NodeConfig::from_yaml_str(
            r#"
node:
  name: "tilde-test"
  node_keypair: "~/.tape/identity.json"
  vote_keypair: "~/.tape/vote.json"
https:
  identity_keypair: "~/.tape/tls.json"
"#,
        )
        .expect("parse tilde yaml");

        assert!(!cfg.node.node_keypair.to_string_lossy().starts_with('~'));
        assert!(!cfg.node.vote_keypair.to_string_lossy().starts_with('~'));
        assert!(!cfg.https.identity_keypair.to_string_lossy().starts_with('~'));
    }

    #[test]
    fn rejects_empty_rpc_endpoints() {
        let err = NodeConfig::from_yaml_str("solana:\n  rpc: []\n").unwrap_err();
        assert!(matches!(err, NodeConfigError::Invalid(_)));
    }

    #[test]
    fn local_http_url_maps_unspecified_and_explicit_addresses() {
        assert_eq!(
            local_http_url_from_listen(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 3420)),
            "http://127.0.0.1:3420"
        );
        assert_eq!(
            local_http_url_from_listen(SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 3421)),
            "http://[::1]:3421"
        );
        assert_eq!(
            local_http_url_from_listen(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(10, 0, 1, 9)),
                8080
            )),
            "http://10.0.1.9:8080"
        );
        assert_eq!(
            local_http_url_from_listen(SocketAddr::new(
                IpAddr::V6("2001:db8::5".parse().expect("ipv6")),
                9090
            )),
            "http://[2001:db8::5]:9090"
        );
    }
}
