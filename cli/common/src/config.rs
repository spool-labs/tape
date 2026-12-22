//! CLI config persisted at `~/.tape/cli-config.yaml`. Shared across
//! tape CLI tools.
//!
//! Everything here is optional. A fresh install has no config file; defaults
//! are filled in by the caller's context loader.

use std::ops::Not;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

const DEFAULT_SUBDIR: &str = ".tape";
const DEFAULT_CONFIG_FILE: &str = "cli-config.yaml";

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("io error at {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    #[error("config parse: {0}")]
    Parse(String),
}

pub type Result<T> = std::result::Result<T, ConfigError>;

/// Unified config shared by every tape CLI tool.
///
/// - `rpc_url`, `keypair` — used across tape CLI tools.
/// - `active_cassette`, `site_domain`, `is_plain` — used by `tape`; other tools ignore them.
///
/// Unset fields are serialized as absent (not null) so hand-edited files
/// stay tidy.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CliConfig {
    /// Default RPC URL (overridden by `-u` or env).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rpc_url: Option<String>,

    /// Default payer/treasury keypair path (overridden by `-k` or env).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keypair: Option<PathBuf>,

    /// Currently-selected cassette (user CLI only). Set by `tape use`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_cassette: Option<PathBuf>,

    /// Domain serving tape sites as `<label>.<domain>` (user CLI only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub site_domain: Option<String>,

    /// Explorer base URL (overridden by `TAPE_EXPLORER_URL` env var).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub explorer_url: Option<String>,

    /// Print plain text with no live progress, as `--plain` does (user CLI only).
    #[serde(default, rename = "plain", skip_serializing_if = "Not::not")]
    pub is_plain: bool,
}

impl CliConfig {
    pub fn load(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.display().to_string(),
            source,
        })?;
        serde_yaml::from_str(&raw).map_err(|e| ConfigError::Parse(e.to_string()))
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|source| ConfigError::Io {
                path: parent.display().to_string(),
                source,
            })?;
        }
        let yaml = serde_yaml::to_string(self).map_err(|e| ConfigError::Parse(e.to_string()))?;
        std::fs::write(path, yaml).map_err(|source| ConfigError::Io {
            path: path.display().to_string(),
            source,
        })?;
        Ok(())
    }
}

/// Default path to the config file: `~/.tape/cli-config.yaml`.
pub fn default_config_path() -> PathBuf {
    base_dir().join(DEFAULT_CONFIG_FILE)
}

/// Root of local tape CLI state (`~/.tape/`).
pub fn base_dir() -> PathBuf {
    dirs::home_dir()
        .map(|h| h.join(DEFAULT_SUBDIR))
        .unwrap_or_else(|| PathBuf::from(DEFAULT_SUBDIR))
}

/// Default cassette-keypair directory: `~/.tape/cassettes/`.
pub fn cassettes_dir() -> PathBuf {
    base_dir().join("cassettes")
}

/// Default bootstrap cache: `~/.tape/bootstrap.state`.
pub fn bootstrap_state_path() -> PathBuf {
    base_dir().join("bootstrap.state")
}

/// Expand a leading `~/` in paths relative to `$HOME`.
pub fn expand(path: &Path) -> PathBuf {
    let s = match path.to_str() {
        Some(s) => s,
        None => return path.to_path_buf(),
    };
    if let Some(rest) = s.strip_prefix("~/") {
        if let Some(home) = dirs::home_dir() {
            return home.join(rest);
        }
    } else if s == "~" {
        if let Some(home) = dirs::home_dir() {
            return home;
        }
    }
    path.to_path_buf()
}

/// Default Solana CLI keypair path (`~/.config/solana/id.json`).
pub fn default_solana_keypair() -> PathBuf {
    dirs::home_dir()
        .map(|h| h.join(".config/solana/id.json"))
        .unwrap_or_else(|| PathBuf::from("~/.config/solana/id.json"))
}

/// Default tape CLI wallet keypair path (`~/.tape/wallet.json`).
pub fn default_tape_wallet() -> PathBuf {
    base_dir().join("wallet.json")
}

/// Default payer keypair path when none was set via CLI, env, or config.
/// Prefers `~/.config/solana/id.json` if it exists, otherwise falls back to
/// `~/.tape/wallet.json` when present.
pub fn default_keypair() -> PathBuf {
    resolve_default_keypair(default_solana_keypair(), default_tape_wallet())
}

/// Choose between the Solana CLI keypair path and the tape wallet fallback path.
pub fn resolve_default_keypair(solana_path: PathBuf, tape_wallet_path: PathBuf) -> PathBuf {
    if solana_path.exists() {
        return solana_path;
    }
    if tape_wallet_path.exists() {
        return tape_wallet_path;
    }
    solana_path
}

#[cfg(test)]
mod tests {
    use super::*;

    // the file's key is `plain`, and a config that never set it writes no such key
    #[test]
    fn plain_key() {
        let config: CliConfig = serde_yaml::from_str("plain: true").expect("parse config");
        assert!(config.is_plain);

        let written = serde_yaml::to_string(&CliConfig::default()).expect("write config");
        assert!(!written.contains("plain"));
    }

    // Solana CLI keypair wins when present; tape wallet is used when only it exists
    #[test]
    fn default_keypair_fallback_order() {
        let dir = std::env::temp_dir().join(format!(
            "tape-cli-common-default-kp-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let solana = dir.join("id.json");
        let wallet = dir.join("wallet.json");

        // Neither exists -> returns Solana path.
        assert_eq!(
            resolve_default_keypair(solana.clone(), wallet.clone()),
            solana
        );

        // Only tape wallet exists -> falls back to tape wallet.
        std::fs::write(&wallet, b"[]").expect("write wallet");
        assert_eq!(
            resolve_default_keypair(solana.clone(), wallet.clone()),
            wallet
        );

        // Both exist -> Solana keypair wins.
        std::fs::write(&solana, b"[]").expect("write solana keypair");
        assert_eq!(
            resolve_default_keypair(solana.clone(), wallet.clone()),
            solana
        );

        std::fs::remove_dir_all(&dir).expect("clean temp dir");
    }
}
