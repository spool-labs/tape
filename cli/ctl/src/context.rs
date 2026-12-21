use std::path::{Path, PathBuf};

use tape_cli_common::config::{self, CliConfig};
use tape_cli_common::ui::console::Console;
use tape_cli_common::{OutputFormat, cluster, load_signing_key};
use tape_crypto::SigningKey;
use tape_rpc_client::RpcClient;
use tape_rpc_solana::{EndpointStrategy, RpcConfig, SolanaRpc};

use crate::error::{Error, Result};
use crate::node_config::NodeConfig;

/// Shared state for `tape-ctl` operations.
///
/// Supports walletless read-only operation: constructing a `Context` never
/// fails when no default payer keypair exists on disk. Commands that require
/// a payer call [`Context::payer`] explicitly (while commands that sign with
/// `--identity` or `--vote` do not need a global payer at all).
pub struct Context {
    pub rpc: RpcClient<SolanaRpc>,
    pub rpc_url: String,
    pub rpc_endpoints: Vec<String>,
    pub explorer_url: Option<String>,
    pub output: OutputFormat,
    pub console: Console,
    payer: Option<SigningKey>,
    payer_path: Option<PathBuf>,
}

impl Context {
    /// Build a context directly from explicit inputs (walletless when `payer` is `None`).
    pub fn new(
        rpc_url: impl Into<String>,
        payer: Option<SigningKey>,
        output: OutputFormat,
    ) -> Result<Self> {
        let rpc_url = rpc_url.into();
        Self::with_rpc_endpoints(
            vec![rpc_url],
            EndpointStrategy::default(),
            payer,
            None,
            output,
        )
    }

    /// Build a context with an explicit RPC URL and payer keypair path
    /// (convenience constructor for library callers like `tape-admin`/`tape-network`).
    pub fn with_payer_path(rpc_url: impl Into<String>, payer_path: &Path) -> Result<Self> {
        let expanded = config::expand(payer_path);
        let payer = load_signing_key(&expanded)?;
        Self::with_rpc_endpoints(
            vec![rpc_url.into()],
            EndpointStrategy::default(),
            Some(payer),
            Some(expanded),
            OutputFormat::Text,
        )
    }

    /// Build a context from an explicit endpoint list and strategy.
    pub fn with_rpc_endpoints(
        endpoints: Vec<String>,
        strategy: EndpointStrategy,
        payer: Option<SigningKey>,
        payer_path: Option<PathBuf>,
        output: OutputFormat,
    ) -> Result<Self> {
        let rpc_url = endpoints
            .first()
            .cloned()
            .ok_or_else(|| Error::Config("at least one RPC endpoint is required".into()))?;
        let rpc_config = RpcConfig {
            endpoints: endpoints.clone(),
            strategy,
            ..Default::default()
        };
        let rpc = RpcClient::new(rpc_config)
            .map_err(|e| Error::Other(format!("create rpc client: {e}")))?;
        let explorer_url = cluster::resolve_explorer_url(&rpc_url, None);
        Ok(Self {
            rpc,
            rpc_url,
            rpc_endpoints: endpoints,
            explorer_url,
            output,
            console: Console::detect(output == OutputFormat::Json),
            payer,
            payer_path,
        })
    }

    /// Wrap an existing `RpcClient<SolanaRpc>` (useful for library adapters).
    pub fn from_rpc_client(
        rpc: RpcClient<SolanaRpc>,
        rpc_url: impl Into<String>,
        payer: Option<SigningKey>,
        output: OutputFormat,
    ) -> Self {
        let rpc_url = rpc_url.into();
        let explorer_url = cluster::resolve_explorer_url(&rpc_url, None);
        Self {
            rpc,
            rpc_endpoints: vec![rpc_url.clone()],
            rpc_url,
            explorer_url,
            output,
            console: Console::detect(output == OutputFormat::Json),
            payer,
            payer_path: None,
        }
    }

    /// Build a context from global CLI arguments, falling back to
    /// `~/.tape/cli-config.yaml` and default cluster settings without
    /// requiring a payer keypair on disk unless `-k/--keypair` was explicitly
    /// provided.
    pub fn from_global_args(
        cli_rpc_url: Option<String>,
        cli_keypair: Option<PathBuf>,
        cli_config_path: Option<PathBuf>,
        output: OutputFormat,
    ) -> Result<Self> {
        Self::from_global_args_with_node_config(
            cli_rpc_url,
            cli_keypair,
            cli_config_path,
            None,
            output,
        )
    }

    /// Same as [`Context::from_global_args`], also falling back to RPC
    /// endpoints from an already-loaded `node.yaml` when `-u/--url` was not
    /// explicitly supplied.
    pub fn from_global_args_with_node_config(
        cli_rpc_url: Option<String>,
        cli_keypair: Option<PathBuf>,
        cli_config_path: Option<PathBuf>,
        node_config: Option<&NodeConfig>,
        output: OutputFormat,
    ) -> Result<Self> {
        Self::from_global_args_with_console(
            cli_rpc_url,
            cli_keypair,
            cli_config_path,
            node_config,
            output,
            Console::detect(output == OutputFormat::Json),
        )
    }

    /// Same as [`Context::from_global_args_with_node_config`], wiring an
    /// already-constructed [`Console`] (and applying `plain: true` from
    /// `~/.tape/cli-config.yaml` when set).
    pub fn from_global_args_with_console(
        cli_rpc_url: Option<String>,
        cli_keypair: Option<PathBuf>,
        cli_config_path: Option<PathBuf>,
        node_config: Option<&NodeConfig>,
        output: OutputFormat,
        console: Console,
    ) -> Result<Self> {
        let config_path = cli_config_path.unwrap_or_else(config::default_config_path);
        let cfg = CliConfig::load(&config_path)?;
        let console = if cfg.is_plain {
            console.plain()
        } else {
            console
        };

        let (raw_rpc, endpoints, strategy) = if let Some(url) = cli_rpc_url {
            let endpoints = cluster::user_endpoints(&url);
            (url, endpoints, EndpointStrategy::default())
        } else if let Some(nc) = node_config {
            let raw = nc.solana.rpc.first().cloned().unwrap_or_default();
            let resolved = nc
                .solana
                .rpc
                .iter()
                .flat_map(|endpoint| cluster::user_endpoints(endpoint))
                .collect();
            (raw, resolved, nc.solana.rpc_strategy)
        } else {
            let url = cfg
                .rpc_url
                .clone()
                .unwrap_or_else(|| "edgenet".to_string());
            let endpoints = cluster::user_endpoints(&url);
            (url, endpoints, EndpointStrategy::default())
        };

        let (payer, payer_path) = match cli_keypair {
            Some(explicit) => {
                let expanded = config::expand(&explicit);
                let key = load_signing_key(&expanded)?;
                (Some(key), Some(expanded))
            }
            None => {
                let candidate = cfg
                    .keypair
                    .clone()
                    .unwrap_or_else(config::default_solana_keypair);
                let expanded = config::expand(&candidate);
                if expanded.exists() {
                    let key = load_signing_key(&expanded)?;
                    (Some(key), Some(expanded))
                } else {
                    (None, Some(expanded))
                }
            }
        };

        let mut ctx = Self::with_rpc_endpoints(endpoints, strategy, payer, payer_path, output)?;
        ctx.explorer_url = cluster::resolve_explorer_url(&raw_rpc, cfg.explorer_url.as_deref());
        ctx.console = console;
        Ok(ctx)
    }

    /// Explorer URL for an on-chain account (node, tape, or track), when the
    /// active cluster has a known Explorer.
    pub fn explorer_account_url(&self, address: &str) -> Option<String> {
        self.explorer_url
            .as_deref()
            .map(|base| cluster::explorer_account_url(base, address))
    }

    /// Explorer URL for an epoch, when the active cluster has a known Explorer.
    pub fn explorer_epoch_url(&self, epoch: u64) -> Option<String> {
        self.explorer_url
            .as_deref()
            .map(|base| cluster::explorer_epoch_url(base, epoch))
    }

    /// Return the loaded payer signing key, or `Error::MissingPayer` if none was
    /// configured or found on disk.
    pub fn payer(&self) -> Result<&SigningKey> {
        self.payer.as_ref().ok_or_else(|| {
            Error::MissingPayer(
                self.payer_path
                    .clone()
                    .unwrap_or_else(config::default_solana_keypair),
            )
        })
    }

    /// Return the loaded payer signing key if present.
    pub fn payer_opt(&self) -> Option<&SigningKey> {
        self.payer.as_ref()
    }

    /// Return the resolved payer keypair path, if any.
    pub fn payer_path(&self) -> Option<&Path> {
        self.payer_path.as_deref()
    }
}

#[cfg(test)]
mod tests {
    use tape_crypto::SignatureScheme;
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn walletless_context_succeeds_and_reports_missing_payer_on_demand() {
        let ctx = Context::new("http://127.0.0.1:8899", None, OutputFormat::Text)
            .expect("walletless context");
        assert!(ctx.payer_opt().is_none());
        assert!(matches!(ctx.payer(), Err(Error::MissingPayer(_))));
    }

    #[test]
    fn from_global_args_succeeds_without_existing_keypair() {
        let dir = TempDir::new().expect("temp dir");
        let missing_cfg = dir.path().join("cli-config.yaml");
        let missing_kp = dir.path().join("does-not-exist.json");
        std::fs::write(
            &missing_cfg,
            format!(
                "rpc_url: http://127.0.0.1:8899\nkeypair: {}\n",
                missing_kp.display()
            ),
        )
        .expect("write cli config");

        let ctx = Context::from_global_args(None, None, Some(missing_cfg), OutputFormat::Json)
            .expect("walletless global args context");
        assert_eq!(ctx.rpc_url, "http://127.0.0.1:8899");
        assert_eq!(ctx.output, OutputFormat::Json);
        assert!(ctx.payer_opt().is_none());
        assert!(matches!(ctx.payer(), Err(Error::MissingPayer(p)) if p == missing_kp));
    }

    #[test]
    fn loads_ed25519_and_ml_dsa_44_payers() {
        let dir = TempDir::new().expect("temp dir");

        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let key = SigningKey::generate(scheme).expect("generate key");
            let path = dir.path().join(format!("{scheme}.json"));
            key.write_keypair_file(&path).expect("write key");

            let ctx = Context::with_payer_path("http://127.0.0.1:8899", &path).expect("ctx");
            let payer = ctx.payer().expect("payer present");
            assert_eq!(payer.scheme(), scheme);
            assert_eq!(payer.address(), key.address());
        }
    }

    #[test]
    fn node_config_rpc_used_when_cli_url_omitted() {
        let dir = TempDir::new().expect("temp dir");
        let missing_cfg = dir.path().join("cli-config.yaml");
        let nc = NodeConfig::from_yaml_str(
            r#"
solana:
  rpc:
    - "http://10.0.0.5:8899"
  rpc_strategy: round-robin
"#,
        )
        .expect("parse node config");

        let ctx = Context::from_global_args_with_node_config(
            None,
            None,
            Some(missing_cfg.clone()),
            Some(&nc),
            OutputFormat::Text,
        )
        .expect("ctx from node config");
        assert_eq!(ctx.rpc_url, "http://10.0.0.5:8899");

        // Explicit CLI -u overrides node.yaml.
        let ctx_override = Context::from_global_args_with_node_config(
            Some("http://127.0.0.1:8899".into()),
            None,
            Some(missing_cfg),
            Some(&nc),
            OutputFormat::Text,
        )
        .expect("ctx with cli override");
        assert_eq!(ctx_override.rpc_url, "http://127.0.0.1:8899");
    }

    #[test]
    fn cli_config_plain_turns_console_plain() {
        let dir = TempDir::new().expect("temp dir");
        let cfg_path = dir.path().join("cli-config.yaml");
        std::fs::write(&cfg_path, "rpc_url: http://127.0.0.1:8899\nplain: true\n")
            .expect("write cli config");

        let ctx = Context::from_global_args_with_console(
            None,
            None,
            Some(cfg_path),
            None,
            OutputFormat::Text,
            Console::detect(false),
        )
        .expect("ctx with plain config");
        assert!(!ctx.console.is_live());
        assert!(!ctx.console.is_styled());
    }

    #[test]
    fn cluster_shortcuts_and_default_use_tapedrive_endpoints_first() {
        let dir = TempDir::new().expect("temp dir");
        let missing_cfg = dir.path().join("cli-config.yaml");

        let default_ctx = Context::from_global_args(
            None,
            None,
            Some(missing_cfg.clone()),
            OutputFormat::Text,
        )
        .expect("default edgenet context");
        assert_eq!(default_ctx.rpc_url, cluster::TAPEDRIVE_EDGENET);
        assert_eq!(
            default_ctx.rpc_endpoints,
            vec![cluster::TAPEDRIVE_EDGENET, cluster::EDGENET]
        );

        let devnet_ctx = Context::from_global_args(
            Some("d".into()),
            None,
            Some(missing_cfg.clone()),
            OutputFormat::Text,
        )
        .expect("devnet shortcut context");
        assert_eq!(
            devnet_ctx.rpc_endpoints,
            vec![cluster::TAPEDRIVE_DEVNET, cluster::DEVNET]
        );

        let edgenet_ctx = Context::from_global_args(
            Some("e".into()),
            None,
            Some(missing_cfg),
            OutputFormat::Text,
        )
        .expect("edgenet shortcut context");
        assert_eq!(edgenet_ctx.rpc_url, cluster::TAPEDRIVE_EDGENET);
        assert_eq!(
            edgenet_ctx.rpc_endpoints,
            vec![cluster::TAPEDRIVE_EDGENET, cluster::EDGENET]
        );
        assert_eq!(
            default_ctx.explorer_account_url("Node111").as_deref(),
            Some("https://explorer.edgenet.tape.network/account/Node111")
        );
        assert_eq!(
            devnet_ctx.explorer_account_url("Node111").as_deref(),
            Some("https://explorer.tape.network/account/Node111")
        );
        assert_eq!(
            edgenet_ctx.explorer_epoch_url(7).as_deref(),
            Some("https://explorer.edgenet.tape.network/account/epoch/7")
        );
    }

    #[test]
    fn explorer_url_respects_config_and_omits_localhost() {
        let local = Context::new("http://127.0.0.1:8899", None, OutputFormat::Text)
            .expect("local context");
        assert!(local.explorer_url.is_none());
        assert!(local.explorer_account_url("Node111").is_none());
        assert!(local.explorer_epoch_url(1).is_none());

        let dir = TempDir::new().expect("temp dir");
        let cfg_path = dir.path().join("cli-config.yaml");
        std::fs::write(
            &cfg_path,
            "rpc_url: http://127.0.0.1:8899\nexplorer_url: https://local.explorer.test/\n",
        )
        .expect("write cli config");
        let custom = Context::from_global_args(None, None, Some(cfg_path), OutputFormat::Text)
            .expect("custom explorer context");
        assert_eq!(
            custom.explorer_account_url("Node111").as_deref(),
            Some("https://local.explorer.test/account/Node111")
        );
        assert_eq!(
            custom.explorer_epoch_url(42).as_deref(),
            Some("https://local.explorer.test/account/epoch/42")
        );
    }
}
