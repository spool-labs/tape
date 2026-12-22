//! Shared runtime state for every command: config, RPC client, payer
//! keypair, active tape, chosen output format. Commands take `&Context`
//! and rely on it for everything environmental.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tape_cli_common::load_signing_key;
use tape_peer_http::HybridApi;
use tape_rpc_client::RpcClient;
use tape_rpc_solana::{RpcConfig, SolanaRpc};
use tape_core::encoding::ErasureCode;
use tape_crypto::address::Address;
use tape_sdk::bootstrap::BootstrapStore;
use tape_sdk::keys::operator::TapeOperator;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::metrics::InMemory;
use tape_sdk::tapedrive::Tapedrive;
use tape_sdk::{Gateway, SignatureScheme, SigningKey};

use crate::cassette;
use crate::cluster;
use crate::config::{self, CliConfig};
use crate::error::{Error, Result};
use crate::output::OutputFormat;
use crate::reader;
use crate::ui::console::Console;

/// Default public site domain, used unless the config, env, or cluster names another.
pub const DEFAULT_SITE_DOMAIN: &str = cluster::DEFAULT_SITE_DOMAIN;

/// The CLI uses this cluster when no flag, env or config sets one.
const DEFAULT_CLUSTER: &str = "edgenet";

/// A share lasts this long when no duration is specified.
pub const DEFAULT_SHARE_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// SDK client type shared across CLI commands (direct `HttpApi` by default,
/// upgraded in place with `.with_gateway(url)` when `--gateway` is configured).
pub type CliSdk = Tapedrive<SolanaRpc, HybridApi>;

/// Defaults and runtime state every command shares. Built once in `main`.
pub struct Context {
    pub rpc_endpoints: Vec<String>,
    pub gateway_url: Option<String>,
    pub payer: std::result::Result<SigningKey, String>,
    pub payer_path: PathBuf,
    pub config_path: PathBuf,
    pub config: CliConfig,
    pub active_cassette: Option<PathBuf>,
    pub encryption_key_path: Option<PathBuf>,
    pub site_domain: String,
    pub explorer_url: Option<String>,
    pub output: OutputFormat,
    pub console: Console,
    pub metrics: Option<Arc<InMemory>>,
}

impl Context {
    /// Resolve all global flags into a concrete runtime context.
    ///
    /// Precedence for each setting (highest wins):
    /// 1. command-line flag
    /// 2. environment variable
    /// 3. config file (`~/.tape/cli-config.yaml`)
    /// 4. hard-coded default
    #[allow(clippy::too_many_arguments)]
    pub fn load(
        cli_rpc_url: Option<String>,
        cli_gateway_url: Option<String>,
        cli_keypair: Option<PathBuf>,
        cli_config_path: Option<PathBuf>,
        cli_encryption_key: Option<PathBuf>,
        output: OutputFormat,
        console: Console,
        timings: bool,
    ) -> Result<Self> {
        let config_path = cli_config_path.unwrap_or_else(config::default_config_path);
        let cfg = CliConfig::load(&config_path)?;
        // the console is built before the config is read, and the config can ask for plain output too
        let console = match cfg.is_plain {
            true => console.plain(),
            false => console,
        };

        let rpc_url = cli_rpc_url
            .or_else(|| std::env::var("TAPE_RPC_URL").ok())
            .or_else(|| cfg.rpc_url.clone())
            .unwrap_or_else(|| DEFAULT_CLUSTER.to_string());
        let rpc_endpoints = cluster::user_endpoints(&rpc_url);

        let explicit_keypair = cli_keypair
            .or_else(|| std::env::var("TAPE_KEYPAIR").ok().map(PathBuf::from))
            .or_else(|| cfg.keypair.clone());
        let (keypair_path, payer) = match explicit_keypair {
            Some(path) => {
                let expanded = config::expand(&path);
                // a command that only reads starts without a wallet, so a failed load waits for `payer()`
                let payer = load_signing_key(&expanded).map_err(|error| error.to_string());
                (expanded, payer)
            }
            None => resolve_default_payer(
                &config::default_solana_keypair(),
                &config::default_tape_wallet(),
            ),
        };

        let active_cassette = cfg.active_cassette.clone().map(|p| config::expand(&p));
        let encryption_key_path = cli_encryption_key.map(|path| config::expand(&path));

        let site_domain = resolve_site_domain(
            std::env::var("TAPE_SITE_DOMAIN").ok().as_deref(),
            cfg.site_domain.as_deref(),
            &rpc_endpoints,
        );

        let explorer_url = cluster::resolve_explorer_url(&rpc_url, cfg.explorer_url.as_deref());

        Ok(Self {
            rpc_endpoints,
            gateway_url: cli_gateway_url,
            payer,
            payer_path: keypair_path,
            config_path,
            config: cfg,
            active_cassette,
            encryption_key_path,
            site_domain,
            explorer_url,
            output,
            console,
            metrics: timings.then(|| Arc::new(InMemory::new())),
        })
    }

    /// Build a bare RPC client. Used by commands that talk directly to the
    /// chain without needing the higher-level SDK (e.g. `tape balance`).
    pub fn rpc_client(&self) -> Result<RpcClient<SolanaRpc>> {
        RpcClient::new(RpcConfig {
            endpoints: self.rpc_endpoints.clone(),
            ..Default::default()
        })
        .map_err(|e| Error::Other(format!("rpc client: {e}")))
    }

    /// The wallet keypair, for a command that pays or shows the wallet.
    ///
    /// Fails with the reason the wallet file didn't load.
    pub fn payer(&self) -> Result<&SigningKey> {
        self.payer
            .as_ref()
            .map_err(|cause| Error::Keypair(cause.clone()))
    }

    /// Default signature scheme derived from the loaded wallet, falling back to Ed25519.
    pub fn default_key_scheme(&self) -> SignatureScheme {
        self.payer
            .as_ref()
            .map(SigningKey::scheme)
            .unwrap_or(SignatureScheme::Ed25519)
    }

    /// Build a base SDK client carrying bootstrap cache, payer, and metrics.
    fn base_sdk(&self) -> Result<CliSdk> {
        let rpc = SolanaRpc::new(RpcConfig {
            endpoints: self.rpc_endpoints.clone(),
            ..Default::default()
        })
        .map_err(|e| Error::Other(format!("solana rpc: {e}")))?;
        let sdk = Tapedrive::new_read_only(rpc)
            .with_bootstrap_cache(BootstrapStore::new(config::bootstrap_state_path()));
        let sdk = match &self.payer {
            Ok(payer) => sdk.with_payer(payer.clone()),
            Err(_) => sdk,
        };
        Ok(match &self.metrics {
            Some(metrics) => sdk.with_metrics(metrics.clone()),
            None => sdk,
        })
    }

    /// Upgrade a client with `.with_gateway(url)` when `--gateway` / `TAPE_GATEWAY_URL` is configured.
    fn finish_sdk(&self, sdk: CliSdk) -> Result<CliSdk> {
        match &self.gateway_url {
            Some(url) => sdk
                .with_gateway(url.clone())
                .map_err(|e| Error::Other(format!("gateway client: {e}"))),
            None => Ok(sdk),
        }
    }

    /// Build a Tapedrive SDK client. Used by `read`/`write` and catalog commands.
    ///
    /// The client reads without a wallet, carries the wallet when its file loaded,
    /// and routes reads/catalog/proofs/share-lists via `--gateway` when configured.
    pub fn sdk(&self) -> Result<CliSdk> {
        let sdk = self.base_sdk()?;
        self.finish_sdk(sdk)
    }

    /// Build an SDK client carrying `operator`'s signing identity (used to auto-sign
    /// `ReadAuth` on private reads and present over direct mTLS).
    ///
    /// Carries the payer wallet when loaded and routes reads/catalog/proofs/share-lists
    /// via `--gateway` when configured.
    pub fn operator_sdk(&self, operator: &impl TapeOperator) -> Result<CliSdk> {
        let identity = Arc::new(operator.signing_key().clone());
        self.identity_sdk(identity)
    }

    /// Build an SDK client carrying this machine's reader key identity.
    pub fn reader_sdk(&self) -> Result<CliSdk> {
        let identity = Arc::new(reader::load_with_default_scheme(self.default_key_scheme())?);
        self.identity_sdk(identity)
    }

    /// Build an SDK client carrying `identity` (direct mTLS + `ReadAuth` auto-signing,
    /// upgraded with `--gateway` when configured).
    fn identity_sdk(&self, identity: Arc<SigningKey>) -> Result<CliSdk> {
        let sdk = self.base_sdk()?.with_identity(identity);
        self.finish_sdk(sdk)
    }

    /// Build a read-only client that fetches decoded bytes through a gateway
    /// instead of reconstructing from storage nodes.
    pub fn gateway(&self, url: &str) -> Result<Gateway<SolanaRpc>> {
        let rpc = SolanaRpc::new(RpcConfig {
            endpoints: self.rpc_endpoints.clone(),
            ..Default::default()
        })
        .map_err(|e| Error::Other(format!("solana rpc: {e}")))?;
        let gateway = Tapedrive::new_gateway_read_only(rpc, url)
            .map_err(|e| Error::Other(format!("gateway client: {e}")))?;
        Ok(match &self.metrics {
            Some(metrics) => gateway.with_metrics(metrics.clone()),
            None => gateway,
        })
    }

    /// Resolve which tape keypair to operate on, preferring the CLI flag,
    /// falling back to the `use`'d default. Errors with a friendly message
    /// when neither is set.
    pub fn require_cassette(&self, flag: Option<&Path>) -> Result<PathBuf> {
        if let Some(path) = flag {
            return Ok(config::expand(path));
        }
        self.active_cassette
            .clone()
            .ok_or(Error::NoActiveCassette)
    }

    /// Load a cassette for a command that writes or reads private files
    ///
    /// The encryption key of `--encryption-key` is set on it, when one was given.
    pub fn load_cassette(&self, path: &Path) -> Result<TapeKey> {
        cassette::load_with_key(path, self.encryption_key_path.as_deref())
    }

    /// Find a tape's cassette on this machine: the flagged or active one, or
    /// the one saved under the tape's address.
    ///
    /// The encryption key of `--encryption-key` is set on it, when one was given.
    pub fn find_cassette(&self, flag: Option<&Path>, tape: Address) -> Result<Option<TapeKey>> {
        let chosen = self.require_cassette(flag).ok();
        let Some(mut key) = cassette::find(chosen.as_deref(), tape) else {
            return Ok(None);
        };
        if let Some(file) = &self.encryption_key_path {
            cassette::set_encryption_key(&mut key, file)?;
        }

        Ok(Some(key))
    }

    /// Public URL of a site published on `tape` under a normalized `prefix`.
    pub fn site_url(&self, tape: Address, prefix: &str) -> String {
        format!("https://{}.{}/{prefix}", tape.to_subdomain_label(), self.site_domain)
    }

    /// Explorer URL for an on-chain account (tape, track, or node), when the
    /// active cluster has a known Explorer.
    pub fn explorer_account_url(&self, address: &str) -> Option<String> {
        self.explorer_url
            .as_deref()
            .map(|base| cluster::explorer_account_url(base, address))
    }

    /// Faucet URL for the active cluster, when one is known.
    pub fn faucet_url(&self) -> Option<&'static str> {
        cluster::faucet_url_for_endpoints(&self.rpc_endpoints)
    }

    /// Persist the current in-memory config back to disk.
    pub fn save_config(&self) -> Result<()> {
        self.config.save(&self.config_path)?;
        Ok(())
    }
}

/// Load the default payer keypair, preferring the Solana CLI keypair and
/// falling back to `~/.tape/wallet.json` when present.
fn resolve_default_payer(
    solana_path: &Path,
    tape_wallet_path: &Path,
) -> (PathBuf, std::result::Result<SigningKey, String>) {
    let chosen = config::resolve_default_keypair(
        solana_path.to_path_buf(),
        tape_wallet_path.to_path_buf(),
    );
    if chosen.exists() {
        let payer = load_signing_key(&chosen).map_err(|error| error.to_string());
        return (chosen, payer);
    }
    let message = format!(
        "no wallet keypair found at {} or {}; run `tape keygen` to create one or pass `-k <PATH>`",
        solana_path.display(),
        tape_wallet_path.display(),
    );
    (chosen, Err(message))
}

/// Resolve the hosted-site domain with precedence: env -> config -> cluster endpoints.
fn resolve_site_domain(
    env_domain: Option<&str>,
    config_domain: Option<&str>,
    rpc_endpoints: &[String],
) -> String {
    env_domain
        .or(config_domain)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| cluster::site_domain_for_endpoints(rpc_endpoints).to_string())
}

/// The erasure code of the network this client talks to, read from the chain
pub async fn network_profile(sdk: &CliSdk) -> Result<ErasureCode> {
    let params = sdk.params().await?;
    Ok(params.profile)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tape_protocol::Api;

    use super::*;

    const WALLET_FILE: &str = "wallet.json";
    const CONFIG_FILE: &str = "cli-config.yaml";

    fn scratch(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("tape-context-{name}-{}", std::process::id()));
        fs::create_dir_all(&root).expect("create scratch");

        root
    }

    /// Load a context whose wallet and config paths sit under `root`
    fn load(root: &Path) -> Context {
        load_with_gateway(root, None)
    }

    fn load_with_gateway(root: &Path, gateway: Option<String>) -> Context {
        Context::load(
            Some("l".to_string()),
            gateway,
            Some(root.join(WALLET_FILE)),
            Some(root.join(CONFIG_FILE)),
            None,
            OutputFormat::Text,
            Console::detect(true),
            false,
        )
        .expect("load context")
    }

    // a reader with no wallet file gets a context and a client that reads, and only the wallet is refused
    #[test]
    fn no_wallet() {
        let root = scratch("no-wallet");
        let ctx = load(&root);

        let Err(error) = ctx.payer() else {
            panic!("a missing wallet file loaded");
        };
        let sdk = ctx.sdk().expect("reading client");

        assert!(matches!(error, Error::Keypair(_)));
        assert!(error.to_string().contains(WALLET_FILE));
        assert!(sdk.payer().is_err());
        fs::remove_dir_all(&root).expect("clean scratch");
    }

    // a wallet file that loads is the payer of the context and of its client (both Ed25519 and ML-DSA-44)
    #[test]
    fn wallet() {
        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let root = scratch(&format!("wallet-{scheme}"));
            let wallet_path = root.join(WALLET_FILE);
            let generated = cassette::generate(scheme).expect("generate wallet");
            cassette::save(&generated, &wallet_path).expect("save wallet");
            let saved = load_signing_key(&wallet_path).expect("wallet file");
            let ctx = load(&root);

            let payer = ctx.payer().expect("wallet");
            let sdk = ctx.sdk().expect("client");
            let client_payer = sdk.payer().expect("client payer");

            assert_eq!(payer.scheme(), scheme);
            assert_eq!(ctx.default_key_scheme(), scheme);
            assert_eq!(payer.address(), saved.address());
            assert_eq!(client_payer.address(), saved.address());
            fs::remove_dir_all(&root).expect("clean scratch");
        }
    }

    // operator_sdk carries the operator identity with no pre-baked ReadAuth and carries the wallet when loaded
    #[test]
    fn operator_sdk_direct_mtls() {
        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let root = scratch(&format!("operator-sdk-{scheme}"));
            let wallet_path = root.join(WALLET_FILE);
            cassette::save(
                &cassette::generate(scheme).expect("generate wallet"),
                &wallet_path,
            )
            .expect("save wallet");
            let ctx = load(&root);
            let operator = cassette::generate(scheme).expect("generate operator");

            let sdk = ctx.operator_sdk(&operator).expect("operator sdk");

            assert!(sdk.read_options.read_auth.is_none());
            assert_eq!(
                sdk.identity.as_ref().map(|k| k.address()),
                Some(operator.authority())
            );
            assert!(!sdk.api.is_gateway());
            assert!(sdk.payer().is_ok());
            fs::remove_dir_all(&root).expect("clean scratch");
        }
    }

    // when --gateway is configured, sdk and operator_sdk upgrade to HybridApi while keeping identity and payer
    #[test]
    fn operator_sdk_with_gateway() {
        let root = scratch("operator-sdk-gw");
        let wallet_path = root.join(WALLET_FILE);
        cassette::save(
            &cassette::generate(SignatureScheme::MlDsa44).expect("generate wallet"),
            &wallet_path,
        )
        .expect("save wallet");
        let ctx = load_with_gateway(&root, Some("http://127.0.0.1:8080".to_string()));
        let operator = cassette::generate(SignatureScheme::MlDsa44).expect("generate operator");

        let sdk = ctx.operator_sdk(&operator).expect("operator sdk");

        assert!(sdk.api.is_gateway());
        assert_eq!(
            sdk.identity.as_ref().map(|k| k.address()),
            Some(operator.authority())
        );
        assert!(sdk.payer().is_ok());
        fs::remove_dir_all(&root).expect("clean scratch");
    }

    // default wallet prefers solana id.json, falls back to ~/.tape/wallet.json, and suggests tape keygen when neither exists
    #[test]
    fn default_payer_fallback() {
        let root = scratch("default-payer");
        let solana_path = root.join("id.json");
        let wallet_path = root.join("wallet.json");

        let (chosen, result) = resolve_default_payer(&solana_path, &wallet_path);
        assert_eq!(chosen, solana_path);
        let err = result.expect_err("missing both wallets");
        assert!(err.contains("tape keygen"), "{err}");
        assert!(err.contains(&solana_path.display().to_string()), "{err}");
        assert!(err.contains(&wallet_path.display().to_string()), "{err}");

        let wallet_key = SigningKey::generate(SignatureScheme::MlDsa44).expect("generate wallet");
        wallet_key.write_keypair_file(&wallet_path).expect("save wallet");
        let (chosen, result) = resolve_default_payer(&solana_path, &wallet_path);
        assert_eq!(chosen, wallet_path);
        assert_eq!(result.expect("fallback wallet").address(), wallet_key.address());

        let solana_key = SigningKey::generate(SignatureScheme::Ed25519).expect("generate solana");
        solana_key.write_keypair_file(&solana_path).expect("save solana");
        let (chosen, result) = resolve_default_payer(&solana_path, &wallet_path);
        assert_eq!(chosen, solana_path);
        assert_eq!(result.expect("solana wallet").address(), solana_key.address());

        fs::remove_dir_all(&root).expect("clean scratch");
    }

    // site domain auto-infers edgenet.tape.site on edgenet and respects env/config overrides
    #[test]
    fn site_domain_inference_and_overrides() {
        let edgenet = cluster::user_endpoints("e");
        let devnet = cluster::user_endpoints("d");
        let local = cluster::user_endpoints("l");

        assert_eq!(
            resolve_site_domain(None, None, &edgenet),
            cluster::EDGENET_SITE_DOMAIN
        );
        assert_eq!(
            resolve_site_domain(None, None, &devnet),
            cluster::DEFAULT_SITE_DOMAIN
        );
        assert_eq!(
            resolve_site_domain(None, None, &local),
            cluster::DEFAULT_SITE_DOMAIN
        );
        assert_eq!(
            resolve_site_domain(None, Some("custom.example"), &edgenet),
            "custom.example"
        );
        assert_eq!(
            resolve_site_domain(Some("env.example"), Some("custom.example"), &edgenet),
            "env.example"
        );
        assert_eq!(
            resolve_site_domain(Some("   "), None, &edgenet),
            cluster::EDGENET_SITE_DOMAIN
        );

        let root = scratch("site-domain");
        let ctx_edgenet = Context::load(
            Some("e".to_string()),
            None,
            Some(root.join(WALLET_FILE)),
            Some(root.join(CONFIG_FILE)),
            None,
            OutputFormat::Text,
            Console::detect(true),
            false,
        )
        .expect("edgenet context");
        let tape = Address::new_unique();
        assert_eq!(
            ctx_edgenet.site_url(tape, ""),
            format!("https://{}.edgenet.tape.site/", tape.to_subdomain_label())
        );

        let cfg_path = root.join("override.yaml");
        fs::write(&cfg_path, "site_domain: my.gateway.test\n").expect("write config");
        let ctx_override = Context::load(
            Some("e".to_string()),
            None,
            Some(root.join(WALLET_FILE)),
            Some(cfg_path),
            None,
            OutputFormat::Text,
            Console::detect(true),
            false,
        )
        .expect("override context");
        assert_eq!(
            ctx_override.site_url(tape, ""),
            format!("https://{}.my.gateway.test/", tape.to_subdomain_label())
        );
        fs::remove_dir_all(&root).expect("clean scratch");
    }
}
