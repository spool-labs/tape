//! Cluster-name resolution — `l`/`d`/`e`/`t`/`m` magic letters map to Solana's
//! standard URLs (`localhost`, `devnet`, `edgenet`, `testnet`, `mainnet-beta`),
//! anything else is treated as a literal URL. Mirrors the solana CLI's
//! `-ul/-ud/-ut/-um` shorthand (plus `-ue` for Edgenet). The tape CLI tries
//! Tapedrive's RPC before Solana's for devnet and edgenet.

pub const LOCALHOST: &str = "http://127.0.0.1:8899";
pub const DEVNET: &str = "https://api.devnet.solana.com";
pub const EDGENET: &str = "https://edgenet.solana.com";
pub const TESTNET: &str = "https://api.testnet.solana.com";
pub const MAINNET_BETA: &str = "https://api.mainnet-beta.solana.com";

// Tapedrive's RPC endpoints for devnet and edgenet. These are faster than Solana's public
// endpoints and have a higher rate limit, but are not general purpose RPC endpoints. They only
// support the methods the tape CLI uses. 
// You can always fall back to Solana's public endpoints or host your own.

pub const TAPEDRIVE_DEVNET: &str = "https://devnet.tape.network";
pub const TAPEDRIVE_EDGENET: &str = "https://edgenet.tape.network";

pub const DEFAULT_SITE_DOMAIN: &str = "tape.site";
pub const SITE_DOMAIN: &str = DEFAULT_SITE_DOMAIN;
pub const EDGENET_SITE_DOMAIN: &str = "edgenet.tape.site";

pub const EXPLORER_URL: &str = "https://explorer.tape.network";
pub const EDGENET_EXPLORER_URL: &str = "https://explorer.edgenet.tape.network";

pub const DEVNET_FAUCET_URL: &str = "https://docs.tape.network/tapenet/access#get-tape";
pub const EDGENET_FAUCET_URL: &str = "https://tape.network/edgenet";

/// Resolve `-u <value>` into a concrete URL. Accepts single-letter shortcuts
/// `l` (`localhost`), `d` (`devnet`), `e` (`edgenet`), `t` (`testnet`), and
/// `m` (`mainnet` / `mainnet-beta`). Anything else passes through unchanged.
pub fn resolve(raw: &str) -> String {
    match raw {
        "l" | "localhost" => LOCALHOST.into(),
        "d" | "devnet" => DEVNET.into(),
        "e" | "edgenet" => EDGENET.into(),
        "t" | "testnet" => TESTNET.into(),
        "m" | "mainnet" | "mainnet-beta" => MAINNET_BETA.into(),
        other => other.into(),
    }
}

/// Resolve `-u <value>` into the URLs the tape CLI tries, in order. Devnet
/// and edgenet try Tapedrive's RPC first and fail over to Solana's public
/// endpoint; anything else resolves to the one URL [`resolve`] gives.
pub fn user_endpoints(raw: &str) -> Vec<String> {
    match raw {
        "d" | "devnet" => vec![TAPEDRIVE_DEVNET.into(), DEVNET.into()],
        "e" | "edgenet" => vec![TAPEDRIVE_EDGENET.into(), EDGENET.into()],
        other => vec![resolve(other)],
    }
}

/// Default hosted-site domain suffix for the selected cluster.
pub fn site_domain(raw: &str) -> &'static str {
    match raw.trim().trim_end_matches('/') {
        "e" | "edgenet" | EDGENET | TAPEDRIVE_EDGENET => EDGENET_SITE_DOMAIN,
        _ => DEFAULT_SITE_DOMAIN,
    }
}

/// Hosted-site domain for the configured RPC endpoints.
/// Returns Edgenet's domain when any endpoint targets Edgenet, otherwise the default domain.
pub fn site_domain_for_endpoints(endpoints: &[String]) -> &'static str {
    if endpoints
        .iter()
        .any(|ep| site_domain(ep) == EDGENET_SITE_DOMAIN)
    {
        EDGENET_SITE_DOMAIN
    } else {
        DEFAULT_SITE_DOMAIN
    }
}

/// Whether any configured RPC endpoint targets Edgenet.
pub fn is_edgenet_endpoints(endpoints: &[String]) -> bool {
    site_domain_for_endpoints(endpoints) == EDGENET_SITE_DOMAIN
}

/// Default Explorer base URL for the selected cluster, or `None` for
/// localhost and unrecognized custom RPCs.
pub fn explorer_url(raw: &str) -> Option<&'static str> {
    match raw.trim().trim_end_matches('/') {
        "d" | "devnet" | DEVNET | TAPEDRIVE_DEVNET => Some(EXPLORER_URL),
        "e" | "edgenet" | EDGENET | TAPEDRIVE_EDGENET => Some(EDGENET_EXPLORER_URL),
        _ => None,
    }
}

/// Faucet URL for the selected cluster, or None for localhost and custom RPCs.
pub fn faucet_url(raw: &str) -> Option<&'static str> {
    match raw.trim().trim_end_matches('/') {
        "e" | "edgenet" | EDGENET | TAPEDRIVE_EDGENET => Some(EDGENET_FAUCET_URL),
        "d" | "devnet" | DEVNET | TAPEDRIVE_DEVNET => Some(DEVNET_FAUCET_URL),
        _ => None,
    }
}

/// First known faucet URL matching any configured RPC endpoint.
pub fn faucet_url_for_endpoints(endpoints: &[String]) -> Option<&'static str> {
    endpoints.iter().find_map(|ep| faucet_url(ep))
}

/// Resolve the Explorer base URL using precedence:
/// `TAPE_EXPLORER_URL` env var -> `config_explorer` -> [`explorer_url(raw_rpc)`].
///
/// Trailing `/` characters are stripped, and empty strings resolve to `None`.
pub fn resolve_explorer_url(raw_rpc: &str, config_explorer: Option<&str>) -> Option<String> {
    let env_explorer = std::env::var("TAPE_EXPLORER_URL").ok();
    resolve_explorer_url_with(raw_rpc, env_explorer.as_deref(), config_explorer)
}

fn resolve_explorer_url_with(
    raw_rpc: &str,
    env_explorer: Option<&str>,
    config_explorer: Option<&str>,
) -> Option<String> {
    let candidate = env_explorer
        .or(config_explorer)
        .or_else(|| explorer_url(raw_rpc))?;
    let trimmed = candidate.trim().trim_end_matches('/');
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

/// Build an Explorer account URL (`<base>/account/<address>`).
pub fn explorer_account_url(base: &str, address: &str) -> String {
    format!("{}/account/{address}", base.trim_end_matches('/'))
}

/// Build an Explorer epoch URL (`<base>/account/epoch/<epoch>`).
pub fn explorer_epoch_url(base: &str, epoch: u64) -> String {
    format!("{}/account/epoch/{epoch}", base.trim_end_matches('/'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shortcuts_expand() {
        assert_eq!(resolve("l"), LOCALHOST);
        assert_eq!(resolve("d"), DEVNET);
        assert_eq!(resolve("e"), EDGENET);
        assert_eq!(resolve("t"), TESTNET);
        assert_eq!(resolve("m"), MAINNET_BETA);
    }

    #[test]
    fn long_shortcuts_expand() {
        assert_eq!(resolve("devnet"), DEVNET);
        assert_eq!(resolve("edgenet"), EDGENET);
        assert_eq!(resolve("mainnet-beta"), MAINNET_BETA);
    }

    #[test]
    fn url_passes_through() {
        assert_eq!(resolve("https://custom.rpc"), "https://custom.rpc");
    }

    #[test]
    fn devnet_endpoints() {
        assert_eq!(user_endpoints("d"), vec![TAPEDRIVE_DEVNET, DEVNET]);
        assert_eq!(user_endpoints("devnet"), vec![TAPEDRIVE_DEVNET, DEVNET]);
    }

    #[test]
    fn edgenet_endpoints() {
        assert_eq!(user_endpoints("e"), vec![TAPEDRIVE_EDGENET, EDGENET]);
        assert_eq!(user_endpoints("edgenet"), vec![TAPEDRIVE_EDGENET, EDGENET]);
    }

    #[test]
    fn explicit_endpoint() {
        assert_eq!(user_endpoints(DEVNET), vec![DEVNET]);
        assert_eq!(user_endpoints(EDGENET), vec![EDGENET]);
        assert_eq!(user_endpoints("l"), vec![LOCALHOST]);
    }

    #[test]
    fn site_domain_matches_cluster() {
        assert_eq!(site_domain("d"), DEFAULT_SITE_DOMAIN);
        assert_eq!(site_domain("devnet"), DEFAULT_SITE_DOMAIN);
        assert_eq!(site_domain("l"), DEFAULT_SITE_DOMAIN);
        assert_eq!(site_domain("e"), EDGENET_SITE_DOMAIN);
        assert_eq!(site_domain("edgenet"), EDGENET_SITE_DOMAIN);
        assert_eq!(site_domain(TAPEDRIVE_EDGENET), EDGENET_SITE_DOMAIN);
        assert_eq!(site_domain(EDGENET), EDGENET_SITE_DOMAIN);
        assert_eq!(
            site_domain("https://edgenet.tape.network/"),
            EDGENET_SITE_DOMAIN
        );
        assert_eq!(
            site_domain("https://edgenet.solana.com///"),
            EDGENET_SITE_DOMAIN
        );
    }

    #[test]
    fn site_domain_for_endpoints_detects_edgenet() {
        let edgenet = vec![
            "https://edgenet.tape.network/".to_string(),
            EDGENET.to_string(),
        ];
        assert_eq!(site_domain_for_endpoints(&edgenet), EDGENET_SITE_DOMAIN);

        let custom_then_edgenet = vec![
            "https://custom.rpc".to_string(),
            "https://edgenet.solana.com/".to_string(),
        ];
        assert_eq!(
            site_domain_for_endpoints(&custom_then_edgenet),
            EDGENET_SITE_DOMAIN
        );

        let devnet = vec![TAPEDRIVE_DEVNET.to_string(), DEVNET.to_string()];
        assert_eq!(site_domain_for_endpoints(&devnet), DEFAULT_SITE_DOMAIN);

        let local = vec![LOCALHOST.to_string()];
        assert_eq!(site_domain_for_endpoints(&local), DEFAULT_SITE_DOMAIN);
        assert_eq!(site_domain_for_endpoints(&[]), DEFAULT_SITE_DOMAIN);
    }

    #[test]
    fn explorer_url_matches_known_clusters_only() {
        assert_eq!(explorer_url("d"), Some(EXPLORER_URL));
        assert_eq!(explorer_url("devnet"), Some(EXPLORER_URL));
        assert_eq!(explorer_url(DEVNET), Some(EXPLORER_URL));
        assert_eq!(explorer_url(TAPEDRIVE_DEVNET), Some(EXPLORER_URL));
        assert_eq!(
            explorer_url(" https://devnet.tape.network/// "),
            Some(EXPLORER_URL)
        );

        assert_eq!(explorer_url("e"), Some(EDGENET_EXPLORER_URL));
        assert_eq!(explorer_url("edgenet"), Some(EDGENET_EXPLORER_URL));
        assert_eq!(explorer_url(EDGENET), Some(EDGENET_EXPLORER_URL));
        assert_eq!(explorer_url(TAPEDRIVE_EDGENET), Some(EDGENET_EXPLORER_URL));
        assert_eq!(
            explorer_url("https://edgenet.tape.network/"),
            Some(EDGENET_EXPLORER_URL)
        );

        assert_eq!(explorer_url("l"), None);
        assert_eq!(explorer_url("localhost"), None);
        assert_eq!(explorer_url(LOCALHOST), None);
        assert_eq!(explorer_url("https://custom.rpc"), None);
        assert_eq!(explorer_url("t"), None);
        assert_eq!(explorer_url("m"), None);
    }

    #[test]
    fn resolve_explorer_url_precedence_and_normalization() {
        // Env wins over config and cluster default, trimming trailing slashes.
        assert_eq!(
            resolve_explorer_url_with(
                "d",
                Some("https://env.explorer.example///"),
                Some("https://cfg.explorer.example/"),
            ),
            Some("https://env.explorer.example".to_string())
        );

        // Config wins over cluster default and works even for localhost/custom RPC.
        assert_eq!(
            resolve_explorer_url_with("l", None, Some("https://cfg.explorer.example/")),
            Some("https://cfg.explorer.example".to_string())
        );

        // Falls back to cluster default when neither env nor config is set.
        assert_eq!(
            resolve_explorer_url_with("e", None, None),
            Some(EDGENET_EXPLORER_URL.to_string())
        );
        assert_eq!(resolve_explorer_url_with("l", None, None), None);

        // Empty or slash-only overrides suppress the URL.
        assert_eq!(resolve_explorer_url_with("d", Some(""), None), None);
        assert_eq!(resolve_explorer_url_with("d", Some("   "), None), None);
        assert_eq!(resolve_explorer_url_with("d", Some("/"), None), None);
        assert_eq!(resolve_explorer_url_with("d", None, Some("")), None);
    }

    #[test]
    fn explorer_url_builders_format_paths() {
        assert_eq!(
            explorer_account_url("https://explorer.tape.network/", "Tape111"),
            "https://explorer.tape.network/account/Tape111"
        );
        assert_eq!(
            explorer_account_url(EDGENET_EXPLORER_URL, "Node111"),
            "https://explorer.edgenet.tape.network/account/Node111"
        );
        assert_eq!(
            explorer_epoch_url("https://explorer.tape.network/", 42),
            "https://explorer.tape.network/account/epoch/42"
        );
    }

    #[test]
    fn faucet_url_matches_known_clusters_only() {
        assert_eq!(faucet_url("e"), Some(EDGENET_FAUCET_URL));
        assert_eq!(faucet_url("edgenet"), Some(EDGENET_FAUCET_URL));
        assert_eq!(faucet_url(EDGENET), Some(EDGENET_FAUCET_URL));
        assert_eq!(faucet_url(TAPEDRIVE_EDGENET), Some(EDGENET_FAUCET_URL));
        assert_eq!(
            faucet_url("https://edgenet.tape.network/"),
            Some(EDGENET_FAUCET_URL)
        );

        assert_eq!(faucet_url("d"), Some(DEVNET_FAUCET_URL));
        assert_eq!(faucet_url("devnet"), Some(DEVNET_FAUCET_URL));
        assert_eq!(faucet_url(DEVNET), Some(DEVNET_FAUCET_URL));
        assert_eq!(faucet_url(TAPEDRIVE_DEVNET), Some(DEVNET_FAUCET_URL));
        assert_eq!(
            faucet_url("https://devnet.tape.network///"),
            Some(DEVNET_FAUCET_URL)
        );

        assert_eq!(faucet_url("l"), None);
        assert_eq!(faucet_url("localhost"), None);
        assert_eq!(faucet_url(LOCALHOST), None);
        assert_eq!(faucet_url("https://custom.rpc"), None);
        assert_eq!(faucet_url("t"), None);
        assert_eq!(faucet_url("m"), None);
    }

    #[test]
    fn faucet_url_for_endpoints_picks_first_match() {
        let edgenet = vec![
            "https://edgenet.tape.network/".to_string(),
            EDGENET.to_string(),
        ];
        assert_eq!(faucet_url_for_endpoints(&edgenet), Some(EDGENET_FAUCET_URL));

        let custom_then_devnet = vec![
            "https://custom.rpc/".to_string(),
            "https://api.devnet.solana.com/".to_string(),
        ];
        assert_eq!(
            faucet_url_for_endpoints(&custom_then_devnet),
            Some(DEVNET_FAUCET_URL)
        );

        let local = vec![LOCALHOST.to_string()];
        assert_eq!(faucet_url_for_endpoints(&local), None);
        assert_eq!(faucet_url_for_endpoints(&[]), None);
    }
}
