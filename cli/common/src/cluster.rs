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

pub const SITE_DOMAIN: &str = "tape.site";
pub const EDGENET_SITE_DOMAIN: &str = "edgenet.tape.site";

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
    match raw {
        "e" | "edgenet" | EDGENET | TAPEDRIVE_EDGENET => EDGENET_SITE_DOMAIN,
        _ => SITE_DOMAIN,
    }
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
        assert_eq!(site_domain("d"), SITE_DOMAIN);
        assert_eq!(site_domain("devnet"), SITE_DOMAIN);
        assert_eq!(site_domain("e"), EDGENET_SITE_DOMAIN);
        assert_eq!(site_domain("edgenet"), EDGENET_SITE_DOMAIN);
        assert_eq!(site_domain(TAPEDRIVE_EDGENET), EDGENET_SITE_DOMAIN);
        assert_eq!(site_domain(EDGENET), EDGENET_SITE_DOMAIN);
    }
}
