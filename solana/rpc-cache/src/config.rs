//! Config file + CLI-arg merging. YAML on disk, `${VAR}` substitution
//! borrowed from `tape-network`'s settings loader.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use regex::Regex;
use reqwest::Url;
use serde::Deserialize;
use tape_forwarded::cidr::CidrBlock;

use crate::upstream::route::Route;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    /// Address the proxy binds to (e.g. `0.0.0.0:8899`).
    pub listen: SocketAddr,

    /// Upstream Solana RPC providers in preference order. The first serves
    /// every request it can; the next takes what the first fails.
    pub upstreams: Vec<UpstreamConfig>,

    /// Upstream requests allowed in flight at once, for each upstream and
    /// route. Caps the burst when many fills land together, and keeps hung
    /// block fetches from holding back reads and sends.
    #[serde(default)]
    pub max_in_flight: RouteLimits,

    /// How long one upstream attempt may take before the request moves on
    /// to the next upstream, for each route.
    #[serde(default)]
    pub deadlines: RouteDeadlines,

    /// When a route on one upstream stops serving, and how it is tested
    /// until it serves again.
    #[serde(default)]
    pub failover: FailoverConfig,

    /// A public RPC on the same chain, read only for its tip. An upstream
    /// that falls far behind it counts as behind the cluster. Optional.
    #[serde(default)]
    pub reference: Option<String>,

    /// Per-method TTL overrides. Keys are canonical JSON-RPC method names
    /// (e.g. `getSlot`). Values are duration strings: `500ms`, `2s`, `5m`.
    #[serde(default, with = "humantime_map")]
    pub ttls: HashMap<String, Duration>,

    /// How long requests to an upstream hold off after it answers 429, when
    /// it doesn't send a `Retry-After` header. Default 10 s.
    #[serde(default = "default_min_429", with = "humantime_serde")]
    pub min_429_delay: Duration,

    /// Write a structured line to stderr for every transaction submit
    /// (`sendTransaction` etc). Used to identify which callers spam
    /// which submit paths. Default true.
    #[serde(default = "default_true")]
    pub log_submits: bool,

    /// Max number of cache entries kept in memory. 10k is plenty for a
    /// 20-node fleet; bump if you see churn. Applies to the moka cache
    /// for non-block JSON-RPC methods (getSlot, getAccountInfo, etc).
    #[serde(default = "default_capacity")]
    pub max_entries: u64,

    /// API key required as `?api=<key>` on every JSON-RPC request.
    /// Purely a port-scanner filter — not a security boundary.
    /// `/v1/health` and `/v1/stats` are intentionally unauthed. Required
    /// unless `public` is set; a public instance takes no key.
    #[serde(default)]
    pub api_key: Option<String>,

    /// Serve the tape CLI to anyone: gate methods, meter callers, and skip
    /// block ingest. See `docs/public-rpc.md`.
    #[serde(default)]
    pub public: Option<PublicConfig>,

    /// Soft byte ceiling for the blocks the slot store keeps in memory, in
    /// front of its file. The least recently read go first. 4 GiB by default.
    #[serde(default = "default_slot_store_max_bytes")]
    pub slot_store_max_bytes: u64,

    /// The slot store's SQLite file, relative to the working directory. It
    /// keeps the filtered blocks across restarts. A public instance opens none.
    #[serde(default = "default_slot_store_path")]
    pub slot_store_path: PathBuf,

    /// How many whole epochs of history to fill below the current epoch at
    /// bootstrap. 0 = current epoch only (from its start slot); 1 = also the
    /// previous epoch, etc. Widening this lets a reader that bootstraps from
    /// an older snapshot still find its blocks here instead of hitting the
    /// validator's prune window. Default 1.
    #[serde(default = "default_bootstrap_lookback_epochs")]
    pub bootstrap_lookback_epochs: u64,

    /// Filter target. Any tx referencing one of these programs (via
    /// account_keys, loaded_addresses, or `Program <id> invoke` log
    /// lines) is kept. All other txs are dropped from the stored block.
    /// Defaults to the four tape-network programs.
    #[serde(default = "default_filter_program_ids")]
    pub filter_program_ids: Vec<String>,
}

/// One upstream provider
#[derive(Debug, Clone, Deserialize)]
pub struct UpstreamConfig {
    /// Short name for logs and stats, such as `triton`
    pub name: String,

    /// The endpoint, without its key
    pub url: String,

    /// Headers sent with every request, for providers that take their key
    /// in a header (Triton's `x-token`)
    #[serde(default)]
    pub headers: HashMap<String, Secret>,

    /// Query parameters sent with every request, for providers that take
    /// their key in the url (Helius's `api-key`)
    #[serde(default)]
    pub query: HashMap<String, Secret>,

    /// Requests per second this upstream may take, for a provider that bills
    /// per request. Requests past it wait for the next free slot. Unlimited
    /// when unset.
    #[serde(default)]
    pub max_per_second: Option<f64>,
}

/// A config value that carries a credential, which `Debug` never shows
#[derive(Clone, Deserialize)]
#[serde(transparent)]
pub struct Secret(String);

impl Secret {
    /// The credential itself, for the request that carries it
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// The longest a route's deadline may be
///
/// A request someone waits on has 20 s upstream in all (`CALLER_WAIT`), and
/// it must fit one full attempt on two upstreams with time to spare.
pub const MAX_ROUTE_DEADLINE: Duration = Duration::from_secs(9);

/// Requests in flight at once on one upstream, for each route
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct RouteLimits {
    /// `getSlot`
    pub tip: usize,
    /// `getBlock` and `getBlocks`
    pub blocks: usize,
    /// `getProgramAccounts`
    pub scans: usize,
    /// Transaction submits
    pub sends: usize,
    /// Everything else
    pub reads: usize,
}

impl RouteLimits {
    /// The limit for one route
    pub fn of(&self, route: Route) -> usize {
        match route {
            Route::Tip => self.tip,
            Route::Blocks => self.blocks,
            Route::Scans => self.scans,
            Route::Sends => self.sends,
            Route::Reads => self.reads,
        }
    }
}

impl Default for RouteLimits {
    fn default() -> Self {
        Self { tip: 2, blocks: 16, scans: 4, sends: 8, reads: 16 }
    }
}

/// How long one attempt may take on one upstream, for each route
///
/// Healthy upstreams answer in well under a second; the slowest healthy
/// Triton call measured took 166 ms. A filtered `getProgramAccounts` can
/// take seconds, so scans get longer. None may pass `MAX_ROUTE_DEADLINE`.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct RouteDeadlines {
    /// `getSlot`
    #[serde(with = "humantime_serde")]
    pub tip: Duration,
    /// `getBlock` and `getBlocks`
    #[serde(with = "humantime_serde")]
    pub blocks: Duration,
    /// `getProgramAccounts`
    #[serde(with = "humantime_serde")]
    pub scans: Duration,
    /// Transaction submits
    #[serde(with = "humantime_serde")]
    pub sends: Duration,
    /// Everything else
    #[serde(with = "humantime_serde")]
    pub reads: Duration,
}

impl RouteDeadlines {
    /// The deadline for one route
    pub fn of(&self, route: Route) -> Duration {
        match route {
            Route::Tip => self.tip,
            Route::Blocks => self.blocks,
            Route::Scans => self.scans,
            Route::Sends => self.sends,
            Route::Reads => self.reads,
        }
    }
}

impl Default for RouteDeadlines {
    fn default() -> Self {
        Self {
            tip: Duration::from_secs(1),
            blocks: Duration::from_secs(4),
            scans: Duration::from_secs(8),
            sends: Duration::from_secs(5),
            reads: Duration::from_secs(5),
        }
    }
}

/// When one upstream's route stops serving, and how it comes back
///
/// A route opens on `bad_in_a_row` bad outcomes in a row that span at least
/// `bad_run_span`, or when at least `min_samples` outcomes in `window` are
/// `bad_share` bad. It stays open for `dwell`, doubled for each trip since
/// `trips_reset` passed without one, up to `max_dwell`. Then it is
/// half-open: it serves nothing, one in `shadow_every` requests another
/// upstream answered is copied to it, and a probe goes to it every
/// `probe_every`. `good_to_close` good outcomes in a row close it. An
/// upstream that serves no route gets a check every `standby_every`, so a
/// dead fallback shows before it is needed.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(default)]
pub struct FailoverConfig {
    /// Bad outcomes in a row that open a route
    pub bad_in_a_row: u32,
    /// The least time a run of bad outcomes must span, so one stall that
    /// fails every request in flight at once counts as one event
    #[serde(with = "humantime_serde")]
    pub bad_run_span: Duration,
    /// How far back the share of bad outcomes looks
    #[serde(with = "humantime_serde")]
    pub window: Duration,
    /// Outcomes the window needs before its share counts
    pub min_samples: usize,
    /// The share of bad outcomes in the window that opens a route
    pub bad_share: f64,
    /// How long the first trip keeps a route open
    #[serde(with = "humantime_serde")]
    pub dwell: Duration,
    /// The longest a route stays open
    #[serde(with = "humantime_serde")]
    pub max_dwell: Duration,
    /// A stretch this long without a trip resets the doubling
    #[serde(with = "humantime_serde")]
    pub trips_reset: Duration,
    /// Good outcomes in a row that close a half-open route
    pub good_to_close: u32,
    /// One in this many requests another upstream answered is copied to a half-open route
    pub shadow_every: u64,
    /// How often half-open routes get a probe
    #[serde(with = "humantime_serde")]
    pub probe_every: Duration,
    /// How often an upstream that serves no route gets a check
    #[serde(with = "humantime_serde")]
    pub standby_every: Duration,
}

impl Default for FailoverConfig {
    fn default() -> Self {
        Self {
            bad_in_a_row: 3,
            bad_run_span: Duration::from_secs(1),
            window: Duration::from_secs(30),
            min_samples: 10,
            bad_share: 0.5,
            dwell: Duration::from_secs(120),
            max_dwell: Duration::from_secs(30 * 60),
            trips_reset: Duration::from_secs(3600),
            good_to_close: 10,
            shadow_every: 10,
            probe_every: Duration::from_secs(5),
            standby_every: Duration::from_secs(600),
        }
    }
}

/// Limits for a public instance.
#[derive(Debug, Clone, Deserialize)]
pub struct PublicConfig {
    /// The proxy trusts `X-Forwarded-For` from these addresses. Loopback
    /// covers nginx on the same host.
    #[serde(default = "default_trusted_proxies")]
    pub trusted_proxies: Vec<CidrBlock>,

    /// Each caller's bucket refills this many requests per second. Default 20.
    #[serde(default = "default_caller_per_second")]
    pub caller_per_second: f64,

    /// Each caller may send this many requests at once. Default 200, about
    /// eight 1 MiB writes.
    #[serde(default = "default_caller_burst")]
    pub caller_burst: f64,

    /// All callers together may send this many requests per second upstream.
    /// The upstream key is shared with the fleet cache, so this keeps public
    /// traffic off the nodes' quota. Default 50.
    #[serde(default = "default_upstream_per_second")]
    pub upstream_per_second: f64,

    /// All callers together may send this many upstream requests at once.
    /// Default 100.
    #[serde(default = "default_upstream_burst")]
    pub upstream_burst: f64,
}

fn default_trusted_proxies() -> Vec<CidrBlock> {
    vec![
        CidrBlock::from(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        CidrBlock::from(IpAddr::V6(Ipv6Addr::LOCALHOST)),
    ]
}

fn default_caller_per_second() -> f64 {
    20.0
}

fn default_caller_burst() -> f64 {
    200.0
}

fn default_upstream_per_second() -> f64 {
    50.0
}

fn default_upstream_burst() -> f64 {
    100.0
}

fn default_min_429() -> Duration {
    Duration::from_secs(10)
}

fn default_true() -> bool {
    true
}

fn default_capacity() -> u64 {
    10_000
}

fn default_slot_store_max_bytes() -> u64 {
    4 * 1024 * 1024 * 1024
}

fn default_slot_store_path() -> PathBuf {
    PathBuf::from("rpc-cache-blocks.db")
}

fn default_bootstrap_lookback_epochs() -> u64 {
    1
}

fn default_filter_program_ids() -> Vec<String> {
    vec![
        tape_api::program::tapedrive::ID.to_string(),
        tape_api::program::exchange::ID.to_string(),
        tape_api::program::staking::ID.to_string(),
        tape_api::program::token::ID.to_string(),
    ]
}

impl Config {
    pub fn from_file(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        let substituted = substitute_env(&raw)?;
        let config: Config = serde_yaml::from_str(&substituted)
            .with_context(|| format!("parsing config {}", path.display()))?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if self.public.is_none() && self.api_key.is_none() {
            bail!("`api_key` is required unless `public` is set");
        }
        if self.upstreams.is_empty() {
            bail!("`upstreams` needs at least one upstream");
        }
        let mut names = HashSet::new();
        for upstream in &self.upstreams {
            if upstream.name.is_empty() {
                bail!("every upstream needs a `name`");
            }
            if !names.insert(upstream.name.as_str()) {
                bail!("upstream name `{}` appears twice", upstream.name);
            }
            if upstream.max_per_second.is_some_and(|rate| rate.is_nan() || rate <= 0.0) {
                bail!("upstream `{}`: `max_per_second` must be above zero", upstream.name);
            }
            check_keyless(&upstream.url, &format!("upstream `{}`", upstream.name))?;
        }
        if let Some(reference) = &self.reference {
            check_keyless(reference, "`reference`")?;
        }
        for route in Route::ALL {
            let deadline = self.deadlines.of(route);
            if deadline.is_zero() || deadline > MAX_ROUTE_DEADLINE {
                let most = humantime::format_duration(MAX_ROUTE_DEADLINE);
                bail!("`deadlines.{}` must be above zero and at most {most}", route.name());
            }
        }
        self.failover.validate()
    }
}

/// Refuse a url that carries a query or credentials, which logs and stats would then show
///
/// The error leaves the url out, since that is where the key would be.
fn check_keyless(url: &str, what: &str) -> Result<()> {
    let parsed = Url::parse(url).map_err(|error| anyhow!("{what}: invalid url: {error}"))?;
    let has_credentials = !parsed.username().is_empty() || parsed.password().is_some();
    if parsed.query().is_some() || has_credentials {
        bail!("{what}: the url carries a query or credentials; put a key in `headers` or `query`");
    }
    Ok(())
}

impl FailoverConfig {
    fn validate(&self) -> Result<()> {
        let counts = [self.bad_in_a_row as u64, self.min_samples as u64, self.good_to_close as u64, self.shadow_every];
        if counts.contains(&0) {
            bail!("`failover` counts must be at least 1");
        }
        if self.bad_share.is_nan() || self.bad_share <= 0.0 || self.bad_share > 1.0 {
            bail!("`failover.bad_share` must be above 0 and at most 1");
        }
        let periods = [
            self.bad_run_span,
            self.window,
            self.dwell,
            self.max_dwell,
            self.probe_every,
            self.standby_every,
        ];
        if periods.contains(&Duration::ZERO) {
            bail!("`failover` durations must be above zero");
        }
        Ok(())
    }
}

fn substitute_env(input: &str) -> Result<String> {
    let re = Regex::new(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}").unwrap();
    let mut out = String::with_capacity(input.len());
    let mut last_end = 0usize;
    for cap in re.captures_iter(input) {
        let whole = cap.get(0).unwrap();
        let name = cap.get(1).unwrap().as_str();
        out.push_str(&input[last_end..whole.start()]);
        let value = std::env::var(name)
            .map_err(|_| anyhow!("environment variable `{name}` is not set"))?;
        out.push_str(&value);
        last_end = whole.end();
    }
    out.push_str(&input[last_end..]);
    Ok(out)
}

/// YAML deserializer for `HashMap<String, Duration>` using the
/// human-readable string format (e.g. `"30s"`).
mod humantime_map {
    use std::collections::HashMap;
    use std::time::Duration;

    use serde::{Deserialize, Deserializer};

    pub fn deserialize<'de, D: Deserializer<'de>>(
        de: D,
    ) -> Result<HashMap<String, Duration>, D::Error> {
        let raw: HashMap<String, String> = HashMap::deserialize(de)?;
        raw.into_iter()
            .map(|(k, v)| {
                humantime::parse_duration(&v)
                    .map(|d| (k, d))
                    .map_err(serde::de::Error::custom)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Set only by `env_keys`, so no other test reads it
    const KEY_VARIABLE: &str = "RPC_CACHE_CONFIG_TEST_KEY";

    #[test]
    fn parses_minimal_config() {
        let yaml = r#"
listen: "0.0.0.0:8899"
upstreams:
  - name: devnet
    url: "https://api.devnet.solana.com"
api_key: "deadbeef"
"#;
        let config: Config = serde_yaml::from_str(&substitute_env(yaml).unwrap()).unwrap();
        assert!(config.validate().is_ok());
        assert_eq!(config.listen.port(), 8899);
        assert_eq!(config.min_429_delay, Duration::from_secs(10));
        assert_eq!(config.max_in_flight.blocks, 16);
        assert_eq!(config.deadlines.of(Route::Tip), Duration::from_secs(1));
        assert!(config.log_submits);
        assert_eq!(config.api_key.as_deref(), Some("deadbeef"));
        assert!(config.public.is_none());
    }

    // upstreams keep their order, their keys, and any limits and deadlines given
    #[test]
    fn upstream_list() {
        let yaml = r#"
listen: "0.0.0.0:8899"
api_key: "deadbeef"
upstreams:
  - name: triton
    url: "https://triton.example"
    headers: { x-token: "triton-key" }
  - name: helius
    url: "https://helius.example/"
    query: { api-key: "helius-key" }
max_in_flight: { blocks: 4 }
deadlines: { blocks: 750ms }
"#;
        let config: Config = serde_yaml::from_str(yaml).expect("parse");

        let names: Vec<&str> = config
            .upstreams
            .iter()
            .map(|upstream| upstream.name.as_str())
            .collect();
        assert_eq!(names, ["triton", "helius"]);
        assert_eq!(config.upstreams[0].headers["x-token"].expose(), "triton-key");
        assert_eq!(config.upstreams[1].query["api-key"].expose(), "helius-key");
        assert_eq!(config.max_in_flight.of(Route::Blocks), 4);
        assert_eq!(config.max_in_flight.of(Route::Reads), 16);
        assert_eq!(config.deadlines.of(Route::Blocks), Duration::from_millis(750));
        assert_eq!(config.deadlines.of(Route::Sends), Duration::from_secs(5));
    }

    // a key comes in from the environment and never shows in the config's Debug
    #[test]
    fn env_keys() {
        std::env::set_var(KEY_VARIABLE, "key-from-env");
        let yaml = format!(
            "listen: \"0.0.0.0:8899\"\napi_key: \"deadbeef\"\nupstreams:\n  - name: helius\n    \
             url: \"https://helius.example/\"\n    query: {{ api-key: \"${{{KEY_VARIABLE}}}\" }}\n"
        );

        let config: Config = serde_yaml::from_str(&substitute_env(&yaml).expect("substitute")).expect("parse");

        assert_eq!(config.upstreams[0].query["api-key"].expose(), "key-from-env");
        assert!(!format!("{config:?}").contains("key-from-env"));
    }

    // a deadline too long for two attempts in a caller's wait is refused
    #[test]
    fn long_deadline() {
        let yaml = "listen: \"0.0.0.0:8899\"\napi_key: \"k\"\ndeadlines: {scans: 15s}\nupstreams:\n  \
                    - {name: a, url: \"https://a.example\"}\n";

        let config: Config = serde_yaml::from_str(yaml).expect("parse");

        assert!(config.validate().is_err());
    }

    // a url carrying a key is refused, and the error leaves the key out
    #[test]
    fn keyed_url() {
        let in_query = "listen: \"0.0.0.0:8899\"\napi_key: \"k\"\nupstreams:\n  \
                        - {name: a, url: \"https://a.example/?api-key=hidden-key\"}\n";
        let in_userinfo = "listen: \"0.0.0.0:8899\"\napi_key: \"k\"\nupstreams:\n  \
                           - {name: a, url: \"https://user:hidden-key@a.example\"}\n";

        for yaml in [in_query, in_userinfo] {
            let config: Config = serde_yaml::from_str(yaml).expect("parse");
            let error = config.validate().expect_err("a keyed url is refused");
            assert!(!error.to_string().contains("hidden-key"), "{error}");
        }
    }

    // a list with no upstreams, or with a name twice, is refused
    #[test]
    fn bad_upstreams() {
        let empty = "listen: \"0.0.0.0:8899\"\napi_key: \"k\"\nupstreams: []\n";
        let twice = "listen: \"0.0.0.0:8899\"\napi_key: \"k\"\nupstreams:\n  \
                     - {name: a, url: \"https://a.example\"}\n  - {name: a, url: \"https://b.example\"}\n";

        for yaml in [empty, twice] {
            let config: Config = serde_yaml::from_str(yaml).expect("parse");
            assert!(config.validate().is_err(), "{yaml}");
        }
    }

    #[test]
    fn parses_ttls_and_override() {
        let yaml = r#"
listen: "0.0.0.0:8899"
upstreams:
  - name: devnet
    url: "https://api.devnet.solana.com"
api_key: "deadbeef"
min_429_delay: "5s"
ttls:
  getSlot: "1s"
  getBlock: "10m"
"#;
        let config: Config = serde_yaml::from_str(&substitute_env(yaml).unwrap()).unwrap();
        assert_eq!(config.min_429_delay, Duration::from_secs(5));
        assert_eq!(
            config.ttls.get("getSlot").copied(),
            Some(Duration::from_secs(1))
        );
        assert_eq!(
            config.ttls.get("getBlock").copied(),
            Some(Duration::from_secs(600))
        );
    }

    #[test]
    fn public_defaults() {
        let yaml = r#"
listen: "127.0.0.1:8899"
upstreams:
  - name: devnet
    url: "https://api.devnet.solana.com"
public: {}
"#;
        let config: Config = serde_yaml::from_str(yaml).expect("parse");
        assert!(config.validate().is_ok());
        let public = config.public.expect("public section");
        assert_eq!(public.caller_per_second, 20.0);
        assert_eq!(public.caller_burst, 200.0);
        assert_eq!(public.upstream_per_second, 50.0);
        assert_eq!(public.trusted_proxies.len(), 2);
    }

    #[test]
    fn public_overrides() {
        let yaml = r#"
listen: "127.0.0.1:8899"
upstreams:
  - name: devnet
    url: "https://api.devnet.solana.com"
public:
  trusted_proxies: ["127.0.0.1", "173.245.48.0/20"]
  caller_per_second: 5
  upstream_burst: 10
"#;
        let config: Config = serde_yaml::from_str(yaml).expect("parse");
        let public = config.public.expect("public section");
        assert_eq!(public.trusted_proxies[1].to_string(), "173.245.48.0/20");
        assert_eq!(public.caller_per_second, 5.0);
        assert_eq!(public.upstream_burst, 10.0);
    }

    #[test]
    fn fleet_needs_key() {
        let yaml = r#"
listen: "0.0.0.0:8899"
upstreams:
  - name: devnet
    url: "https://api.devnet.solana.com"
"#;
        let config: Config = serde_yaml::from_str(yaml).expect("parse");
        assert!(config.validate().is_err());
    }
}
