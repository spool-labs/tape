use std::error::Error as StdError;
use std::time::Duration;

use tape_cli_common::{ConfigError, ErrorAdvice};
use tape_core::system::EpochScheduleError;
use tape_crypto::address::Address;
use tape_privacy::errors::PrivacyError;
use tape_protocol::api::ApiError;
use tape_sdk::error::{ClientError, DownloadError, TapedriveError, UploadError};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("io error at {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    #[error("config error: {0}")]
    Config(String),

    #[error("keypair: {0}")]
    Keypair(String),

    #[error("no active tape; run `tape use <path>` or pass `--tape <path>`")]
    NoActiveCassette,

    #[error("no encryption key found for this tape: pass `--public` to write a public track, or supply the key with `--encryption-key <FILE>`")]
    NoEncryptionKey,

    #[error("this tape is private, so `--public` can't apply: run the command again without it")]
    PublicOnPrivateTape,

    #[error("reader {0} has not registered a post-quantum encryption key on-chain; ask them to run 'tape reader register'")]
    ReaderNotRegistered(String),

    #[error("access denied: {0}")]
    AccessDenied(String),

    #[error("object \"{name}\" not found on tape {tape}")]
    ObjectNotFound { name: String, tape: String },

    #[error("{0}")]
    Sdk(#[from] TapedriveError),

    #[error("rpc: {0}")]
    Rpc(#[from] tape_rpc::RpcError),

    #[error("invalid input: {0}")]
    Invalid(String),

    #[error("{}", format_insufficient_funds(wallet, balance, needed, *faucet))]
    InsufficientFunds {
        wallet: String,
        needed: String,
        balance: String,
        faucet: Option<&'static str>,
    },

    #[error("{0}")]
    Other(String),
}

fn format_insufficient_funds(
    wallet: &str,
    balance: &str,
    needed: &str,
    faucet: Option<&str>,
) -> String {
    match faucet {
        Some(url) => format!(
            "wallet {wallet} holds {balance}, but this needs {needed}; fund the wallet at {url} and run again"
        ),
        None => format!(
            "wallet {wallet} holds {balance}, but this needs {needed}; fund the wallet and run again"
        ),
    }
}

impl Error {
    /// Turn a failed SDK write into the CLI's error.
    ///
    /// The SDK refuses a private write of plain bytes it has no key to
    /// encrypt, before it sends anything. That refusal becomes the error
    /// that says what to do.
    pub fn from_write(error: TapedriveError) -> Self {
        match error {
            TapedriveError::Privacy(PrivacyError::PlainBytes) => Self::NoEncryptionKey,
            other => Self::Sdk(other),
        }
    }

    /// Turn a failed SDK share into the CLI's error, surfacing an actionable hint when the
    /// target reader has not yet registered a post-quantum encryption key on-chain.
    pub fn from_share(error: TapedriveError) -> Self {
        match error {
            TapedriveError::ReaderNotRegistered(addr) => {
                Self::ReaderNotRegistered(addr.to_string())
            }
            other => Self::Sdk(other),
        }
    }

    /// Turn a failed SDK read into a user-facing error, translating typed private
    /// access denials and scope mismatches into actionable hints without stringly-typed
    /// fallbacks.
    pub fn from_read(error: TapedriveError) -> Self {
        match error {
            TapedriveError::Privacy(PrivacyError::OutsidePath) => Self::AccessDenied(
                "none of your local shares cover this private path; ask the owner to share it with your reader key".into(),
            ),
            TapedriveError::Peer(ApiError::ServerError {
                status: 403,
                message,
            }) => {
                let hint = "this track is private; load the tape's cassette with `tape use <path>` or use an active share";
                let detail = message.trim();
                if detail.is_empty() {
                    Self::AccessDenied(hint.into())
                } else {
                    Self::AccessDenied(format!("{detail} ({hint})"))
                }
            }
            other => Self::Sdk(other),
        }
    }

    /// Turn a failed named-object read or head into a user-facing error,
    /// naming the missing object and tape on `TapedriveError::NotFound`.
    pub fn from_object_read(tape: &Address, name: &str, error: TapedriveError) -> Self {
        match error {
            TapedriveError::NotFound => Self::ObjectNotFound {
                name: name.to_string(),
                tape: tape.to_string(),
            },
            other => Self::from_read(other),
        }
    }

    /// Turn an archive schedule error into a clean user-facing error without Debug output.
    pub fn from_schedule_error(error: EpochScheduleError) -> Self {
        let message = match error {
            EpochScheduleError::EpochInPast => "requested expiry epoch is in the past",
            EpochScheduleError::EpochTooFar => {
                "requested reservation exceeds the network's maximum reservation length"
            }
            EpochScheduleError::EndNotAfterStart => {
                "requested expiry epoch must be after the start epoch"
            }
            EpochScheduleError::MidRow => "requested epoch falls inside an archive schedule row",
            EpochScheduleError::Overflow => "reservation epoch calculation overflowed",
            EpochScheduleError::Underflow => "reservation epoch calculation underflowed",
        };
        Self::Invalid(format!("archive schedule: {message}"))
    }
}

/// Produce `tape`-specific typed [`ErrorAdvice`] by walking the `source()` chain
/// for SDK / peer / upload / download errors. Returns `None` for RPC errors so
/// `tape-cli-common` handles `RpcError` and `TapeError` translation uniformly.
pub fn tape_error_advice(
    error: &(dyn StdError + 'static),
    gateway_url: Option<&str>,
) -> Option<ErrorAdvice> {
    let mut current: Option<&(dyn StdError + 'static)> = Some(error);
    while let Some(err) = current {
        if let Some(sdk_err) = err.downcast_ref::<TapedriveError>() {
            if let Some(advice) = advice_for_sdk_error(sdk_err, gateway_url) {
                return Some(advice);
            }
        }
        if let Some(api_err) = err.downcast_ref::<ApiError>() {
            if let Some(advice) = advice_for_api_error(api_err, gateway_url) {
                return Some(advice);
            }
        }
        current = err.source();
    }
    None
}

fn advice_for_sdk_error(error: &TapedriveError, gateway_url: Option<&str>) -> Option<ErrorAdvice> {
    match error {
        TapedriveError::RateLimited { retry_after } => {
            Some(rate_limit_advice(*retry_after, gateway_url))
        }
        TapedriveError::Peer(api_err) => advice_for_api_error(api_err, gateway_url),
        TapedriveError::Upload(upload_err) => match upload_err {
            UploadError::Peer(api_err) => advice_for_api_error(api_err, gateway_url),
            UploadError::InsufficientQuorum { .. } => Some(ErrorAdvice {
                cause: None,
                hint: Some(
                    "not enough storage nodes accepted the upload to reach quorum; retry in a moment or check network health"
                        .to_string(),
                ),
            }),
            UploadError::UploadWindowExpired => Some(ErrorAdvice {
                cause: None,
                hint: Some(
                    "the upload took longer than the track registration window; run the command again (pass --resume for large files)"
                        .to_string(),
                ),
            }),
            UploadError::NoNodesAvailable => Some(ErrorAdvice {
                cause: None,
                hint: Some(
                    "no reachable storage nodes were found for this epoch; check your network connection"
                        .to_string(),
                ),
            }),
            _ => None,
        },
        TapedriveError::Download(ClientError::Download(download_err)) => match download_err {
            DownloadError::NoNodesAvailable => Some(ErrorAdvice {
                cause: None,
                hint: Some(
                    "no reachable storage nodes were found for this epoch; check your network connection or try --gateway"
                        .to_string(),
                ),
            }),
            DownloadError::InsufficientSlices { .. } => Some(ErrorAdvice {
                cause: None,
                hint: Some(
                    "too few storage nodes returned valid slices to reconstruct the data; retry in a moment or try --gateway"
                        .to_string(),
                ),
            }),
            _ => None,
        },
        _ => None,
    }
}

fn advice_for_api_error(error: &ApiError, gateway_url: Option<&str>) -> Option<ErrorAdvice> {
    match error {
        ApiError::RateLimited { retry_after } => Some(rate_limit_advice(*retry_after, gateway_url)),
        ApiError::Timeout => Some(ErrorAdvice {
            cause: None,
            hint: Some(match gateway_url {
                Some(url) => {
                    format!("the gateway ({url}) timed out; retry or omit --gateway")
                }
                None => "a storage node timed out; retry in a moment".to_string(),
            }),
        }),
        ApiError::ConnectionFailed(_) => Some(ErrorAdvice {
            cause: None,
            hint: Some(match gateway_url {
                Some(url) => {
                    format!("check connectivity to gateway {url}, or omit --gateway")
                }
                None => {
                    "could not connect to storage nodes; check your network connection or try --gateway"
                        .to_string()
                }
            }),
        }),
        _ => None,
    }
}

fn rate_limit_advice(retry_after: Option<Duration>, gateway_url: Option<&str>) -> ErrorAdvice {
    let target = if gateway_url.is_some() {
        "gateway"
    } else {
        "storage node"
    };
    let cause = match retry_after {
        Some(wait) => {
            let secs = wait.as_secs().max(1);
            format!("{target} rate-limited the request (retry after {secs}s)")
        }
        None => format!("{target} rate-limited the request"),
    };
    let hint = match gateway_url {
        Some(url) => format!(
            "the gateway ({url}) rate-limited this request; wait briefly and retry, or omit --gateway to talk to storage nodes directly"
        ),
        None => "a storage node rate-limited this request; wait briefly and retry".to_string(),
    };
    ErrorAdvice {
        cause: Some(cause),
        hint: Some(hint),
    }
}

impl From<ConfigError> for Error {
    fn from(e: ConfigError) -> Self {
        Error::Config(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use tape_cli_common::{ErrorReportContext, present_error_with_advice};
    use tape_core::track::types::TrackFlags;
    use tape_sdk::keys::operator::TapeDelegate;
    use tape_sdk::track::write::{write_track, UNNAMED_TRACK, UNTYPED_TRACK};
    use tape_sdk::{SignatureScheme, SigningKey};

    use crate::cassette;
    use crate::context::Context;
    use crate::output::OutputFormat;
    use crate::ui::console::Console;

    use super::*;

    const WALLET_FILE: &str = "/missing/wallet.json";
    const CONFIG_FILE: &str = "/missing/cli-config.yaml";
    const PLAIN: &[u8] = b"plain bytes";

    /// Load a context with no wallet file, so its client can't send a transaction
    fn walletless() -> Context {
        Context::load(
            Some("l".to_string()),
            None,
            Some(PathBuf::from(WALLET_FILE)),
            Some(PathBuf::from(CONFIG_FILE)),
            None,
            OutputFormat::Text,
            Console::detect(true),
            false,
        )
        .expect("load context")
    }

    // a private write of plain bytes with no encryption key stops before anything is sent, and says what to do
    #[tokio::test]
    async fn keyless_write() {
        let sdk = walletless().sdk().expect("client");
        let tape = cassette::generate(SignatureScheme::Ed25519)
            .expect("generate cassette")
            .address();
        let keyless = TapeDelegate::new(SigningKey::generate_ed25519().expect("delegate"), tape);
        let flags = TrackFlags::PRIVATE;
        let name = UNNAMED_TRACK;

        let written = write_track(&sdk, &keyless, name, UNTYPED_TRACK, PLAIN, None, flags).await;

        let Err(refused) = written else {
            panic!("a private write with no key went out");
        };
        let error = Error::from_write(refused);
        assert!(matches!(error, Error::NoEncryptionKey));
        assert_eq!(
            error.to_string(),
            "no encryption key found for this tape: pass `--public` to write a public track, or \
             supply the key with `--encryption-key <FILE>`"
        );
    }

    // any other failed write preserves the typed SDK error directly without string erasure
    #[test]
    fn failed_write_preserves_typed_sdk_error() {
        let error = Error::from_write(TapedriveError::MissingPayer);

        assert!(matches!(error, Error::Sdk(TapedriveError::MissingPayer)));
        assert_eq!(
            error.to_string(),
            "a payer keypair is required for this operation"
        );
    }

    // a private tape's refusal of --public says to leave the flag out
    #[test]
    fn public_refusal() {
        let error = Error::PublicOnPrivateTape.to_string();

        assert_eq!(
            error,
            "this tape is private, so `--public` can't apply: run the command again without it"
        );
    }

    // a share targeting an unregistered reader tells the user to ask them to run 'tape reader register'
    #[test]
    fn unregistered_reader_share_error() {
        let addr = Address::new_unique();
        let error = Error::from_share(TapedriveError::ReaderNotRegistered(addr));

        assert!(matches!(error, Error::ReaderNotRegistered(_)));
        assert_eq!(
            error.to_string(),
            format!(
                "reader {addr} has not registered a post-quantum encryption key on-chain; ask them to run 'tape reader register'"
            )
        );
    }

    // typed 403 preserves server detail alongside the private-track hint; non-403 containing "403" is NOT misclassified
    #[test]
    fn from_read_is_strictly_typed() {
        let forbidden = Error::from_read(TapedriveError::Peer(ApiError::ServerError {
            status: 403,
            message: "missing ReadAuth signature".into(),
        }));
        assert!(matches!(forbidden, Error::AccessDenied(_)));
        let text = forbidden.to_string();
        assert!(text.contains("missing ReadAuth signature"), "{text}");
        assert!(text.contains("this track is private"), "{text}");

        // A non-403 error whose text happens to mention "403" or "forbidden" must NOT become AccessDenied.
        let unrelated = Error::from_read(TapedriveError::Rpc(tape_rpc::RpcError::Request(
            "slot 40321 forbidden by proxy".into(),
        )));
        assert!(matches!(unrelated, Error::Sdk(TapedriveError::Rpc(_))));
    }

    // object not found names the object and tape cleanly
    #[test]
    fn from_object_read_names_missing_object() {
        let tape = Address::new_unique();
        let error = Error::from_object_read(&tape, "photos/a.jpg", TapedriveError::NotFound);
        assert!(matches!(error, Error::ObjectNotFound { .. }));
        assert_eq!(
            error.to_string(),
            format!("object \"photos/a.jpg\" not found on tape {tape}")
        );
    }

    // peer/gateway rate limiting never blames Solana RPC
    #[test]
    fn peer_rate_limit_does_not_blame_rpc() {
        let err = Error::Sdk(TapedriveError::RateLimited {
            retry_after: Some(Duration::from_secs(5)),
        });
        let endpoints = vec!["https://api.devnet.solana.com".to_string()];
        let ctx = ErrorReportContext {
            rpc_endpoints: &endpoints,
            gateway_url: Some("https://gw.tape.network"),
            verbose: false,
        };
        let presented = present_error_with_advice(&err, &ctx, tape_error_advice(&err, ctx.gateway_url));
        assert!(presented.cause.contains("gateway rate-limited"), "{}", presented.cause);
        assert!(presented.cause.contains("5s"), "{}", presented.cause);
        let hint = presented.hint.expect("gateway rate limit hint");
        assert!(hint.contains("https://gw.tape.network"), "{hint}");
        assert!(!hint.contains("TAPE_RPC_URL"), "{hint}");
    }

    // schedule errors produce human-readable text without Debug enum names
    #[test]
    fn schedule_error_is_human_readable() {
        let err = Error::from_schedule_error(EpochScheduleError::EpochTooFar);
        let text = err.to_string();
        assert!(text.contains("maximum reservation length"), "{text}");
        assert!(!text.contains("EpochTooFar"), "{text}");
    }

    // insufficient funds messages include the active cluster faucet or omit any URL on localhost
    #[test]
    fn insufficient_funds_formats_cluster_faucet() {
        let edgenet = Error::InsufficientFunds {
            wallet: "Wallet111".into(),
            balance: "0 SOL".into(),
            needed: "~0.00001 SOL in fees".into(),
            faucet: tape_cli_common::cluster::faucet_url("e"),
        };
        assert_eq!(
            edgenet.to_string(),
            "wallet Wallet111 holds 0 SOL, but this needs ~0.00001 SOL in fees; fund the wallet at https://tape.network/edgenet and run again"
        );

        let devnet = Error::InsufficientFunds {
            wallet: "Wallet111".into(),
            balance: "0 SOL".into(),
            needed: "~0.00001 SOL in fees".into(),
            faucet: tape_cli_common::cluster::faucet_url("d"),
        };
        assert_eq!(
            devnet.to_string(),
            "wallet Wallet111 holds 0 SOL, but this needs ~0.00001 SOL in fees; fund the wallet at https://docs.tape.network/tapenet/access#get-tape and run again"
        );

        let local = Error::InsufficientFunds {
            wallet: "Wallet111".into(),
            balance: "0 SOL".into(),
            needed: "~0.00001 SOL in fees".into(),
            faucet: tape_cli_common::cluster::faucet_url("l"),
        };
        assert_eq!(
            local.to_string(),
            "wallet Wallet111 holds 0 SOL, but this needs ~0.00001 SOL in fees; fund the wallet and run again"
        );
    }
}
