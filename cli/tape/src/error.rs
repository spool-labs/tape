use thiserror::Error;
use tape_cli_common::ConfigError;
use tape_privacy::errors::PrivacyError;
use tape_sdk::error::TapedriveError;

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

    #[error("sdk: {0}")]
    Sdk(String),

    #[error("rpc: {0}")]
    Rpc(#[from] tape_rpc::RpcError),

    #[error("invalid input: {0}")]
    Invalid(String),

    #[error("wallet {wallet} holds {balance}, but this needs {needed}; fund the wallet (see https://docs.tape.network/tapenet/access#get-tape) and run again")]
    InsufficientFunds {
        wallet: String,
        needed: String,
        balance: String,
    },

    #[error("{0}")]
    Other(String),
}

impl Error {
    /// Turn a failed SDK write into the CLI's error, where `call` is the SDK call that failed
    ///
    /// The SDK refuses a private write of plain bytes it has no key to
    /// encrypt, before it sends anything. That refusal becomes the error
    /// that says what to do.
    pub fn from_write(call: &str, error: &TapedriveError) -> Self {
        if matches!(error, TapedriveError::Privacy(PrivacyError::PlainBytes)) {
            return Self::NoEncryptionKey;
        }

        Self::Sdk(format!("{call}: {error}"))
    }

    /// Turn a failed SDK share into the CLI's error, surfacing an actionable hint when the
    /// target reader has not yet registered a post-quantum encryption key on-chain.
    pub fn from_share(call: &str, error: &TapedriveError) -> Self {
        if let TapedriveError::ReaderNotRegistered(addr) = error {
            return Self::ReaderNotRegistered(addr.to_string());
        }

        Self::Sdk(format!("{call}: {error}"))
    }

    /// Turn a failed SDK read into a user-facing error, translating private access
    /// denials and scope mismatches into actionable hints.
    pub fn from_read(call: &str, error: &TapedriveError) -> Self {
        match error {
            TapedriveError::Privacy(PrivacyError::OutsidePath) => Self::AccessDenied(
                "none of your local shares cover this private path; ask the owner to share it with your reader key".into(),
            ),
            TapedriveError::Peer(tape_protocol::api::ApiError::ServerError {
                status: 403,
                ..
            }) => Self::AccessDenied(
                "this track is private; load the tape's cassette with `tape use <path>` or use an active share".into(),
            ),
            other => {
                let text = other.to_string();
                let lower = text.to_ascii_lowercase();
                if lower.contains("403") || lower.contains("forbidden") {
                    Self::AccessDenied(
                        "this track is private; load the tape's cassette with `tape use <path>` or use an active share".into(),
                    )
                } else {
                    Self::Sdk(format!("{call}: {other}"))
                }
            }
        }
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
        let error = Error::from_write("write_track", &refused);
        assert!(matches!(error, Error::NoEncryptionKey));
        assert_eq!(
            error.to_string(),
            "no encryption key found for this tape: pass `--public` to write a public track, or \
             supply the key with `--encryption-key <FILE>`"
        );
    }

    // any other failed write keeps the SDK's own words under the call that failed
    #[test]
    fn failed_write() {
        let failed = TapedriveError::MissingPayer;

        let error = Error::from_write("put_object", &failed);

        assert_eq!(
            error.to_string(),
            "sdk: put_object: a payer keypair is required for this operation"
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
        let addr = tape_crypto::address::Address::new_unique();
        let error = Error::from_share("share", &TapedriveError::ReaderNotRegistered(addr));

        assert!(matches!(error, Error::ReaderNotRegistered(_)));
        assert_eq!(
            error.to_string(),
            format!(
                "reader {addr} has not registered a post-quantum encryption key on-chain; ask them to run 'tape reader register'"
            )
        );
    }
}
