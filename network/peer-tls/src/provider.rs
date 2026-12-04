//! rustls crypto-provider installation.
//!
//! rustls 0.23 requires a `CryptoProvider` to be installed as the process-wide
//! default before the first `ClientConfig` or `ServerConfig` is built. Call
//! [`install_default`] once at process start (node binaries, test harnesses).

use std::sync::Arc;

use rustls::crypto::{CryptoProvider, aws_lc_rs};

/// Install the aws-lc-rs crypto provider as the rustls process-wide default.
///
/// With rustls's `prefer-post-quantum` feature enabled, this prefers hybrid
/// post-quantum `X25519MLKEM768` key exchange with `X25519` fallback.
///
/// Idempotent: if the default is already set, this is a no-op. Returns the
/// currently-installed provider so callers can inspect it if needed.
pub fn install_default() -> Arc<CryptoProvider> {
    let provider = aws_lc_rs::default_provider();
    let _ = provider.clone().install_default();
    CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(provider))
}

/// The aws-lc-rs crypto provider used by this crate (hybrid `X25519MLKEM768`
/// preferred by default with `X25519` fallback).
pub fn crypto_provider() -> Arc<CryptoProvider> {
    Arc::new(aws_lc_rs::default_provider())
}
