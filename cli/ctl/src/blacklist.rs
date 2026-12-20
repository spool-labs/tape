//! Per-node on-chain blacklist management (`AddToBlacklist` / `RemoveFromBlacklist`).

use std::fs;
use std::path::Path;
use std::time::Duration;

use clap::ValueEnum;
use ratatui::text::Text;
use reqwest::Client;
use serde::Serialize;
use tape_api::errors::TapeError;
use tape_api::instruction::{build_add_to_blacklist_ix, build_remove_from_blacklist_ix};
use tape_api::program::tapedrive::{blacklist_pda, node_pda};
use tape_cli_common::ui::receipt::{Receipt, Row};
use tape_cli_common::ui::styled::Styled;
use tape_cli_common::ui::theme::Theme;
use tape_cli_common::{CliOutput, load_signing_key};
use tape_core::system::BlacklistEntry;
use tape_core::track::types::{CompressedTrackProof, PackedTrackProof};
use tape_crypto::Address;
use tape_crypto::tx::Txid;
use tape_peer_tls::install_default_provider;
use tape_protocol::api::{TrackProofResponse, track_proof_url};
use tokio::time::sleep;

use crate::context::Context;
use crate::error::{Error, Result};
use crate::tx_classify::{TxRejectionKind, classify_rejection};

const PROOF_FETCH_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_ERROR_BODY_BYTES: usize = 256;
const MAX_STALE_PROOF_ATTEMPTS: usize = 4;
const MAX_REFRESH_POLLS: usize = 6;
const INITIAL_REFRESH_DELAY: Duration = Duration::from_millis(500);
const STALE_POLL_DELAY: Duration = Duration::from_millis(750);

/// Kind of target to add to a node's blacklist tape.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum BlacklistTargetKind {
    Track,
    Tape,
}

impl BlacklistTargetKind {
    pub fn into_entry(self, target: Address) -> BlacklistEntry {
        match self {
            Self::Track => BlacklistEntry::track(target),
            Self::Tape => BlacklistEntry::tape(target),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Track => "track",
            Self::Tape => "tape",
        }
    }
}

/// Structured CLI output for `tape-ctl blacklist add` and `remove`.
#[derive(Debug, Clone, Serialize)]
pub struct BlacklistOutput {
    pub action: &'static str,
    pub node: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub track: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    pub txid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl BlacklistOutput {
    pub fn added(node: Address, kind: BlacklistTargetKind, target: Address, txid: Txid) -> Self {
        Self {
            action: "added",
            node: node.to_string(),
            kind: Some(kind.as_str().to_string()),
            track: None,
            target: Some(target.to_string()),
            txid: txid.to_string(),
            explorer: None,
        }
    }

    pub fn removed_track(node: Address, track: Address, txid: Txid) -> Self {
        Self {
            action: "removed",
            node: node.to_string(),
            kind: None,
            track: Some(track.to_string()),
            target: None,
            txid: txid.to_string(),
            explorer: None,
        }
    }

    pub fn removed_proof(node: Address, proof_file: &Path, txid: Txid) -> Self {
        Self {
            action: "removed",
            node: node.to_string(),
            kind: None,
            track: None,
            target: Some(proof_file.display().to_string()),
            txid: txid.to_string(),
            explorer: None,
        }
    }

    pub fn with_explorer(mut self, explorer: Option<String>) -> Self {
        self.explorer = explorer;
        self
    }
}

impl CliOutput for BlacklistOutput {
    fn print_text(&self) {
        if self.action == "added" {
            let kind = self.kind.as_deref().unwrap_or("entry");
            let target = self.target.as_deref().unwrap_or("-");
            println!("added {kind} {target} to blacklist (tx {})", self.txid);
        } else {
            println!("removed entry from blacklist (tx {})", self.txid);
        }
        if let Some(url) = &self.explorer {
            println!("explorer: {url}");
        }
    }
}

impl Styled for BlacklistOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let headline = if self.action == "added" {
            "blacklist entry added"
        } else {
            "blacklist entry removed"
        };
        let mut rows = vec![Row::text("node", &self.node)];
        if let Some(kind) = &self.kind {
            rows.push(Row::text("kind", kind));
        }
        if let Some(track) = &self.track {
            rows.push(Row::text("track", track));
        }
        if let Some(target) = &self.target {
            rows.push(Row::text("target", target));
        }
        rows.push(Row::text("tx", &self.txid));
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }
        Receipt {
            headline: headline.to_string(),
            facts: Vec::new(),
            rows,
        }
        .to_text(theme)
    }
}

/// Append a track or tape address to the node's on-chain blacklist tape.
pub async fn add(
    ctx: &Context,
    identity_path: &Path,
    node_override: Option<Address>,
    entry: BlacklistEntry,
) -> Result<Txid> {
    if !entry.is_valid() {
        return Err(Error::Invalid(
            "blacklist target must be a nonzero track or tape address".into(),
        ));
    }

    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let node_address = node_override.unwrap_or_else(|| node_pda(authority).0);

    let ix = build_add_to_blacklist_ix(authority, authority, node_address, entry);
    let txid = ctx.rpc.send_instructions(&identity, vec![ix]).await?;
    Ok(txid)
}

/// Remove an entry from the node's on-chain blacklist tape using an explicit
/// `CompressedTrackProof`.
pub async fn remove_with_proof(
    ctx: &Context,
    identity_path: &Path,
    node_override: Option<Address>,
    proof: CompressedTrackProof,
) -> Result<Txid> {
    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let node_address = node_override.unwrap_or_else(|| node_pda(authority).0);
    validate_blacklist_proof(node_address, &proof)?;

    let ix = build_remove_from_blacklist_ix(authority, authority, node_address, proof);
    let txid = ctx.rpc.send_instructions(&identity, vec![ix]).await?;
    Ok(txid)
}

/// Remove an entry from the node's blacklist tape using a binary file holding a
/// packed `PackedTrackProof`.
pub async fn remove_from_proof_file(
    ctx: &Context,
    identity_path: &Path,
    node_override: Option<Address>,
    proof_file: &Path,
) -> Result<Txid> {
    let expanded = tape_cli_common::config::expand(proof_file);
    let bytes = fs::read(&expanded).map_err(|source| Error::Io {
        path: expanded.display().to_string(),
        source,
    })?;
    let expected = core::mem::size_of::<PackedTrackProof>();
    let packed: PackedTrackProof = bytes.try_into().map_err(|actual: Vec<u8>| {
        Error::Invalid(format!(
            "invalid packed track proof length: expected {expected} bytes, got {}",
            actual.len()
        ))
    })?;
    let proof = CompressedTrackProof::unpack(packed);
    remove_with_proof(ctx, identity_path, node_override, proof).await
}

/// Remove an entry from the node's blacklist tape by fetching its track proof
/// from the node HTTP API (`/v1/tracks/<track>/proof`), retrying on `BadProof`
/// if the blacklist Merkle root advanced while submitting.
pub async fn remove_by_track(
    ctx: &Context,
    identity_path: &Path,
    node_override: Option<Address>,
    track: Address,
    node_url: &str,
) -> Result<Txid> {
    if track == Address::default() {
        return Err(Error::Invalid("track address must be nonzero".into()));
    }

    let identity = load_signing_key(identity_path)?;
    let authority = identity.address();
    let node_address = node_override.unwrap_or_else(|| node_pda(authority).0);
    let client = build_http_client()?;
    let base_url = node_url.trim().trim_end_matches('/');

    let mut proof = fetch_track_proof(&client, base_url, track).await?;

    for attempt in 1..=MAX_STALE_PROOF_ATTEMPTS {
        validate_blacklist_proof(node_address, &proof)?;
        let ix = build_remove_from_blacklist_ix(authority, authority, node_address, proof);
        match ctx.rpc.send_instructions(&identity, vec![ix]).await {
            Ok(txid) => return Ok(txid),
            Err(err)
                if matches!(
                    classify_rejection(&err),
                    TxRejectionKind::Program(TapeError::BadProof)
                ) =>
            {
                if attempt >= MAX_STALE_PROOF_ATTEMPTS {
                    return Err(err.into());
                }
                let failed_packed = proof.pack();
                proof = refresh_proof(&client, base_url, track, failed_packed, err).await?;
            }
            Err(err) => return Err(err.into()),
        }
    }

    unreachable!("MAX_STALE_PROOF_ATTEMPTS >= 1")
}

fn validate_blacklist_proof(node_address: Address, proof: &CompressedTrackProof) -> Result<()> {
    let (blacklist_address, _) = blacklist_pda(node_address);
    if proof.state.tape != blacklist_address {
        return Err(Error::Invalid(format!(
            "proof track belongs to tape {}, expected node blacklist tape {blacklist_address}",
            proof.state.tape
        )));
    }
    if !proof.state.is_inline() {
        return Err(Error::Invalid(
            "blacklist removal requires an inline track proof".into(),
        ));
    }
    Ok(())
}

async fn refresh_proof(
    client: &Client,
    base_url: &str,
    track: Address,
    failed_packed: PackedTrackProof,
    source_err: tape_rpc::RpcError,
) -> Result<CompressedTrackProof> {
    for poll in 0..MAX_REFRESH_POLLS {
        let delay = if poll == 0 {
            INITIAL_REFRESH_DELAY
        } else {
            STALE_POLL_DELAY
        };
        sleep(delay).await;
        let next = fetch_track_proof(client, base_url, track).await?;
        if next.pack() != failed_packed {
            return Ok(next);
        }
    }
    Err(Error::Other(format!(
        "blacklist track {track} proof stayed stale after {MAX_REFRESH_POLLS} refresh polls: {source_err}"
    )))
}

fn build_http_client() -> Result<Client> {
    install_default_provider();
    Client::builder()
        .timeout(PROOF_FETCH_TIMEOUT)
        .build()
        .map_err(|err| Error::Http(format!("failed to build http client: {err}")))
}

async fn fetch_track_proof(
    client: &Client,
    base_url: &str,
    track: Address,
) -> Result<CompressedTrackProof> {
    let url = format!("{base_url}{}", track_proof_url(&track.to_string()));
    let response = client
        .get(&url)
        .send()
        .await
        .map_err(|err| Error::Http(format!("fetch track proof from {url}: {err}")))?;

    let status = response.status();
    let body = response
        .bytes()
        .await
        .map_err(|err| Error::Http(format!("read track proof response from {url}: {err}")))?;

    if !status.is_success() {
        let detail = String::from_utf8_lossy(&body[..body.len().min(MAX_ERROR_BODY_BYTES)]);
        let detail = detail.trim();
        let message = if detail.is_empty() {
            format!("HTTP {status}")
        } else {
            format!("HTTP {status}: {detail}")
        };
        return Err(Error::Http(format!(
            "fetch track proof from {url}: {message}"
        )));
    }

    let wire: TrackProofResponse = wincode::deserialize(&body)
        .map_err(|err| Error::Http(format!("decode track proof from {url}: {err}")))?;
    Ok(CompressedTrackProof::unpack(wire.proof))
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_core::track::TRACK_TREE_HEIGHT;
    use tape_core::track::types::{CompressedTrack, ValueKind};
    use tape_crypto::Hash;

    use super::*;

    #[test]
    fn validates_blacklist_entry_kind() {
        let target = Address::new_unique();
        assert!(BlacklistTargetKind::Track.into_entry(target).is_track());
        assert!(BlacklistTargetKind::Tape.into_entry(target).is_tape());
        assert!(!BlacklistTargetKind::Track.into_entry(Address::default()).is_valid());
    }

    #[test]
    fn validates_blacklist_proof_tape_and_inline() {
        let node = Address::new_unique();
        let (blacklist_addr, _) = blacklist_pda(node);

        let valid = CompressedTrackProof {
            state: CompressedTrack {
                tape: blacklist_addr,
                value_kind: ValueKind::Inline as u8,
                ..CompressedTrack::zeroed()
            },
            proof: [Hash::zeroed(); TRACK_TREE_HEIGHT],
        };
        assert!(validate_blacklist_proof(node, &valid).is_ok());

        // Wrong tape rejected.
        let wrong_tape = CompressedTrackProof {
            state: CompressedTrack {
                tape: Address::new_unique(),
                value_kind: ValueKind::Inline as u8,
                ..CompressedTrack::zeroed()
            },
            proof: [Hash::zeroed(); TRACK_TREE_HEIGHT],
        };
        assert!(validate_blacklist_proof(node, &wrong_tape).is_err());

        // Non-inline rejected.
        let non_inline = CompressedTrackProof {
            state: CompressedTrack {
                tape: blacklist_addr,
                value_kind: ValueKind::Coded as u8,
                ..CompressedTrack::zeroed()
            },
            proof: [Hash::zeroed(); TRACK_TREE_HEIGHT],
        };
        assert!(validate_blacklist_proof(node, &non_inline).is_err());
    }

    #[test]
    fn styled_receipts_for_blacklist_add_and_remove() {
        let added = BlacklistOutput {
            action: "added",
            node: "NodePda111".to_string(),
            kind: Some("tape".to_string()),
            track: None,
            target: Some("Tape111".to_string()),
            txid: "TxAdd111".to_string(),
            explorer: Some("https://explorer.tape.network/account/NodePda111".to_string()),
        };
        let added_lines: Vec<String> = added
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(
            added_lines,
            [
                "  ✓ blacklist entry added",
                "    node      NodePda111",
                "    kind      tape",
                "    target    Tape111",
                "    tx        TxAdd111",
                "    explorer  https://explorer.tape.network/account/NodePda111",
            ]
        );

        let removed = BlacklistOutput {
            action: "removed",
            node: "NodePda111".to_string(),
            kind: None,
            track: Some("Track111".to_string()),
            target: None,
            txid: "TxRem111".to_string(),
            explorer: None,
        };
        let removed_lines: Vec<String> = removed
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(
            removed_lines,
            [
                "  ✓ blacklist entry removed",
                "    node   NodePda111",
                "    track  Track111",
                "    tx     TxRem111",
            ]
        );
    }
}
