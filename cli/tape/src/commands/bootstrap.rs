//! Inspect and clear the bootstrap cache.
//!
//! When a run behaves oddly the first question is whether the cache is to
//! blame, so answering it has to take one command.

use std::path::PathBuf;

use serde::Serialize;
use tape_cli_common::config::bootstrap_state_path;
use tape_sdk::bootstrap::{BYPASS_ENV, BootstrapStore, PeerHealth};

use crate::error::{Error, Result};
use crate::output::CliOutput;

#[derive(Serialize)]
pub struct PeerLine {
    pub node: String,
    pub health: String,
    pub consecutive_failures: u32,
    pub ewma_ms: f64,
    pub last_ok: u64,
    pub last_fail: u64,
}

#[derive(Serialize)]
pub struct BootstrapOutput {
    pub path: PathBuf,
    pub bypassed: bool,
    pub present: bool,
    pub cleared: bool,
    pub program_id: Option<String>,
    pub genesis: Option<String>,
    pub fetched_at: Option<u64>,
    pub epoch: Option<u64>,
    pub total_groups: Option<u64>,
    pub peers: Vec<PeerLine>,
}

impl CliOutput for BootstrapOutput {
    fn print_text(&self) {
        println!("path {}", self.path.display());

        if self.bypassed {
            println!("bypassed by {}", BYPASS_ENV);
            return;
        }
        if self.cleared {
            println!("cleared");
            return;
        }
        if !self.present {
            println!("no cache yet");
            return;
        }

        if let (Some(program), Some(genesis)) = (&self.program_id, &self.genesis) {
            println!("network {} on {}", program, genesis);
        }
        match (self.epoch, self.total_groups) {
            (Some(epoch), Some(groups)) => {
                println!("prediction epoch {} groups {}", epoch, groups)
            }
            _ => println!("prediction none"),
        }
        println!("peers {}", self.peers.len());

        for peer in &self.peers {
            println!(
                "  {}  {:<22} {:>7.1}ms  failures {}",
                peer.node, peer.health, peer.ewma_ms, peer.consecutive_failures
            );
        }
    }
}

fn describe(health: PeerHealth) -> String {
    match health {
        PeerHealth::Healthy => "healthy".into(),
        PeerHealth::Suspect => "suspect".into(),
        PeerHealth::Quarantined { until } => format!("quarantined until {until}"),
    }
}

pub fn run(clear: bool) -> Result<BootstrapOutput> {
    let path = bootstrap_state_path();
    let store = BootstrapStore::new(&path);

    let mut output = BootstrapOutput {
        path,
        bypassed: !store.is_enabled(),
        present: false,
        cleared: false,
        program_id: None,
        genesis: None,
        fetched_at: None,
        epoch: None,
        total_groups: None,
        peers: Vec::new(),
    };

    if output.bypassed {
        return Ok(output);
    }

    if clear {
        store
            .clear()
            .map_err(|error| Error::Io {
                path: output.path.display().to_string(),
                source: std::io::Error::other(error.to_string()),
            })?;
        output.cleared = true;
        return Ok(output);
    }

    // Shown unchecked on purpose: an operator asking what is on disk wants the
    // truth even when it belongs to another chain, which is often the answer.
    let Some(state) = store.load_any() else {
        return Ok(output);
    };

    output.present = true;
    output.program_id = Some(state.network.program_id.to_string());
    output.genesis = Some(hex::encode(state.network.genesis.0));
    output.fetched_at = Some(state.fetched_at);
    if let Some(prediction) = state.prediction {
        output.epoch = Some(prediction.epoch.0);
        output.total_groups = Some(prediction.total_groups);
    }
    output.peers = state
        .peers
        .values()
        .map(|peer| PeerLine {
            node: peer.node.to_string(),
            health: describe(peer.health),
            consecutive_failures: peer.consecutive_failures,
            ewma_ms: peer.ewma_ms(),
            last_ok: peer.last_ok,
            last_fail: peer.last_fail,
        })
        .collect();

    Ok(output)
}
