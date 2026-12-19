//! One-off debug dump for the epoch 81 stall (2026-07-07).
//! Usage: cargo run --release -p tape-rpc-client --example epoch_debug

use std::collections::BTreeSet;

use tape_core::spooler::GroupIndex;
use tape_core::types::EpochNumber;
use tape_crypto::address::Address;
use tape_rpc_client::RpcClient;
use tape_rpc_solana::RpcConfig;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = RpcConfig {
        endpoints: vec!["https://api.devnet.solana.com".to_string()],
        ..Default::default()
    };
    let client = RpcClient::new(config)?;

    let system = client.get_system().await?;
    println!(
        "system: current_epoch={} committee_size={} target_groups={} live_groups={}",
        system.current_epoch.0,
        system.committee_size,
        system.target_group_count,
        system.live_group_count,
    );

    let mut candidate_addrs = BTreeSet::new();
    for e in [80u64, 81, 82, 83] {
        let epoch = EpochNumber(e);
        match client.get_epoch(epoch).await {
            Ok(ep) => {
                println!(
                    "epoch {}: phase={:?} start_time={} total_groups={} assignment_hash={} snapshot_hash={} duration={}s",
                    e,
                    ep.state.phase(),
                    ep.start_time,
                    ep.total_groups,
                    ep.has_assignment_hash(),
                    ep.has_snapshot_hash(),
                    ep.preferences.epoch_duration.0,
                );
                for g in 0..ep.total_groups {
                    if let Ok(group) = client.get_group(epoch, GroupIndex(g)).await {
                        for spool in &group.spools {
                            if spool.node != Address::default() {
                                candidate_addrs.insert(spool.node);
                            }
                        }
                    }
                }
            }
            Err(err) => println!("epoch {e}: <{err}>"),
        }
    }

    let ordered: Vec<Address> = candidate_addrs.into_iter().collect();
    let fetched = client.get_nodes_by_address(&ordered).await?;
    let nodes: Vec<_> = ordered
        .into_iter()
        .zip(fetched)
        .filter_map(|(addr, node)| node.map(|n| (addr, n)))
        .collect();

    let name_of = |addr: &Address| -> String {
        nodes
            .iter()
            .find(|(a, _)| a == addr)
            .map(|(_, n)| {
                String::from_utf8_lossy(&n.metadata.name)
                    .trim_end_matches('\0')
                    .to_string()
            })
            .unwrap_or_else(|| format!("{addr}"))
    };

    for e in [81u64, 82] {
        let epoch = EpochNumber(e);
        println!("seats for epoch {e}:");
        for (addr, node) in &nodes {
            let Some(seat) = node.get_seat(epoch) else {
                continue;
            };
            println!(
                "  {:<22} stake={:?} spools={} node={}",
                name_of(addr),
                seat.stake,
                seat.spools,
                addr,
            );
        }
    }

    println!("staked nodes with no seat for epoch 82:");
    for (_, node) in &nodes {
        if node.pool.stake.is_zero() {
            continue;
        }
        if node.get_seat(EpochNumber(82)).is_some() {
            continue;
        }
        let in_81 = node.get_seat(EpochNumber(81)).is_some();
        let name = String::from_utf8_lossy(&node.metadata.name)
            .trim_end_matches('\0')
            .to_string();
        println!(
            "  {:<22} seat_81={} latest_advance_epoch={} latest_sync_epoch={} registered={} stake={:?}",
            name,
            in_81,
            node.latest_advance_epoch.0,
            node.latest_sync_epoch.0,
            node.registered_epoch.0,
            node.pool.stake,
        );
    }

    Ok(())
}
