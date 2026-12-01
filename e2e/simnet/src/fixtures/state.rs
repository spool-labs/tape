use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use tape_rpc_client::RpcClient;
use tape_api::prelude::{Archive, Epoch, Group, Node, System};
use tape_core::spooler::GroupIndex;
use tape_core::system::Seat;
use tape_core::types::EpochNumber;
use tape_crypto::Address;

use crate::scenario::SimnetScenario;

impl SimnetScenario<'_> {
    pub async fn read_system(&self) -> Result<System> {
        let client = RpcClient::from_rpc(self.harness.chain().rpc().clone());
        client.get_system().await.context("read system")
    }

    pub async fn read_epoch(&self) -> Result<Epoch> {
        let client = RpcClient::from_rpc(self.harness.chain().rpc().clone());
        let system = client.get_system().await.context("read system for epoch")?;
        client
            .get_epoch(system.current_epoch)
            .await
            .context("read epoch")
    }

    pub async fn read_epoch_at(&self, epoch: EpochNumber) -> Result<Epoch> {
        let client = RpcClient::from_rpc(self.harness.chain().rpc().clone());
        client
            .get_epoch(epoch)
            .await
            .with_context(|| format!("read epoch {}", epoch.0))
    }

    pub async fn read_archive(&self) -> Result<Archive> {
        let client = RpcClient::from_rpc(self.harness.chain().rpc().clone());
        client.get_archive().await.context("read archive")
    }

    pub async fn read_node(&self, node: usize) -> Result<Node> {
        let client = RpcClient::from_rpc(self.harness.chain().rpc().clone());
        let address = Address::from(self.node_address(node));
        client
            .get_node_by_address(&address)
            .await
            .with_context(|| format!("read node {node}"))
    }

    /// Read one node's seat for an epoch, or nothing when it holds none
    pub async fn read_seat(&self, node: usize, epoch: EpochNumber) -> Result<Option<Seat>> {
        Ok(self.read_node(node).await?.get_seat(epoch))
    }

    /// Read the seat of every harness node that joined an epoch, in node order
    ///
    /// A Node account keeps three seats, so this reads an epoch no older than
    /// the previous one.
    pub async fn read_seats(&self, epoch: EpochNumber) -> Result<Vec<Seat>> {
        let mut seats = Vec::new();
        for node in 0..self.harness.nodes().len() {
            if let Some(seat) = self.read_seat(node, epoch).await? {
                seats.push(seat);
            }
        }
        Ok(seats)
    }

    pub async fn read_groups(
        &self,
        epoch: EpochNumber,
        total_groups: u64,
    ) -> Result<Vec<Group>> {
        let client = RpcClient::from_rpc(self.harness.chain().rpc().clone());
        client
            .get_groups(epoch, total_groups)
            .await
            .with_context(|| format!("read groups for epoch {}", epoch.0))
    }

    pub async fn read_group(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
    ) -> Result<Group> {
        let client = RpcClient::from_rpc(self.harness.chain().rpc().clone());
        client
            .get_group(epoch, group)
            .await
            .with_context(|| format!("read group {} for epoch {}", group.0, epoch.0))
    }

    /// Count the current epoch's active set: the nodes that joined it, cut at
    /// the cap its assignment was built under
    ///
    /// That cap was `System.committee_size` during the previous epoch, which
    /// the previous Epoch account still holds in its settings. Epoch 1 has no
    /// cut: genesis stages exactly one node per spool of a group.
    pub async fn committee_size(&self) -> Result<usize> {
        let epoch = self.read_epoch().await?;
        if epoch.id <= EpochNumber(1) {
            return Ok(epoch.joined_count as usize);
        }

        let previous = self.read_epoch_at(epoch.id.prev()).await?;
        let cap = previous.preferences.committee_size;
        Ok(epoch.joined_count.min(cap) as usize)
    }

    /// Count the next epoch's active set as it stands: the nodes that have
    /// joined it so far, cut at the current cap
    pub async fn committee_next_size(&self) -> Result<usize> {
        let system = self.read_system().await?;
        let next = self.read_epoch_at(system.current_epoch.next()).await?;
        Ok(next.joined_count.min(system.committee_size) as usize)
    }

    /// Wait for the active set to reach `min_size`, over as many epochs as the
    /// timeout allows.
    ///
    /// A voted committee size is copied to `System` at the next advance and
    /// cuts the active set built during the epoch after it, so a wider set
    /// appears two epochs after the vote is counted.
    pub async fn wait_committee_size(&self, min_size: usize, timeout: Duration) -> Result<usize> {
        let start = Instant::now();
        loop {
            let size = self.committee_size().await?;
            if size >= min_size {
                return Ok(size);
            }
            if start.elapsed() >= timeout {
                bail!("timed out waiting for committee size >= {min_size}, got {size}");
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Wait until `count` nodes have joined the next epoch. The joined count
    /// has no cut at the cap, so this waits for joins past it too.
    pub async fn wait_next_joined(&self, count: usize, timeout: Duration) -> Result<()> {
        let start = Instant::now();
        loop {
            let system = self.read_system().await?;
            let next = self.read_epoch_at(system.current_epoch.next()).await?;
            let joined = next.joined_count;
            if joined >= count as u64 {
                return Ok(());
            }
            if start.elapsed() >= timeout {
                bail!("timed out waiting for {count} joins for the next epoch, got {joined}");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub async fn wait_next_quorum(&self, min_size: usize, timeout: Duration) -> Result<()> {
        let start = Instant::now();
        loop {
            let size = self.committee_next_size().await?;
            if size >= min_size {
                return Ok(());
            }
            if start.elapsed() >= timeout {
                bail!("timed out waiting for committee_next size >= {min_size}, got {size}");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}
