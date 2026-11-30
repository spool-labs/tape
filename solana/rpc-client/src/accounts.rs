use crate::client::RpcClient;
use solana_client::rpc_config::RpcProgramAccountsConfig;
use solana_client::rpc_filter::{Memcmp, RpcFilterType};
use solana_commitment_config::{CommitmentConfig, CommitmentLevel};
use tape_rpc::{Rpc, RpcError};

use tape_api::state::{
    AccountType, Archive, Epoch, Group, Node, Stake, System, Tape,
};
use tape_api::program::tapedrive::{
    self, SYSTEM_ADDRESS, ARCHIVE_ADDRESS,
    epoch_pda, group_pda, history_pda, node_pda, stake_pda, tape_pda,
};

use tape_core::spooler::GroupIndex;
use tape_core::types::{EpochNumber, NodeId, SlotNumber, TapeNumber};
use tape_crypto::address::Address;

/// Fixed accounts read before the per-group ones in an epoch batch.
const FIXED_ACCOUNT_COUNT: usize = 2;

/// The most addresses one `getMultipleAccounts` request takes.
const MAX_ACCOUNTS_PER_CALL: usize = 100;

impl<R: Rpc> RpcClient<R> {
    // ========================================================================
    // Singleton Accounts
    // ========================================================================

    /// Fetch the System singleton account
    pub async fn get_system(&self) -> Result<System, RpcError> {
        self.get_system_with_commitment(self.rpc().commitment(), None)
            .await
    }

    /// Fetch the System singleton account at an explicit commitment.
    pub async fn get_system_with_commitment(
        &self,
        commitment: CommitmentLevel,
        min_slot: Option<SlotNumber>,
    ) -> Result<System, RpcError> {
        #[cfg(feature = "metrics")]
        let timer = self.metrics.as_ref().map(|m| m.start_operation());

        let result = async {
            let account = self
                .rpc()
                .get_account_with_commitment(&SYSTEM_ADDRESS, commitment, min_slot.map(|slot| slot.0))
                .await?;

            // Check account size before unpacking to avoid panic on partially initialized accounts
            let expected_size = std::mem::size_of::<System>() + 8; // +8 for discriminator
            if account.data.len() < expected_size {
                return Err(RpcError::Deserialization(format!(
                    "System account too small: {} bytes (expected {})",
                    account.data.len(),
                    expected_size
                )));
            }

            System::unpack_with_discriminator(&account.data).copied()
                .map_err(|e| RpcError::Deserialization(e.to_string()))
        }
        .await;

        #[cfg(feature = "metrics")]
        if let Some(metrics) = &self.metrics {
            if let Some(timer) = &timer {
                let status = if result.is_ok() { "success" } else { "error" };
                metrics.record_account_fetch("system", status, timer);
            }
        }

        result
    }

    /// Fetch the Epoch account for the given epoch number.
    pub async fn get_epoch(&self, epoch: EpochNumber) -> Result<Epoch, RpcError> {
        self.get_epoch_with_commitment(epoch, self.rpc().commitment(), None)
            .await
    }

    /// Fetch the Epoch account for the given epoch number at an explicit commitment.
    pub async fn get_epoch_with_commitment(
        &self,
        epoch: EpochNumber,
        commitment: CommitmentLevel,
        min_slot: Option<SlotNumber>,
    ) -> Result<Epoch, RpcError> {
        #[cfg(feature = "metrics")]
        let timer = self.metrics.as_ref().map(|m| m.start_operation());

        let (address, _) = epoch_pda(epoch);
        let result = async {
            let account = self
                .rpc()
                .get_account_with_commitment(&address, commitment, min_slot.map(|slot| slot.0))
                .await?;
            Epoch::unpack_with_discriminator(&account.data).copied()
                .map_err(|e| RpcError::Deserialization(e.to_string()))
        }
        .await;

        #[cfg(feature = "metrics")]
        if let Some(metrics) = &self.metrics {
            if let Some(timer) = &timer {
                let status = if result.is_ok() { "success" } else { "error" };
                metrics.record_account_fetch("epoch", status, timer);
            }
        }

        result
    }

    /// Fetch the Archive singleton account
    pub async fn get_archive(&self) -> Result<Archive, RpcError> {
        #[cfg(feature = "metrics")]
        let timer = self.metrics.as_ref().map(|m| m.start_operation());

        let result = async {
            let account = self.rpc().get_account(&ARCHIVE_ADDRESS).await?;
            Archive::unpack_with_discriminator(&account.data).copied()
                .map_err(|e| RpcError::Deserialization(e.to_string()))
        }
        .await;

        #[cfg(feature = "metrics")]
        if let Some(metrics) = &self.metrics {
            if let Some(timer) = &timer {
                let status = if result.is_ok() { "success" } else { "error" };
                metrics.record_account_fetch("archive", status, timer);
            }
        }

        result
    }

    // ========================================================================
    // Parameterized Accounts
    // ========================================================================

    /// Fetch an epoch-scoped Group account.
    pub async fn get_group(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
    ) -> Result<Group, RpcError> {
        self.get_group_with_commitment(epoch, group, self.rpc().commitment())
            .await
    }

    /// Fetch an epoch-scoped Group account at an explicit commitment.
    pub async fn get_group_with_commitment(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        commitment: CommitmentLevel,
    ) -> Result<Group, RpcError> {
        #[cfg(feature = "metrics")]
        let timer = self.metrics.as_ref().map(|m| m.start_operation());

        let (address, _) = group_pda(epoch, group);
        let result = async {
            let account = self
                .rpc()
                .get_account_with_commitment(&address, commitment, None)
                .await?;
            unpack_group(&account.data, epoch, group)
        }
        .await;

        #[cfg(feature = "metrics")]
        if let Some(metrics) = &self.metrics {
            if let Some(timer) = &timer {
                let status = if result.is_ok() { "success" } else { "error" };
                metrics.record_account_fetch("group", status, timer);
            }
        }

        result
    }

    /// Fetch all epoch-scoped Group accounts in one deterministic batch.
    ///
    /// This call is costly. Read the warning on `get_groups_with_commitment`.
    pub async fn get_groups(
        &self,
        epoch: EpochNumber,
        total_groups: u64,
    ) -> Result<Vec<Group>, RpcError> {
        self.get_groups_with_commitment(epoch, total_groups, self.rpc().commitment(), None)
            .await
    }

    /// Fetch all epoch-scoped Group accounts in one deterministic batch at an explicit commitment.
    ///
    /// This call is costly: it sends one `getMultipleAccounts` request with
    /// one address per group, and the payload grows with the group count. The
    /// RPC refuses a request with more than 100 addresses, so the read fails
    /// past 100 groups. RPC is slow and expensive. A storage node keeps its
    /// view from the block stream and fetches accounts around an epoch
    /// transition only. Call this only where the block stream cannot give the
    /// answer, and say why at the call site.
    pub async fn get_groups_with_commitment(
        &self,
        epoch: EpochNumber,
        total_groups: u64,
        commitment: CommitmentLevel,
        min_slot: Option<SlotNumber>,
    ) -> Result<Vec<Group>, RpcError> {
        #[cfg(feature = "metrics")]
        let timer = self.metrics.as_ref().map(|m| m.start_operation());

        let result = async {
            let group_count = usize::try_from(total_groups).map_err(|_| {
                RpcError::Deserialization(format!("group count too large: {total_groups}"))
            })?;

            if group_count == 0 {
                return Ok(Vec::new());
            }

            let addresses: Vec<Address> = (0..total_groups)
                .map(|idx| group_pda(epoch, GroupIndex(idx)).0)
                .collect();

            let accounts = self
                .rpc()
                .get_multiple_accounts_with_commitment(&addresses, commitment, min_slot.map(|slot| slot.0))
                .await?;

            if accounts.len() != group_count {
                return Err(RpcError::Deserialization(format!(
                    "group batch returned {} accounts, expected {}",
                    accounts.len(),
                    group_count
                )));
            }

            accounts
                .into_iter()
                .enumerate()
                .map(|(idx, account)| {
                    let group = GroupIndex(idx as u64);
                    let account = account.ok_or(RpcError::AccountNotFound(addresses[idx]))?;
                    unpack_group(&account.data, epoch, group)
                })
                .collect()
        }
        .await;

        #[cfg(feature = "metrics")]
        if let Some(metrics) = &self.metrics {
            if let Some(timer) = &timer {
                let status = if result.is_ok() { "success" } else { "error" };
                metrics.record_account_fetch("groups", status, timer);
            }
        }

        result
    }

    /// Fetch a Node account by authority
    ///
    /// # Arguments
    /// * `authority` - The authority public key of the node
    pub async fn get_node(&self, authority: &Address) -> Result<Node, RpcError> {
        #[cfg(feature = "metrics")]
        let timer = self.metrics.as_ref().map(|m| m.start_operation());

        let result = async {
            let (address, _bump) = node_pda(*authority);
            let account = self.rpc().get_account(&address).await?;
            Node::unpack_with_discriminator(&account.data).copied()
                .map_err(|e| RpcError::Deserialization(e.to_string()))
        }
        .await;

        #[cfg(feature = "metrics")]
        if let Some(metrics) = &self.metrics {
            if let Some(timer) = &timer {
                let status = if result.is_ok() { "success" } else { "error" };
                metrics.record_account_fetch("node", status, timer);
            }
        }

        result
    }

    /// Fetch a Node account by its PDA address directly.
    pub async fn get_node_by_address(&self, address: &Address) -> Result<Node, RpcError> {
        let account = self.rpc().get_account(address).await?;
        Node::unpack_with_discriminator(&account.data).copied()
            .map_err(|e| RpcError::Deserialization(e.to_string()))
    }

    /// Fetch Node accounts by their PDA addresses, in the order given and
    /// one request per 100 addresses. An address with no account gives None.
    ///
    /// This call is costly: it sends one `getMultipleAccounts` request per
    /// 100 addresses, and the payload grows with the addresses asked for. RPC
    /// is slow and expensive. A storage node keeps its view from the block
    /// stream and fetches accounts around an epoch transition only. Call this
    /// only where the block stream cannot give the answer, and say why at the
    /// call site.
    pub async fn get_nodes_by_address(
        &self,
        addresses: &[Address],
    ) -> Result<Vec<Option<Node>>, RpcError> {
        let mut nodes = Vec::with_capacity(addresses.len());
        for chunk in addresses.chunks(MAX_ACCOUNTS_PER_CALL) {
            let accounts = self.rpc().get_multiple_accounts(chunk).await?;

            if accounts.len() != chunk.len() {
                return Err(RpcError::Deserialization(format!(
                    "node batch returned {} accounts, expected {}",
                    accounts.len(),
                    chunk.len()
                )));
            }

            for account in accounts {
                nodes.push(match account {
                    None => None,
                    Some(account) => Some(
                        Node::unpack_with_discriminator(&account.data)
                            .copied()
                            .map_err(|e| RpcError::Deserialization(e.to_string()))?,
                    ),
                });
            }
        }

        Ok(nodes)
    }

    /// Fetch a Stake account
    ///
    /// # Arguments
    /// * `authority` - The authority public key of the stake
    pub async fn get_stake(
        &self,
        authority: &Address,
    ) -> Result<Stake, RpcError> {
        #[cfg(feature = "metrics")]
        let timer = self.metrics.as_ref().map(|m| m.start_operation());

        let result = async {
            let (address, _bump) = stake_pda(*authority);
            let account = self.rpc().get_account(&address).await?;
            Stake::unpack_with_discriminator(&account.data).copied()
                .map_err(|e| RpcError::Deserialization(e.to_string()))
        }
        .await;

        #[cfg(feature = "metrics")]
        if let Some(metrics) = &self.metrics {
            if let Some(timer) = &timer {
                let status = if result.is_ok() { "success" } else { "error" };
                metrics.record_account_fetch("stake", status, timer);
            }
        }

        result
    }

    /// Fetch a Tape account by authority
    ///
    /// # Arguments
    /// * `authority` - The authority public key of the tape
    pub async fn get_tape(&self, authority: &Address) -> Result<Tape, RpcError> {
        #[cfg(feature = "metrics")]
        let timer = self.metrics.as_ref().map(|m| m.start_operation());

        let result = async {
            let (address, _bump) = tape_pda(*authority);
            let account = self.rpc().get_account(&address).await?;
            Tape::unpack_with_discriminator(&account.data).copied()
                .map_err(|e| RpcError::Deserialization(e.to_string()))
        }
        .await;

        #[cfg(feature = "metrics")]
        if let Some(metrics) = &self.metrics {
            if let Some(timer) = &timer {
                let status = if result.is_ok() { "success" } else { "error" };
                metrics.record_account_fetch("tape", status, timer);
            }
        }

        result
    }

    /// Fetch the history Tape account for a node.
    ///
    /// # Arguments
    /// * `node` - The node public key
    pub async fn get_history(&self, node: &Address) -> Result<Tape, RpcError> {
        #[cfg(feature = "metrics")]
        let timer = self.metrics.as_ref().map(|m| m.start_operation());

        let result = async {
            let (address, _bump) = history_pda(*node);
            let account = self.rpc().get_account(&address).await?;
            Tape::unpack_with_discriminator(&account.data).copied()
                .map_err(|e| RpcError::Deserialization(e.to_string()))
        }
        .await;

        #[cfg(feature = "metrics")]
        if let Some(metrics) = &self.metrics {
            if let Some(timer) = &timer {
                let status = if result.is_ok() { "success" } else { "error" };
                metrics.record_account_fetch("history", status, timer);
            }
        }

        result
    }

    // ========================================================================
    // Discovery Methods
    // ========================================================================

    /// Find all nodes registered in the system
    ///
    /// WARNING: This is an expensive operation that fetches all node accounts.
    /// Use sparingly, especially on mainnet.
    ///
    /// It sends one `getProgramAccounts` request. The RPC scans every account
    /// the program owns, and the payload grows with the registered nodes. RPC
    /// is slow and expensive. A storage node keeps its view from the block
    /// stream and fetches accounts around an epoch transition only. Call this
    /// only where the block stream cannot give the answer, and say why at the
    /// call site.
    pub async fn get_all_nodes(&self) -> Result<Vec<(Address, Node)>, RpcError> {
        let config = RpcProgramAccountsConfig {
            filters: Some(vec![RpcFilterType::Memcmp(Memcmp::new_raw_bytes(
                0, // Offset 0 is the discriminator
                vec![AccountType::Node as u8],
            ))]),
            account_config: solana_client::rpc_config::RpcAccountInfoConfig {
                encoding: Some(solana_account_decoder::UiAccountEncoding::Base64),
                commitment: Some(CommitmentConfig {
                    commitment: self.rpc().commitment(),
                }),
                data_slice: None,
                min_context_slot: None,
            },
            with_context: None,
            sort_results: None,
        };

        let program_id: Address = tapedrive::ID.into();
        let accounts = self.rpc().get_program_accounts(&program_id, config).await?;

        accounts
            .into_iter()
            .map(|(pubkey, account)| {
                let node = Node::unpack_with_discriminator(&account.data).copied()
                    .map_err(|e| RpcError::Deserialization(e.to_string()))?;
                Ok((pubkey, node))
            })
            .collect()
    }

    /// Find all tapes registered in the system
    ///
    /// WARNING: This is an expensive operation that fetches all tape accounts.
    /// Use sparingly, especially on mainnet.
    ///
    /// It sends one `getProgramAccounts` request. The RPC scans every account
    /// the program owns, and the payload grows with the tapes on chain. RPC
    /// is slow and expensive. A storage node keeps its view from the block
    /// stream and fetches accounts around an epoch transition only. Call this
    /// only where the block stream cannot give the answer, and say why at the
    /// call site.
    pub async fn get_all_tapes(&self) -> Result<Vec<(Address, Tape)>, RpcError> {
        let config = RpcProgramAccountsConfig {
            filters: Some(vec![RpcFilterType::Memcmp(Memcmp::new_raw_bytes(
                0, // Offset 0 is the discriminator
                vec![AccountType::Tape as u8],
            ))]),
            account_config: solana_client::rpc_config::RpcAccountInfoConfig {
                encoding: Some(solana_account_decoder::UiAccountEncoding::Base64),
                commitment: Some(CommitmentConfig {
                    commitment: self.rpc().commitment(),
                }),
                data_slice: None,
                min_context_slot: None,
            },
            with_context: None,
            sort_results: None,
        };

        let program_id: Address = tapedrive::ID.into();
        let accounts = self.rpc().get_program_accounts(&program_id, config).await?;

        accounts
            .into_iter()
            .map(|(pubkey, account)| {
                let tape = Tape::unpack_with_discriminator(&account.data).copied()
                    .map_err(|e| RpcError::Deserialization(e.to_string()))?;
                Ok((pubkey, tape))
            })
            .collect()
    }

    // ========================================================================
    // ID-based Lookups
    // ========================================================================

    /// Find a Node account by its NodeId.
    ///
    /// Uses getProgramAccounts with a memcmp filter on the id field.
    /// This is necessary when you only have the NodeId (e.g., from CommitteeMember)
    /// and need to look up the Node's network address or other metadata.
    ///
    /// # Arguments
    /// * `node_id` - The unique NodeId assigned when the node registered
    ///
    /// # Returns
    /// The Node account address and data, or an error if not found.
    ///
    /// This call is costly: it sends one `getProgramAccounts` request. The
    /// RPC scans every account the program owns to find the one that matches,
    /// so the work grows with the registered nodes and the tapes, and the
    /// payload is one account. RPC is slow and expensive. A storage node
    /// keeps its view from the block stream and fetches accounts around an
    /// epoch transition only. Call this only where the block stream cannot
    /// give the answer, and say why at the call site.
    pub async fn get_node_by_id(&self, node_id: NodeId) -> Result<(Address, Node), RpcError> {
        // Account layout: [discriminator (8 bytes)][id (8 bytes)]...
        // Filter on both discriminator and id field
        let id_bytes = node_id.as_u64().to_le_bytes();

        let config = RpcProgramAccountsConfig {
            filters: Some(vec![
                // Filter by discriminator at offset 0
                RpcFilterType::Memcmp(Memcmp::new_raw_bytes(
                    0,
                    vec![AccountType::Node as u8],
                )),
                // Filter by NodeId at offset 8 (after 8-byte discriminator)
                RpcFilterType::Memcmp(Memcmp::new_raw_bytes(
                    8,
                    id_bytes.to_vec(),
                )),
            ]),
            account_config: solana_client::rpc_config::RpcAccountInfoConfig {
                encoding: Some(solana_account_decoder::UiAccountEncoding::Base64),
                commitment: Some(CommitmentConfig {
                    commitment: self.rpc().commitment(),
                }),
                data_slice: None,
                min_context_slot: None,
            },
            with_context: None,
            sort_results: None,
        };

        let program_id: Address = tapedrive::ID.into();
        let accounts = self.rpc().get_program_accounts(&program_id, config).await?;

        accounts
            .into_iter()
            .next()
            .map(|(pubkey, account)| {
                let node = Node::unpack_with_discriminator(&account.data).copied()
                    .map_err(|e| RpcError::Deserialization(e.to_string()))?;
                Ok((pubkey, node))
            })
            .unwrap_or(Err(RpcError::Internal(format!("Node not found with id {}", node_id))))
    }

    /// Find a Tape account by its TapeNumber.
    ///
    /// Uses getProgramAccounts with a memcmp filter on the id field.
    ///
    /// # Arguments
    /// * `tape_number` - The unique TapeNumber assigned when the tape was created
    ///
    /// # Returns
    /// The Tape account address and data, or an error if not found.
    ///
    /// This call is costly: it sends one `getProgramAccounts` request. The
    /// RPC scans every account the program owns to find the one that matches,
    /// so the work grows with the registered nodes and the tapes, and the
    /// payload is one account. RPC is slow and expensive. A storage node
    /// keeps its view from the block stream and fetches accounts around an
    /// epoch transition only. Call this only where the block stream cannot
    /// give the answer, and say why at the call site.
    pub async fn get_tape_by_number(&self, tape_number: TapeNumber) -> Result<(Address, Tape), RpcError> {
        // Account layout: [discriminator (8 bytes)][id (8 bytes)]...
        let id_bytes = tape_number.as_u64().to_le_bytes();

        let config = RpcProgramAccountsConfig {
            filters: Some(vec![
                // Filter by discriminator at offset 0
                RpcFilterType::Memcmp(Memcmp::new_raw_bytes(
                    0,
                    vec![AccountType::Tape as u8],
                )),
                // Filter by TapeNumber at offset 8 (after 8-byte discriminator)
                RpcFilterType::Memcmp(Memcmp::new_raw_bytes(
                    8,
                    id_bytes.to_vec(),
                )),
            ]),
            account_config: solana_client::rpc_config::RpcAccountInfoConfig {
                encoding: Some(solana_account_decoder::UiAccountEncoding::Base64),
                commitment: Some(CommitmentConfig {
                    commitment: self.rpc().commitment(),
                }),
                data_slice: None,
                min_context_slot: None,
            },
            with_context: None,
            sort_results: None,
        };

        let program_id: Address = tapedrive::ID.into();
        let accounts = self.rpc().get_program_accounts(&program_id, config).await?;

        accounts
            .into_iter()
            .next()
            .map(|(pubkey, account)| {
                let tape = Tape::unpack_with_discriminator(&account.data).copied()
                    .map_err(|e| RpcError::Deserialization(e.to_string()))?;
                Ok((pubkey, tape))
            })
            .unwrap_or(Err(RpcError::Internal(format!("Tape not found with number {}", tape_number))))
    }

    /// Fetch a Tape account by its PDA address directly.
    ///
    /// This is useful when you already know the tape address (e.g., from
    /// `tape_pda(authority)`) and need to read the on-chain data.
    ///
    /// # Arguments
    /// * `address` - The tape PDA address
    pub async fn get_tape_by_address(&self, address: &Address) -> Result<Tape, RpcError> {
        let account = self.rpc().get_account(address).await?;
        Tape::unpack_with_discriminator(&account.data).copied()
            .map_err(|e| RpcError::Deserialization(e.to_string()))
    }

    /// Read the system row and one epoch's accounts in a single round trip.
    ///
    /// The epoch is a guess. The caller compares the returned system row
    /// against it and discards the rest if it missed. Absent accounts come
    /// back as None.
    ///
    /// This call is costly: it sends one `getMultipleAccounts` request with
    /// the System address, the Epoch address and one address per group, and
    /// the payload grows with the group count. The RPC refuses a request with
    /// more than 100 addresses, so the read fails past 98 groups. RPC is slow
    /// and expensive. A storage node keeps its view from the block stream and
    /// fetches accounts around an epoch transition only. Call this only where
    /// the block stream cannot give the answer, and say why at the call site.
    pub async fn get_epoch_batch_with_commitment(
        &self,
        epoch: EpochNumber,
        total_groups: u64,
        commitment: CommitmentLevel,
    ) -> Result<EpochBatch, RpcError> {
        let group_count = usize::try_from(total_groups).map_err(|_| {
            RpcError::Deserialization(format!("group count too large: {total_groups}"))
        })?;

        let mut addresses = Vec::with_capacity(FIXED_ACCOUNT_COUNT + group_count);
        addresses.push(SYSTEM_ADDRESS);
        addresses.push(epoch_pda(epoch).0);
        addresses.extend((0..total_groups).map(|idx| group_pda(epoch, GroupIndex(idx)).0));

        let accounts = self
            .rpc()
            .get_multiple_accounts_with_commitment(&addresses, commitment, None)
            .await?;

        if accounts.len() != addresses.len() {
            return Err(RpcError::Deserialization(format!(
                "epoch batch returned {} accounts, expected {}",
                accounts.len(),
                addresses.len()
            )));
        }

        let system = accounts[0]
            .as_ref()
            .ok_or(RpcError::AccountNotFound(SYSTEM_ADDRESS))
            .and_then(|account| {
                System::unpack_with_discriminator(&account.data)
                    .copied()
                    .map_err(|e| RpcError::Deserialization(e.to_string()))
            })?;

        // Nothing below is worth decoding when the guess already missed: the
        // caller discards every speculative field the moment the epoch differs.
        if system.current_epoch != epoch {
            return Ok(EpochBatch {
                system,
                epoch: None,
                groups: Vec::new(),
            });
        }

        let epoch_row = match &accounts[1] {
            None => None,
            Some(account) => Some(
                Epoch::unpack_with_discriminator(&account.data)
                    .copied()
                    .map_err(|e| RpcError::Deserialization(e.to_string()))?,
            ),
        };

        let mut groups = Vec::with_capacity(group_count);
        for (index, account) in accounts[FIXED_ACCOUNT_COUNT..].iter().enumerate() {
            groups.push(match account {
                None => None,
                Some(account) => {
                    Some(unpack_group(&account.data, epoch, GroupIndex(index as u64))?)
                }
            });
        }

        Ok(EpochBatch {
            system,
            epoch: epoch_row,
            groups,
        })
    }

}

/// One speculative read of the system row plus an epoch's accounts.
///
/// Every field except the system row is optional, because the epoch was a
/// guess and a miss simply yields empty slots.
pub struct EpochBatch {
    pub system: System,
    pub epoch: Option<Epoch>,
    pub groups: Vec<Option<Group>>,
}

fn unpack_group(data: &[u8], epoch: EpochNumber, group: GroupIndex) -> Result<Group, RpcError> {
    if data.len() < Group::get_size() {
        return Err(RpcError::Deserialization(format!(
            "Group account too small: {} bytes (expected {})",
            data.len(),
            Group::get_size()
        )));
    }

    let decoded = Group::unpack_with_discriminator(data).copied()
        .map_err(|error| RpcError::Deserialization(error.to_string()))?;

    if decoded.epoch != epoch || decoded.id != group {
        return Err(RpcError::Deserialization(format!(
            "Group account mismatch: got epoch {} group {}, expected epoch {} group {}",
            decoded.epoch, decoded.id, epoch, group
        )));
    }

    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytemuck::Zeroable;
    use rpc_litesvm::LiteSvmRpc;
    use tape_api::program::tapedrive;
    use tape_core::bls::BlsPrivateKey;
    use tape_core::types::StorageUnits;

    fn client() -> RpcClient<LiteSvmRpc> {
        RpcClient::from_rpc(LiteSvmRpc::new())
    }

    fn address(byte: u8) -> Address {
        let mut bytes = [0u8; 32];
        bytes[0] = byte;
        Address::new(bytes)
    }

    #[tokio::test]
    async fn groups_batch_reads_deterministic_pdas() {
        let client = client();
        let epoch = EpochNumber(9);
        let mut expected = Vec::new();

        for idx in 0..2 {
            let group_id = GroupIndex(idx);
            let (group_address, _) = group_pda(epoch, group_id);
            let mut group = Group {
                epoch,
                id: group_id,
                size: StorageUnits::gb(2 + idx),
                ..Group::zeroed()
            };

            let sk = BlsPrivateKey::from_random();
            group.spools[0].node = address((idx + 1) as u8);
            group.spools[0].bls_pubkey = sk.public_key().expect("bls pubkey");

            client
                .rpc()
                .set_account_data(group_address, tapedrive::ID, &group.pack())
                .expect("store group");
            expected.push(group);
        }

        let decoded = client
            .get_groups(epoch, expected.len() as u64)
            .await
            .expect("read groups");
        assert_eq!(decoded, expected);
    }

    // nodes come back in the order asked across two requests, with None for an address that has no account
    #[tokio::test]
    async fn nodes_batch() {
        let client = client();
        let mut addresses = Vec::new();
        for id in 0..=MAX_ACCOUNTS_PER_CALL as u64 {
            let node_address = Address::new_unique();
            let node = Node { id: NodeId(id), ..Node::zeroed() };
            client
                .rpc()
                .set_account_data(node_address, tapedrive::ID, &node.pack())
                .expect("store node");
            addresses.push(node_address);
        }
        addresses.insert(1, Address::new_unique());

        let nodes = client
            .get_nodes_by_address(&addresses)
            .await
            .expect("read nodes");

        let mut ids = Vec::new();
        for node in nodes.iter().flatten() {
            ids.push(node.id.0);
        }
        let expected: Vec<u64> = (0..=MAX_ACCOUNTS_PER_CALL as u64).collect();
        assert_eq!(nodes.len(), addresses.len());
        assert_eq!(nodes[1], None);
        assert_eq!(ids, expected);
    }

    // the batch holds the system row, the epoch row and one slot per group
    #[tokio::test]
    async fn epoch_batch_reads_groups() {
        let client = client();
        let rpc = client.rpc();
        let epoch = EpochNumber(9);
        let (epoch_address, _) = epoch_pda(epoch);
        let (group_address, _) = group_pda(epoch, GroupIndex(1));

        let system = System { current_epoch: epoch, ..System::zeroed() };
        let epoch_row = Epoch { id: epoch, ..Epoch::zeroed() };
        let group = Group { epoch, id: GroupIndex(1), ..Group::zeroed() };

        rpc.set_account_data(SYSTEM_ADDRESS, tapedrive::ID, &system.pack())
            .expect("store system");
        rpc.set_account_data(epoch_address, tapedrive::ID, &epoch_row.pack())
            .expect("store epoch");
        rpc.set_account_data(group_address, tapedrive::ID, &group.pack())
            .expect("store group");

        let batch = client
            .get_epoch_batch_with_commitment(epoch, 2, rpc.commitment())
            .await
            .expect("read batch");

        assert_eq!(batch.system, system);
        assert_eq!(batch.epoch, Some(epoch_row));
        assert_eq!(batch.groups, vec![None, Some(group)]);
    }
}
