use tape_solana::*;
use tape_crypto::address::Address;
use crate::program::tapedrive;
use crate::program::tapedrive::*;
use crate::consts::NAME_LENGTH;
use crate::utils::to_name;
use crate::utils::ata;
use tape_core::types::{GroupIndex, SpoolIndex};
use tape_core::types::network::NetworkAddress;
use tape_core::types::tls::NetworkTlsPubkey;
use tape_core::system::{NodeKind, NodePreferences};
use tape_core::types::{BasisPoints, EpochDuration, EpochNumber, StorageUnits};
use tape_core::types::coin::{Coin, SOL, TAPE};

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct RegisterNode {
    pub kind: u64,
    pub name: [u8; NAME_LENGTH],
    pub commission_rate: BasisPoints,
    pub network_address: NetworkAddress,
    pub network_tls: NetworkTlsPubkey,
    pub vote_authority: Address,
    pub preferences: NodePreferences,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct JoinCommittee {}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SyncSpool {
    pub spool: SpoolIndex,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetAuthority {}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetNetworkAddress {
    pub network_address: NetworkAddress,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetNetworkTls {
    pub network_tls: NetworkTlsPubkey,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetVoteAuthority {
    pub vote_authority: Address,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetName {
    pub name: [u8; NAME_LENGTH],
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetStoragePrice {
    pub price: Coin<TAPE>,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetAccessThreshold {
    pub access_threshold: Coin<TAPE>,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetBurnFeeBps {
    pub burn_fee_bps: BasisPoints,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetSubsidyDecayBps {
    pub subsidy_decay_bps: BasisPoints,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetEpochDuration {
    pub epoch_duration: EpochDuration,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetNetworkCapacity {
    pub capacity: StorageUnits,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetSpoolSize {
    pub spool_size: StorageUnits,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetMaxReservationEpochs {
    pub max_reservation_epochs: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetChallengeCadence {
    pub challenge_cadence: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetBlockSize {
    pub block_size: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetUploadWindow {
    pub upload_window: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetBlockFee {
    pub block_fee: Coin<SOL>,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetCommissionRate {
    pub commission_rate: BasisPoints,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetCommitteeSize {
    pub committee_size: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetSpoolGroups {
    pub spool_groups: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct ClaimCommission {}


#[allow(clippy::too_many_arguments)]
pub fn build_register_node_ix(
    fee_payer: Address,
    authority: Address,
    kind: NodeKind,
    name: [u8; NAME_LENGTH],
    commission_rate: BasisPoints,
    network_address: NetworkAddress,
    network_tls: NetworkTlsPubkey,
    vote_authority: Address,
    preferences: NodePreferences,
) -> Instruction {

    let (system_address, _) = system_pda();
    let (node_address, _) = node_pda(authority);
    let (history_address, _) = history_pda(node_address);
    let (blacklist_address, _) = blacklist_pda(node_address);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),

            AccountMeta::new(system_address.into(), false),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new(history_address.into(), false),
            AccountMeta::new(blacklist_address.into(), false),

            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(sysvar::rent::ID, false),

            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: RegisterNode {
            kind: kind.into(),
            name,
            commission_rate,
            network_address,
            network_tls,
            vote_authority,
            preferences,
        }.to_bytes(),
    }
}

pub fn build_join_committee_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    current_epoch: EpochNumber,
) -> Instruction {

    let (system_address, _) = system_pda();
    let next_epoch = current_epoch.next();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (next_epoch_address, _) = epoch_pda(next_epoch);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new(next_epoch_address.into(), false),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: JoinCommittee {}.to_bytes(),
    }
}

pub fn build_sync_spool_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    epoch: EpochNumber,
    group: GroupIndex,
    spool: SpoolIndex,
) -> Instruction {

    let (system_address, _) = system_pda();
    let (epoch_address, _) = epoch_pda(epoch);
    let (group_address, _) = group_pda(epoch, group);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new(epoch_address.into(), false),
            AccountMeta::new(group_address.into(), false),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: SyncSpool {
            spool,
        }.to_bytes(),
    }
}

pub fn build_set_authority_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    new_authority: Address,
) -> Instruction {

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new_readonly(new_authority.into(), false),
            AccountMeta::new(node_address.into(), false),
        ],
        data: SetAuthority {}.to_bytes(),
    }
}

pub fn build_set_vote_authority_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    vote_authority: Address,
) -> Instruction {
    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
        ],
        data: SetVoteAuthority { vote_authority }.to_bytes(),
    }
}

pub fn build_set_name_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    name: &str,
) -> Instruction {
    let name = to_name(name);

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
        ],
        data: SetName {
            name,
        }.to_bytes(),
    }
}

pub fn build_set_network_address_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    network_address: NetworkAddress,
) -> Instruction {

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
        ],
        data: SetNetworkAddress {
            network_address,
        }.to_bytes(),
    }
}

pub fn build_set_network_tls_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    network_tls: NetworkTlsPubkey,
) -> Instruction {

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
        ],
        data: SetNetworkTls {
            network_tls,
        }.to_bytes(),
    }
}

pub fn build_set_commission_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    commission_rate: BasisPoints,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetCommissionRate {
            commission_rate,
        }.to_bytes(),
    }
}

pub fn build_claim_commission_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
) -> Instruction {

    let authority_ata        = ata(&authority);
    let (archive_address, _) = archive_pda();
    let (archive_ata, _)     = archive_ata();
    let (event_address, _)   = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(authority_ata.into(), false),

            AccountMeta::new(archive_address.into(), false),
            AccountMeta::new(archive_ata.into(), false),

            AccountMeta::new(node_address.into(), false),

            AccountMeta::new_readonly(spl_token::ID, false),

            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: ClaimCommission {}.to_bytes(),
    }
}

pub fn build_set_network_capacity_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    capacity: StorageUnits,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetNetworkCapacity {
            capacity,
        }.to_bytes(),
    }
}

pub fn build_set_spool_size_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    spool_size: StorageUnits,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetSpoolSize {
            spool_size,
        }.to_bytes(),
    }
}

pub fn build_set_max_reservation_epochs_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    max_reservation_epochs: u64,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetMaxReservationEpochs {
            max_reservation_epochs,
        }.to_bytes(),
    }
}

pub fn build_set_challenge_cadence_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    challenge_cadence: u64,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetChallengeCadence {
            challenge_cadence,
        }.to_bytes(),
    }
}

pub fn build_set_block_size_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    block_size: u64,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetBlockSize { block_size }.to_bytes(),
    }
}

pub fn build_set_upload_window_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    upload_window: u64,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetUploadWindow { upload_window }.to_bytes(),
    }
}

pub fn build_set_block_fee_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    block_fee: Coin<SOL>,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetBlockFee { block_fee }.to_bytes(),
    }
}

pub fn build_set_storage_price_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    price: Coin<TAPE>,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetStoragePrice {
            price,
        }.to_bytes(),
    }
}

pub fn build_set_access_threshold_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    access_threshold: Coin<TAPE>,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetAccessThreshold {
            access_threshold,
        }
        .to_bytes(),
    }
}

pub fn build_set_burn_fee_bps_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    burn_fee_bps: BasisPoints,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetBurnFeeBps {
            burn_fee_bps,
        }.to_bytes(),
    }
}

pub fn build_set_subsidy_decay_bps_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    subsidy_decay_bps: BasisPoints,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetSubsidyDecayBps {
            subsidy_decay_bps,
        }.to_bytes(),
    }
}

pub fn build_set_epoch_duration_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    epoch_duration: EpochDuration,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetEpochDuration {
            epoch_duration,
        }.to_bytes(),
    }
}

pub fn build_set_committee_size_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    committee_size: u64,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetCommitteeSize {
            committee_size,
        }.to_bytes(),
    }
}

pub fn build_set_spool_groups_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
    spool_groups: u64,
) -> Instruction {
    let (system_address, _) = system_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
        ],
        data: SetSpoolGroups {
            spool_groups,
        }.to_bytes(),
    }
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;

    use super::*;

    #[test]
    fn register_node_decodes_domain_address() {
        let network_address = NetworkAddress::new_domain("node07.devnet.tape.network", 3430)
            .expect("domain");
        let ix = build_register_node_ix(
            Address::new_unique(),
            Address::new_unique(),
            NodeKind::Storage,
            to_name("node07"),
            BasisPoints(100),
            network_address,
            NetworkTlsPubkey::new_unique(),
            Address::new_unique(),
            NodePreferences::zeroed(),
        );

        let decoded = RegisterNode::try_from_bytes(&ix.data[1..]).expect("decode");

        assert_eq!(decoded.network_address, network_address);
        assert_eq!(
            decoded.network_address.domain(),
            Some("node07.devnet.tape.network")
        );
    }

    #[test]
    fn set_network_address_decodes_domain_address() {
        let network_address = NetworkAddress::new_domain("node07.devnet.tape.network", 3430)
            .expect("domain");
        let ix = build_set_network_address_ix(
            Address::new_unique(),
            Address::new_unique(),
            Address::new_unique(),
            network_address,
        );

        let decoded = SetNetworkAddress::try_from_bytes(&ix.data[1..]).expect("decode");

        assert_eq!(decoded.network_address, network_address);
        assert_eq!(
            decoded.network_address.domain(),
            Some("node07.devnet.tape.network")
        );
    }
}
