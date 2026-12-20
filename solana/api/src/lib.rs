#![allow(unexpected_cfgs)]

pub mod compute;
pub mod consts;
pub mod dynamic;
pub mod errors;
pub mod event;
pub mod genesis;
pub mod helpers;
pub mod program;
pub mod instruction;
pub mod loaders;
pub mod state;
pub mod utils;

pub use crate::compute::{CLOSE_READER_CU, REGISTER_READER_CU};
pub use crate::instruction::{build_close_reader_ix, build_register_reader_ix};
pub use crate::program::tapedrive::reader_pda;
pub use crate::state::{
    Reader, MLKEM768_EK_BYTES, MLKEM768_X25519_EK_BYTES, READER_ALG_MLKEM768,
    READER_ALG_MLKEM768_X25519, X25519_PK_BYTES,
};

pub mod prelude {
    pub use tape_core::prelude::*;
    pub use tape_crypto::prelude::*;

    pub use crate::event::EventType;
    pub use crate::program::{exchange, staking, tapedrive, token};
    pub use crate::program::{
        archive_ata,
        archive_pda,
        epoch_pda,
        exchange_ata,
        exchange_pda,
        group_pda,
        history_pda,
        invalidation_proposal_pda,
        metadata_pda,
        mint_pda,
        node_pda,
        permission_pda,
        reader_pda,
        snapshot_tape_pda,
        stake_pda,
        subsidy_ata,
        subsidy_pda,
        system_pda,
        tape_pda,
        track_pda,
        treasury_pda,
        vault_pda,
        vote_pda,
        TrackAddress,
    };
    pub use crate::state::{
        AccountType,
        Archive,
        Epoch,
        Exchange,
        Group,
        Node,
        Permission,
        Proposal,
        Reader,
        Stake,
        System,
        Tape,
        Treasury,
        Vote,
        MLKEM768_EK_BYTES,
        MLKEM768_X25519_EK_BYTES,
        READER_ALG_MLKEM768,
        READER_ALG_MLKEM768_X25519,
        X25519_PK_BYTES,
    };
    pub use crate::compute::{CLOSE_READER_CU, REGISTER_READER_CU};
    pub use crate::instruction::{build_close_reader_ix, build_register_reader_ix};
}
