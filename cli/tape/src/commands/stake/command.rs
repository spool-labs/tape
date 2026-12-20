//! Declares `tape stake` subcommands, joins their outputs, and dispatches each one.

use std::path::PathBuf;

use clap::Subcommand;
use ratatui::text::Text;
use serde::Serialize;

use crate::context::Context;
use crate::error::Result;
use crate::output::CliOutput;
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

use super::advance_pool::{run_advance_pool, AdvancePoolOutput};
use super::delegate::{run_delegate, DelegateArgs, DelegateOutput};
use super::info::{run_info, StakeInfoOutput};
use super::list::{run_list, StakeListOutput};
use super::merge::{run_merge, MergeArgs, MergeOutput};
use super::split::{run_split, SplitArgs, SplitOutput};
use super::unlock::{run_unlock, UnlockOutput};
use super::unstake::{run_unstake, UnstakeOutput};

#[derive(Subcommand)]
pub enum StakeCommand {
    /// Delegate TAPE to a node's staking pool and save the stake keypair locally.
    #[command(alias = "add")]
    Delegate(DelegateArgs),

    /// Request unlock of a delegated stake from its pool.
    Unlock {
        /// Path to the stake keypair file.
        #[arg(long = "stake", value_name = "PATH")]
        stake: PathBuf,
    },

    /// Withdraw an unlocked stake, sweep TAPE to the payer wallet, and close the stake ATA.
    Unstake {
        /// Path to the stake keypair file.
        #[arg(long = "stake", value_name = "PATH")]
        stake: PathBuf,
    },

    /// Advance a node's staking pool to the current epoch.
    AdvancePool {
        /// Target node/pool address (node PDA or node authority public key).
        #[arg(long = "pool", value_name = "ADDRESS")]
        pool: String,
    },

    /// Show on-chain state of a stake account (walletless read-only).
    Info {
        /// Path to a local stake keypair file.
        #[arg(
            long = "stake",
            value_name = "PATH",
            required_unless_present = "address",
            conflicts_with = "address"
        )]
        stake: Option<PathBuf>,

        /// Stake account PDA address (base58) to inspect without a local keypair.
        #[arg(
            long = "address",
            value_name = "ADDRESS",
            required_unless_present = "stake",
            conflicts_with = "stake"
        )]
        address: Option<String>,
    },

    /// List live stakes for keypairs saved in `~/.tape/stakes/` (walletless read-only).
    List,

    /// Split part of an active stake into a new stake account on the same pool.
    Split(SplitArgs),

    /// Merge an active source stake into an active destination stake with matching pool and activation epoch.
    Merge(MergeArgs),
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum StakeOutput {
    Delegate(DelegateOutput),
    Unlock(UnlockOutput),
    Unstake(UnstakeOutput),
    AdvancePool(AdvancePoolOutput),
    Info(StakeInfoOutput),
    List(StakeListOutput),
    Split(SplitOutput),
    Merge(MergeOutput),
}

impl CliOutput for StakeOutput {
    fn print_text(&self) {
        match self {
            Self::Delegate(out) => out.print_text(),
            Self::Unlock(out) => out.print_text(),
            Self::Unstake(out) => out.print_text(),
            Self::AdvancePool(out) => out.print_text(),
            Self::Info(out) => out.print_text(),
            Self::List(out) => out.print_text(),
            Self::Split(out) => out.print_text(),
            Self::Merge(out) => out.print_text(),
        }
    }
}

impl Styled for StakeOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        match self {
            Self::Delegate(out) => out.styled(theme),
            Self::Unlock(out) => out.styled(theme),
            Self::Unstake(out) => out.styled(theme),
            Self::AdvancePool(out) => out.styled(theme),
            Self::Info(out) => out.styled(theme),
            Self::List(out) => out.styled(theme),
            Self::Split(out) => out.styled(theme),
            Self::Merge(out) => out.styled(theme),
        }
    }
}

/// Run one `tape stake` subcommand.
///
/// Each arm's future is boxed to avoid inflating the main thread's stack frame
/// in debug builds.
pub async fn run(ctx: &Context, action: StakeCommand) -> Result<StakeOutput> {
    match action {
        StakeCommand::Delegate(args) => Box::pin(run_delegate(ctx, args))
            .await
            .map(StakeOutput::Delegate),
        StakeCommand::Unlock { stake } => Box::pin(run_unlock(ctx, &stake))
            .await
            .map(StakeOutput::Unlock),
        StakeCommand::Unstake { stake } => Box::pin(run_unstake(ctx, &stake))
            .await
            .map(StakeOutput::Unstake),
        StakeCommand::AdvancePool { pool } => Box::pin(run_advance_pool(ctx, &pool))
            .await
            .map(StakeOutput::AdvancePool),
        StakeCommand::Info { stake, address } => {
            Box::pin(run_info(ctx, stake.as_deref(), address.as_deref()))
                .await
                .map(StakeOutput::Info)
        }
        StakeCommand::List => Box::pin(run_list(ctx)).await.map(StakeOutput::List),
        StakeCommand::Split(args) => Box::pin(run_split(ctx, args))
            .await
            .map(StakeOutput::Split),
        StakeCommand::Merge(args) => Box::pin(run_merge(ctx, args))
            .await
            .map(StakeOutput::Merge),
    }
}
