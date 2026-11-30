use tape_rpc::{CommitmentLevel, Rpc, RpcError};
use tape_rpc_client::{EpochBatch, RpcClient};
use tape_core::types::{EpochNumber, SlotNumber};

use crate::{EpochBundle, ProtocolState};

/// How much of the protocol state a caller actually needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FetchScope {
    /// The current epoch only.
    ///
    /// Enough to route a read or a write: the client picks peers from the
    /// current groups and maps spools through them. The previous bundle and
    /// the next epochs exist for node-side recovery and consensus, which no
    /// client path reads.
    Current,

    /// Current, previous, next and candidate epochs.
    Full,
}

pub async fn fetch_state<R: Rpc>(rpc: &RpcClient<R>) -> Result<ProtocolState, RpcError> {
    fetch_state_with_commitment(rpc, rpc.rpc().commitment()).await
}

/// Fetch the full protocol state from answers at `slot` or later
///
/// Separate reads can come from servers a slot apart, and a cache can hold an
/// answer past the block that changed it. A caller reacting to a block passes
/// that block's slot, so every account it reads has seen the block.
pub async fn fetch_state_no_older_than<R: Rpc>(
    rpc: &RpcClient<R>,
    slot: SlotNumber,
) -> Result<ProtocolState, RpcError> {
    fetch_state_scoped(rpc, rpc.rpc().commitment(), Some(slot), FetchScope::Full).await
}

/// Fetch only what a client needs to route traffic.
pub async fn fetch_state_current<R: Rpc>(rpc: &RpcClient<R>) -> Result<ProtocolState, RpcError> {
    fetch_state_scoped(rpc, rpc.rpc().commitment(), None, FetchScope::Current).await
}

pub async fn fetch_state_with_commitment<R: Rpc>(
    rpc: &RpcClient<R>,
    commitment: CommitmentLevel,
) -> Result<ProtocolState, RpcError> {
    fetch_state_scoped(rpc, commitment, None, FetchScope::Full).await
}

/// Fetch protocol state, limited to what the scope asks for
pub async fn fetch_state_scoped<R: Rpc>(
    rpc: &RpcClient<R>,
    commitment: CommitmentLevel,
    min_slot: Option<SlotNumber>,
    scope: FetchScope,
) -> Result<ProtocolState, RpcError> {
    let want_full = matches!(scope, FetchScope::Full);

    // Reads the caller did not ask for resolve to nothing, rather than to a
    // fabricated missing-account error that cannot be told apart from a real one.
    async fn when<Fetched, Fetch>(want: bool, fetch: Fetch) -> Result<Option<Fetched>, RpcError>
    where
        Fetch: std::future::Future<Output = Result<Fetched, RpcError>>,
    {
        match want {
            true => optional_account(fetch.await),
            false => Ok(None),
        }
    }

    let system = rpc
        .get_system_with_commitment(commitment, min_slot)
        .await?;

    let next = system.current_epoch.next();
    let candidate = system.current_epoch.saturating_add(EpochNumber(2));
    let prev = system.current_epoch.prev();

    // Every account below has a known address once the system row is read, so
    // the reads collapse into one concurrent round; groups follow in a second
    // round because their counts come from the epoch rows.
    let has_previous = want_full && !system.current_epoch.is_zero();
    let (current_epoch, prev_epoch, next_epoch, candidate_epoch) = tokio::join!(
        rpc.get_epoch_with_commitment(system.current_epoch, commitment, min_slot),
        async {
            match has_previous {
                true => rpc.get_epoch_with_commitment(prev, commitment, min_slot).await.map(Some),
                false => Ok(None),
            }
        },
        when(want_full, rpc.get_epoch_with_commitment(next, commitment, min_slot)),
        when(want_full, rpc.get_epoch_with_commitment(candidate, commitment, min_slot)),
    );

    let current_epoch = current_epoch?;
    let prev_epoch = match prev_epoch {
        Ok(epoch) => epoch,
        Err(RpcError::AccountNotFound(_)) => None,
        Err(error) => return Err(error),
    };
    let next_epoch = next_epoch?;
    let candidate_epoch = candidate_epoch?;

    let (current_groups, prev_groups) = tokio::join!(
        rpc.get_groups_with_commitment(
            current_epoch.id,
            current_epoch.total_groups,
            commitment,
            min_slot,
        ),
        async {
            match &prev_epoch {
                Some(epoch) => rpc
                    .get_groups_with_commitment(epoch.id, epoch.total_groups, commitment, min_slot)
                    .await
                    .map(Some),
                None => Ok(None),
            }
        },
    );

    let prev_groups = match (&prev_epoch, prev_groups) {
        (None, _) => Ok(None),
        (Some(_), result) => result,
    };

    let current = EpochBundle::new(current_epoch, current_groups?);

    // A missing previous epoch drops the whole bundle; a present epoch with a
    // failing group read is a real error, as before.
    let previous = match prev_epoch {
        None => None,
        Some(epoch) => {
            let groups = prev_groups?.ok_or_else(|| {
                RpcError::Deserialization("previous groups missing".into())
            })?;
            Some(EpochBundle::new(epoch, groups))
        }
    };

    // The next epoch's joined set starts empty. A node fills it from the
    // join and eviction events of the current epoch.
    let mut state = ProtocolState::new(system, current);
    state.previous = previous;
    state.next_epoch = next_epoch;
    state.candidate_epoch = candidate_epoch;
    Ok(state)
}


/// A guess at which epoch is current, carried over from a previous run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EpochGuess {
    pub epoch: EpochNumber,
    pub total_groups: u64,
}

/// Fetch current state in one round trip when the guess is right
///
/// A guessed epoch lets the epoch and group reads go out alongside
/// the system read instead of chaining off it. Nothing is adopted unless the
/// system row confirms the guess, so a stale guess costs one extra round.
pub async fn fetch_state_speculative<R: Rpc>(
    rpc: &RpcClient<R>,
    guess: EpochGuess,
) -> Result<ProtocolState, RpcError> {
    let commitment = rpc.rpc().commitment();
    let batch = rpc
        .get_epoch_batch_with_commitment(guess.epoch, guess.total_groups, commitment)
        .await?;

    match assemble_speculative(batch, guess) {
        Some(state) => Ok(state),
        None => fetch_state_scoped(rpc, commitment, None, FetchScope::Current).await,
    }
}

/// Build state from a speculative batch, or nothing if the guess missed.
///
/// Kept separate so the acceptance rules can be tested without an RPC.
fn assemble_speculative(batch: EpochBatch, guess: EpochGuess) -> Option<ProtocolState> {
    // The whole safety argument sits on this line: cached addresses are only
    // ever adopted when the freshly read system row agrees.
    if batch.system.current_epoch != guess.epoch {
        return None;
    }

    let epoch = batch.epoch?;

    // The group count is part of the guess, so it can be short or long even
    // when the epoch is right. Anything less than complete is a miss.
    if epoch.total_groups != guess.total_groups {
        return None;
    }
    let groups: Vec<_> = batch.groups.into_iter().collect::<Option<Vec<_>>>()?;

    Some(ProtocolState::new(batch.system, EpochBundle::new(epoch, groups)))
}

pub async fn fetch_epoch_bundle<R: Rpc>(
    rpc: &RpcClient<R>,
    epoch: EpochNumber,
) -> Result<EpochBundle, RpcError> {
    fetch_epoch_bundle_with_commitment(rpc, epoch, rpc.rpc().commitment()).await
}

pub async fn fetch_epoch_bundle_with_commitment<R: Rpc>(
    rpc: &RpcClient<R>,
    epoch: EpochNumber,
    commitment: CommitmentLevel,
) -> Result<EpochBundle, RpcError> {
    let epoch = rpc
        .get_epoch_with_commitment(epoch, commitment, None)
        .await?;

    let groups = rpc
        .get_groups_with_commitment(epoch.id, epoch.total_groups, commitment, None)
        .await?;

    Ok(EpochBundle::new(epoch, groups))
}

fn optional_account<T>(result: Result<T, RpcError>) -> Result<Option<T>, RpcError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(RpcError::AccountNotFound(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::state::{Epoch, Group, System};

    use super::*;

    fn batch(current: u64, epoch_id: u64, groups: u64) -> EpochBatch {
        let mut system = System::zeroed();
        system.current_epoch = EpochNumber(current);

        let mut epoch = Epoch::zeroed();
        epoch.id = EpochNumber(epoch_id);
        epoch.total_groups = groups;

        EpochBatch {
            system,
            epoch: Some(epoch),
            groups: (0..groups).map(|_| Some(Group::zeroed())).collect(),
        }
    }

    fn guess(epoch: u64, groups: u64) -> EpochGuess {
        EpochGuess {
            epoch: EpochNumber(epoch),
            total_groups: groups,
        }
    }

    // the happy path: the system row confirms the guess
    #[test]
    fn guess_confirmed() {
        let state = assemble_speculative(batch(7, 7, 3), guess(7, 3)).expect("adopted");
        assert_eq!(state.current.epoch.id, EpochNumber(7));
        assert_eq!(state.current.groups().len(), 3);
        assert!(state.previous.is_none(), "speculation only ever yields the current bundle");
    }

    // the next epoch's active set is cut at the committee size of the system row
    #[test]
    fn joined_cap() {
        let mut confirmed = batch(7, 7, 1);
        confirmed.system.committee_size = 44;

        let state = assemble_speculative(confirmed, guess(7, 1)).expect("adopted");

        assert_eq!(state.next_joined.cap(), 44);
        assert!(state.next_joined.is_empty());
    }

    // the whole safety argument: a stale guess is never adopted
    #[test]
    fn epoch_advanced() {
        assert!(assemble_speculative(batch(8, 7, 3), guess(7, 3)).is_none());
    }

    // the epoch can be right while the group count moved
    #[test]
    fn group_count_disagrees() {
        assert!(assemble_speculative(batch(7, 7, 4), guess(7, 3)).is_none());
    }

    // a partial reply is a miss, not a truncated state
    #[test]
    fn missing_group() {
        let mut partial = batch(7, 7, 3);
        partial.groups[1] = None;
        assert!(assemble_speculative(partial, guess(7, 3)).is_none());
    }

    // an empty epoch slot means the guessed address held nothing
    #[test]
    fn missing_epoch() {
        let mut no_epoch = batch(7, 7, 2);
        no_epoch.epoch = None;
        assert!(assemble_speculative(no_epoch, guess(7, 2)).is_none());
    }
}
