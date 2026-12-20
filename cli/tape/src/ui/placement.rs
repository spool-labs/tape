//! One plan for a transfer made of several writes

use std::sync::{Arc, Mutex};

use tape_core::thresholds::NetworkParams;
use tape_core::types::StorageUnits;
use tape_sdk::progress::{Progress, Step, UnitKind};

use crate::ui::feed::Feed;

/// Passes each write's steps on under the units that write has in the whole transfer
///
/// A sync writes its files a batch at a time, and every batch numbers its
/// units from zero. The sync plans every track up front and says, ahead of
/// each write, where that write's units sit in the plan.
pub struct Placement {
    feed: Arc<Feed>,
    /// The plan's unit for each unit of the write under way
    units: Mutex<Vec<usize>>,
}

impl Placement {
    /// A placement that reports to `feed`
    pub fn new(feed: Arc<Feed>) -> Self {
        Self { feed, units: Mutex::new(Vec::new()) }
    }

    /// Plan the whole transfer: the network's settings, and the size of every
    /// track it may write, first to last
    pub fn plan(&self, params: NetworkParams, sizes: Vec<StorageUnits>) {
        self.feed.begin(params);
        self.feed.report(Step::Planned { kind: UnitKind::Track, sizes });
    }

    /// Say that the tape already holds a unit of the plan
    pub fn skip(&self, unit: usize) {
        self.feed.report(Step::Skipped { unit });
    }

    /// Say where the units of the next write sit in the plan
    pub fn place(&self, units: Vec<usize>) {
        if let Ok(mut placed) = self.units.lock() {
            *placed = units;
        }
    }

    /// The plan's unit for a unit of the write under way
    fn placed(&self, unit: usize) -> Option<usize> {
        self.units.lock().ok()?.get(unit).copied()
    }
}

impl Progress for Placement {
    fn report(&self, step: Step) {
        let step = match step {
            // the whole transfer was planned once, ahead of its first write
            Step::Planned { .. } => None,
            Step::Skipped { unit } => self.placed(unit).map(|unit| Step::Skipped { unit }),
            Step::Encoding { unit } => self.placed(unit).map(|unit| Step::Encoding { unit }),
            Step::Registering { unit } => self.placed(unit).map(|unit| Step::Registering { unit }),
            Step::Storing { unit, track } => {
                self.placed(unit).map(|unit| Step::Storing { unit, track })
            }
            Step::Fetching { unit, track } => {
                self.placed(unit).map(|unit| Step::Fetching { unit, track })
            }
            // a step of a track goes by its address, which is the same in any plan
            Step::Moved { .. }
            | Step::Stored { .. }
            | Step::Fetched { .. }
            | Step::Retried { .. }
            | Step::Failed { .. }
            | Step::Done { .. } => Some(step),
        };
        if let Some(step) = step {
            self.feed.report(step);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};

    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::thresholds::TrustModel;
    use tape_crypto::address::Address;

    use crate::ui::feed::Signal;

    use super::*;

    const TRACK: Address = Address::new([7; 32]);

    fn tapenet() -> NetworkParams {
        NetworkParams::try_new(TAPENET_PROFILE, TrustModel::Permissionless).expect("tapenet params")
    }

    fn placement() -> (Placement, UnboundedReceiver<Signal>) {
        let (sender, receiver) = unbounded_channel();
        let feed = Arc::new(Feed::new(sender, Instant::now()));
        (Placement::new(feed), receiver)
    }

    fn steps(receiver: &mut UnboundedReceiver<Signal>) -> Vec<Step> {
        let mut steps = Vec::new();
        while let Ok(signal) = receiver.try_recv() {
            if let Signal::Step(cue) = signal {
                steps.push(cue.step);
            }
        }
        steps
    }

    // a batch's second unit is reported as the file it is in the whole sync
    #[test]
    fn places_units() {
        let (placement, mut receiver) = placement();
        placement.place(vec![4, 9]);
        placement.report(Step::Storing { unit: 1, track: TRACK });
        placement.report(Step::Done { track: TRACK });

        let steps = steps(&mut receiver);
        assert!(matches!(steps[0], Step::Storing { unit: 9, track: TRACK }));
        assert!(matches!(steps[1], Step::Done { track: TRACK }));
    }

    // a write's own plan would wipe the sync's, so it stops here
    #[test]
    fn drops_plans() {
        let (placement, mut receiver) = placement();
        placement.plan(tapenet(), vec![StorageUnits::mb(1); 3]);
        placement.report(Step::Planned { kind: UnitKind::Chunk, sizes: vec![StorageUnits::mb(1)] });
        placement.report(Step::Encoding { unit: 5 });

        let steps = steps(&mut receiver);
        assert_eq!(steps.len(), 1);
        assert!(matches!(&steps[0], Step::Planned { kind: UnitKind::Track, sizes } if sizes.len() == 3));
    }
}
