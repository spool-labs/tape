//! Parallel downloader for slice retrieval.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt};
use tape_core::types::SpoolIndex;
use tape_crypto::address::Address;
use tape_peer_http::with_slice_watch;
use tape_protocol::api::{Api, ApiError, GetSliceReq, GetSliceRes};
use tape_retry::{Backoff, RetryConfig, Retryable};
use tokio::sync::Semaphore;
use tokio::time::sleep;
use tracing::debug;

use crate::bootstrap::{Reputation, counts_against_peer};
use crate::error::DownloadError;
use crate::progress::{Progress, SliceReport};

/// Parallel downloader for retrieving slices from storage nodes.
pub struct ParallelDownloader {
    track: Address,
    slice_to_node: HashMap<SpoolIndex, Address>,
    concurrency: usize,
    min_slices: usize,
    exclude_slices: HashSet<SpoolIndex>,
    reputation: Option<Arc<Reputation>>,
    steps: Option<Arc<dyn Progress>>,
}

impl ParallelDownloader {
    /// Create a new downloader with spool-based routing.
    ///
    /// `concurrency` bounds how many slice fetches are in flight at once.
    pub fn new(
        track: Address,
        slice_to_node: HashMap<SpoolIndex, Address>,
        min_slices: usize,
        concurrency: usize,
    ) -> Self {
        Self {
            track,
            slice_to_node,
            concurrency,
            min_slices,
            exclude_slices: HashSet::new(),
            reputation: None,
            steps: None,
        }
    }

    /// Schedule slices by how their owning node has been behaving.
    pub fn with_reputation(mut self, reputation: Arc<Reputation>) -> Self {
        self.reputation = Some(reputation);
        self
    }

    /// Report every slice's fetch to the client's progress, when it has one.
    pub fn with_progress(mut self, progress: Option<Arc<dyn Progress>>) -> Self {
        self.steps = progress;
        self
    }

    /// Slices to fetch, healthy owners first
    ///
    /// Routing is fixed, so order is the only lever: a dead owner should not hold
    /// an in-flight slot while healthy slices wait. Quarantined owners are demoted
    /// rather than dropped, since a read still needs k of the group.
    fn scheduled_slices(&self) -> Vec<(SpoolIndex, Address)> {
        let mut entries: Vec<(SpoolIndex, Address)> = self
            .slice_to_node
            .iter()
            .filter(|(slice_idx, _)| !self.exclude_slices.contains(slice_idx))
            .map(|(&slice_idx, &node)| (slice_idx, node))
            .collect();

        let ranks: HashMap<Address, usize> = match &self.reputation {
            Some(reputation) => {
                let owners: Vec<Address> = entries.iter().map(|(_, node)| *node).collect();
                reputation
                    .order(&owners)
                    .into_iter()
                    .enumerate()
                    .map(|(position, node)| (node, position))
                    .collect()
            }
            None => HashMap::new(),
        };

        // The slice index breaks ties so the order is stable rather than
        // whatever the hash map happens to yield.
        entries.sort_by_key(|(slice_idx, node)| {
            (ranks.get(node).copied().unwrap_or(0), *slice_idx)
        });
        entries
    }

    /// Set slices to exclude from downloads.
    pub fn with_excluded_slices(mut self, exclude: impl IntoIterator<Item = SpoolIndex>) -> Self {
        self.exclude_slices = exclude.into_iter().collect();
        self
    }

    /// Exclude a single slice from downloads.
    pub fn exclude_slice(mut self, slice_idx: SpoolIndex) -> Self {
        self.exclude_slices.insert(slice_idx);
        self
    }

    /// Download at least min_slices (k) valid slices via the Api trait.
    ///
    /// Requests slices in parallel (up to concurrency limit) and returns
    /// as soon as enough are collected.
    pub async fn download_enough_slices<P: Api>(&self, peer_client: &P) -> Result<Vec<(SpoolIndex, Bytes)>, DownloadError> {
        if self.slice_to_node.is_empty() {
            return Err(DownloadError::NoNodesAvailable);
        }

        let mut collected_slices = Vec::with_capacity(self.min_slices);
        let mut futures = FuturesUnordered::new();

        let sem = Arc::new(Semaphore::new(self.concurrency.max(1)));

        for (slice_idx, node) in self.scheduled_slices() {
            let track = self.track;
            let sem = sem.clone();
            let reputation = self.reputation.clone();
            let report = self
                .steps
                .clone()
                .map(|steps| SliceReport::new(steps, track, slice_idx));

            futures.push(async move {
                let _permit = sem.acquire().await.expect("semaphore closed");
                let result = download_slice_with_retry(
                    peer_client,
                    track,
                    node,
                    slice_idx,
                    reputation.as_deref(),
                    report.as_ref(),
                )
                .await;
                if let (Some(report), Ok(_)) = (&report, &result) {
                    report.fetched();
                }
                (slice_idx, result)
            });
        }

        while let Some((slice_idx, result)) = futures.next().await {
            match result {
                Ok(res) => {
                    collected_slices.push((slice_idx, res.data));
                    if collected_slices.len() >= self.min_slices {
                        break;
                    }
                }
                Err(error) => {
                    debug!(
                        slice = %slice_idx,
                        error = %error,
                        "slice fetch failed, continuing with others"
                    );
                }
            }
        }

        if collected_slices.len() < self.min_slices {
            return Err(DownloadError::InsufficientSlices {
                got: collected_slices.len(),
                need: self.min_slices,
            });
        }

        Ok(collected_slices)
    }

    /// Download a specific slice via the Api trait.
    pub async fn download_slice<P: Api>(&self, peer_client: &P, slice_idx: SpoolIndex) -> Result<Bytes, DownloadError> {
        let &node = self.slice_to_node.get(&slice_idx)
            .ok_or(DownloadError::InvalidSliceIndex(slice_idx))?;

        let res = download_slice_with_retry(
            peer_client,
            self.track,
            node,
            slice_idx,
            self.reputation.as_deref(),
            None,
        )
        .await
            .map_err(|e| DownloadError::Node(e.to_string()))?;

        Ok(res.data)
    }
}

async fn download_slice_with_retry<P: Api>(
    peer_client: &P,
    track: Address,
    node: Address,
    slice_idx: SpoolIndex,
    reputation: Option<&Reputation>,
    report: Option<&SliceReport>,
) -> Result<GetSliceRes, ApiError> {
    let req = GetSliceReq {
        track,
        spool: slice_idx,
    };
    let mut backoff = Backoff::new(RetryConfig::ten());

    loop {
        let started = Instant::now();
        let watch = report.map(SliceReport::watch);
        let outcome = with_slice_watch(watch, peer_client.get_slice(node, &req)).await;

        // Scored per attempt, not per ladder, so a failing node is held out sooner.
        if let Some(reputation) = reputation {
            match &outcome {
                Ok(_) => reputation.record_success(node, started.elapsed()),
                Err(error) if counts_against_peer(error) => reputation.record_failure(node),
                Err(_) => {}
            }
        }

        match outcome {
            Ok(res) => return Ok(res),
            Err(error) if !error.is_retryable() => {
                debug!(
                    track = %track,
                    node = %node,
                    slice = %slice_idx,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    error = %error,
                    "slice fetch failed with non-retryable error"
                );
                return Err(error);
            }
            Err(error) => {
                let elapsed_ms = started.elapsed().as_millis() as u64;
                let Some(delay) = backoff.next_delay() else {
                    debug!(
                        track = %track,
                        node = %node,
                        slice = %slice_idx,
                        attempt = backoff.attempt(),
                        elapsed_ms,
                        error = %error,
                        "slice fetch exhausted retries"
                    );
                    return Err(error);
                };

                debug!(
                    track = %track,
                    node = %node,
                    slice = %slice_idx,
                    attempt = backoff.attempt(),
                    delay_ms = delay.as_millis() as u64,
                    elapsed_ms,
                    error = %error,
                    "slice fetch failed, retrying after backoff"
                );

                sleep(delay).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use peer_memory::MemoryApi;
    use tape_protocol::api::{PeerReq, PeerRes};

    use crate::progress::Step;

    use super::*;

    const TEST_CONCURRENCY: usize = 8;
    use tape_crypto::address::Address;

    fn make_slice_map(count: usize) -> HashMap<SpoolIndex, Address> {
        (0..count)
            .map(|i| (SpoolIndex::from(i as u64), Address::new_unique()))
            .collect()
    }

    /// Keeps every step it hears
    #[derive(Default)]
    struct Recorder {
        steps: Mutex<Vec<Step>>,
    }

    impl Progress for Recorder {
        fn report(&self, step: Step) {
            self.steps.lock().expect("recorder lock").push(step);
        }
    }

    // a downloader with a progress reports each slice that arrives whole, for its own track
    #[tokio::test]
    async fn reports_fetches() {
        let api = MemoryApi::new(|_node, request| {
            let PeerReq::GetSlice(_) = request else {
                return PeerRes::GetSlice(Err(ApiError::Other("unexpected call".into())));
            };
            PeerRes::GetSlice(Ok(GetSliceRes { data: Bytes::from_static(b"slice") }))
        });
        let recorder = Arc::new(Recorder::default());
        let progress: Arc<dyn Progress> = recorder.clone();
        let track = Address::new_unique();
        let needed = 3;

        let downloader = ParallelDownloader::new(track, make_slice_map(4), needed, TEST_CONCURRENCY)
            .with_progress(Some(progress));
        let slices = downloader.download_enough_slices(&api).await.expect("enough slices");

        let steps = recorder.steps.lock().expect("recorder lock");
        let is_fetched = |step: &&Step| matches!(step, Step::Fetched { track: fetched, .. } if *fetched == track);
        assert_eq!(slices.len(), needed);
        assert!(steps.iter().filter(is_fetched).count() >= needed);
    }

    #[test]
    fn downloader_creation() {
        let slice_map = make_slice_map(2);
        let min_slices = 10;

        let track = Address::new_unique();
        let downloader = ParallelDownloader::new(track, slice_map, min_slices, TEST_CONCURRENCY);

        assert_eq!(downloader.track, track);
        assert!(downloader.exclude_slices.is_empty());
        assert_eq!(downloader.min_slices, min_slices);
    }

    #[test]
    fn downloader_with_exclusions() {
        let slice_map = make_slice_map(1);
        let min_slices = 6;
        let first = SpoolIndex::from(42);
        let second = SpoolIndex::from(100);

        let downloader = ParallelDownloader::new(
            Address::new_unique(),
            slice_map,
            min_slices,
            TEST_CONCURRENCY,
        )
            .exclude_slice(first)
            .exclude_slice(second);

        assert_eq!(downloader.exclude_slices.len(), 2);
        assert!(downloader.exclude_slices.contains(&first));
        assert!(downloader.exclude_slices.contains(&second));
    }

    #[test]
    fn downloader_with_excluded_slices_iter() {
        let slice_map = make_slice_map(1);
        let min_slices = 10;
        let excludes: Vec<SpoolIndex> = vec![
            SpoolIndex::from(10),
            SpoolIndex::from(20),
            SpoolIndex::from(30),
        ];

        let downloader = ParallelDownloader::new(
            Address::new_unique(),
            slice_map,
            min_slices,
            TEST_CONCURRENCY,
        )
            .with_excluded_slices(excludes);

        assert_eq!(downloader.exclude_slices.len(), 3);
        assert!(downloader.exclude_slices.contains(&SpoolIndex::from(10)));
        assert!(downloader.exclude_slices.contains(&SpoolIndex::from(20)));
        assert!(downloader.exclude_slices.contains(&SpoolIndex::from(30)));
    }
}
