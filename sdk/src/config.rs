//! Client-level knobs for the read and write paths.

use tape_core::erasure::MAX_GROUP_SIZE;
use tape_core::track::types::TrackFlags;
use tape_protocol::api::ReadAuth;

/// Peers asked at once before a metadata query widens.
pub const DEFAULT_QUERY_FAN_OUT: usize = 3;

/// Default cap on upload retry attempts (1 initial + 7 retries: ~1–2 min exponential backoff).
const DEFAULT_MAX_UPLOAD_RETRIES: usize = 7;

/// Read pacing knobs and optional signed read authorization; defaults are the tuned fast path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadOptions {
    /// In-flight slice downloads per track read. Anything above `k` is a hedge
    /// against a slow node; below `k` splits one wave into several. Unset
    /// reads k + 1 at once, with k from the network's profile.
    pub slice_concurrency: Option<usize>,

    /// Peers a metadata query asks before widening. Tooling that wants the old
    /// full race can raise this past the committee size.
    pub query_fan_out: usize,

    /// Short-lived signed read authorization (`Authorization: Tapedrive <base64(ReadAuth)>`)
    /// presented on private track and slice fetches. Overrides auto-signing from the client's
    /// `identity`.
    pub read_auth: Option<ReadAuth>,
}

/// Write pacing knobs; defaults are the tuned fast path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteOptions {
    /// In-flight slice uploads per track write. A track has at most
    /// `MAX_GROUP_SIZE` slices, so the default sends all n at once on every
    /// network.
    pub slice_concurrency: usize,
    /// Pins the stream chunks uploading at once. Unset, a stream starts at
    /// one and widens while the link moves more, within the memory available.
    pub store_depth: Option<usize>,
    /// Every track this client writes is registered with these flags.
    pub flags: u64,
    /// Stream writes and the one-call write list the tape first, and finish or
    /// reuse the tracks that hold their content. Off by default: a write appends.
    pub resume: bool,
    /// Maximum upload retries after a retryable slice-upload failure.
    /// Defaults to `Some(7)` (~1–2 minutes of exponential backoff); `None`
    /// retries without bound.
    pub max_upload_retries: Option<usize>,
}

impl Default for ReadOptions {
    fn default() -> Self {
        Self {
            slice_concurrency: None,
            query_fan_out: DEFAULT_QUERY_FAN_OUT,
            read_auth: None,
        }
    }
}

impl Default for WriteOptions {
    fn default() -> Self {
        Self {
            slice_concurrency: MAX_GROUP_SIZE,
            store_depth: None,
            flags: TrackFlags::NONE,
            resume: false,
            max_upload_retries: Some(DEFAULT_MAX_UPLOAD_RETRIES),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_defaults() {
        let options = ReadOptions::default();
        assert!(options.slice_concurrency.is_none());
        assert_eq!(options.query_fan_out, DEFAULT_QUERY_FAN_OUT);
        assert!(options.read_auth.is_none());
    }

    #[test]
    fn write_defaults() {
        let options = WriteOptions::default();
        assert_eq!(options.slice_concurrency, MAX_GROUP_SIZE);
        assert_eq!(options.store_depth, None);
        assert_eq!(options.flags, TrackFlags::NONE);
        assert!(!options.resume);
        assert_eq!(options.max_upload_retries, Some(DEFAULT_MAX_UPLOAD_RETRIES));
    }
}
