//! HTTP implementation of the `Api` trait for production node-to-node communication.

mod body;
mod builder;
mod client;
mod gateway;
mod http_util;
mod hybrid;
mod metrics;
mod watch;

pub use builder::HttpApiBuilder;
pub use client::{HttpApi, PeerTransfer, TransferSink, TRANSFER_CEILING, TRANSFER_IDLE};
pub use gateway::GatewayApi;
pub use hybrid::HybridApi;
pub use metrics::ApiMetrics;
pub use watch::{SliceWatch, with_idle_limit, with_slice_watch};
