//! S3-compatible gateway surface.

pub mod accounting;
pub mod admin;
pub mod authz;
pub mod chunked;
pub mod clock;
pub mod complete;
pub mod conditional;
pub mod error;
pub mod multipart;
pub mod opened_listing;
pub mod opened_read;
pub mod opening_stream;
pub mod resolve;
pub mod response;
pub mod routes;
pub mod sigv4;
pub mod stored_names;
pub mod write;
pub mod xml;
