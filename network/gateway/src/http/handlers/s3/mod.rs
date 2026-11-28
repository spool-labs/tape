//! S3-compatible gateway surface.

pub mod accounting;
pub mod admin;
pub mod authz;
pub mod bucket;
pub mod clock;
pub mod conditional;
pub mod delete;
pub mod error;
pub mod listing;
pub mod multipart;
pub mod read;
pub mod resolve;
pub mod response;
pub mod routes;
pub mod sigv4;
pub mod stored_names;
pub mod upload;
pub mod write;
pub mod write_error;
pub mod xml;
