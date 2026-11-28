//! Holds the write path that PutObject and multipart uploads share.

pub mod body;
pub mod chunked;
pub mod headers;
pub mod landing;
pub mod private;
pub mod put;
