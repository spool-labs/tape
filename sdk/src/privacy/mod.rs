//! Client-side encryption of private writes, and the reads that open them

mod delete;
pub mod errors;
pub mod etag;
pub mod list;
pub mod object_opener;
pub(crate) mod opening_writer;
mod query;
pub mod range_opener;
pub mod read;
pub mod read_key;
pub(crate) mod seal;
pub mod sealed_object;
pub(crate) mod sealing_reader;
pub mod share;
pub mod size;
#[cfg(test)]
pub(crate) mod testing;
mod write;
