//! Shared file-output plumbing for commands that write fetched bytes to disk.

use std::path::Path;

use tokio::fs::{try_exists, File};
use tokio::io::AsyncWriteExt;

use crate::error::{Error, Result};

/// Refuse to clobber an existing file unless overwrite was requested.
pub async fn create_output_guard(path: &Path, overwrite: bool) -> Result<()> {
    if !overwrite && try_exists(path).await.map_err(|source| Error::Io {
        path: path.display().to_string(),
        source,
    })? {
        return Err(Error::Invalid(format!(
            "{} already exists; pass --overwrite to replace it",
            path.display()
        )));
    }
    Ok(())
}

/// Create the file and write the bytes through, honoring the overwrite guard.
pub async fn write_bytes_to_file(bytes: &[u8], path: &Path, overwrite: bool) -> Result<u64> {
    create_output_guard(path, overwrite).await?;
    let io_error = |source| Error::Io {
        path: path.display().to_string(),
        source,
    };
    let mut file = File::create(path).await.map_err(io_error)?;
    file.write_all(bytes).await.map_err(io_error)?;
    file.flush().await.map_err(io_error)?;
    Ok(bytes.len() as u64)
}
