//! Log lines kept out of the live region
//!
//! A line written to stderr while a region is up lands inside it and breaks the
//! next frame. While a region holds the logs they collect here, and the region
//! prints them above itself between frames.

use std::io::{self, stderr, Write};
use std::sync::{Arc, Mutex};

use tracing_subscriber::fmt::MakeWriter;

/// Where the CLI's log lines go: stderr, or a live region's hold
#[derive(Clone, Default)]
pub struct Logs {
    /// The lines waiting for a region to print them, while one is up
    held: Arc<Mutex<Option<Vec<u8>>>>,
}

impl Logs {
    /// Start keeping log lines for a live region
    pub fn hold(&self) {
        if let Ok(mut held) = self.held.lock() {
            held.get_or_insert_with(Vec::new);
        }
    }

    /// Take the lines kept since the last call
    pub fn take(&self) -> Vec<u8> {
        match self.held.lock() {
            Ok(mut held) => held.as_mut().map(std::mem::take).unwrap_or_default(),
            Err(_) => Vec::new(),
        }
    }

    /// Stop keeping log lines, and write the ones still kept to stderr
    pub fn release(&self) -> io::Result<()> {
        let kept = match self.held.lock() {
            Ok(mut held) => held.take().unwrap_or_default(),
            Err(_) => Vec::new(),
        };
        stderr().write_all(&kept)
    }
}

impl Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if let Ok(mut held) = self.held.lock() {
            if let Some(kept) = held.as_mut() {
                kept.extend_from_slice(bytes);
                return Ok(bytes.len());
            }
        }
        stderr().write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        stderr().flush()
    }
}

impl<'writer> MakeWriter<'writer> for Logs {
    type Writer = Logs;

    fn make_writer(&'writer self) -> Self::Writer {
        self.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // lines written while a region holds the logs are kept, then handed over once
    #[test]
    fn held_lines() {
        let logs = Logs::default();
        logs.hold();

        logs.clone().write_all(b"warn: slow owner\n").expect("write");

        assert_eq!(logs.take(), b"warn: slow owner\n");
        assert!(logs.take().is_empty());
    }

    // releasing stops the hold, so nothing more is kept
    #[test]
    fn released() {
        let logs = Logs::default();
        logs.hold();

        logs.release().expect("release");

        assert!(logs.held.lock().expect("hold lock").is_none());
    }
}
