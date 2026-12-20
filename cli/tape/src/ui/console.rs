//! How one run of `tape` talks to its terminal: shared `Console` plus transfer deck & tracing

use std::env;
use std::fs::File;
use std::io::{self, stderr, BufWriter};
use std::ops::Deref;
use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::mpsc::unbounded_channel;
use tokio::time::Instant;

use tape_cli_common::ui::console::Console as CommonConsole;
use tape_core::types::StorageUnits;

use crate::ui::feed::Feed;
use crate::ui::screen::{Screen, ScreenParts};
use crate::ui::surface::Surface;
use crate::ui::theme::Theme;

/// Set to a path, this writes every step of a transfer there, one JSON line each
const TRACE_VARIABLE: &str = "TAPE_TRACE_STEPS";

/// The two halves of a transfer's view, and whether the SDK should report to it
pub struct Transfer {
    /// The command tells this how the transfer begins and ends, and the SDK its steps
    pub feed: Arc<Feed>,
    /// This follows the feed until the transfer ends
    pub screen: Screen,
    /// True when anything draws or traces the steps, so the SDK should report them
    pub is_watched: bool,
}

/// The `tape` CLI's terminal for one run: delegates generic console operations
/// to [`tape_cli_common::ui::console::Console`] and adds transfer view/tracing support.
#[derive(Clone)]
pub struct Console {
    inner: CommonConsole,
    trace: Option<PathBuf>,
}

impl Deref for Console {
    type Target = CommonConsole;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl Console {
    /// Read how this run should talk to its terminal
    ///
    /// `is_plain` is the command line asking for plain output. The
    /// environment can ask too, and a stream that is no terminal is always plain.
    pub fn detect(is_plain: bool) -> Self {
        Self {
            inner: CommonConsole::detect(is_plain),
            trace: env::var_os(TRACE_VARIABLE).map(PathBuf::from),
        }
    }

    /// This console with its live views off, for a config file that asks for plain output
    pub fn plain(mut self) -> Self {
        self.inner = self.inner.plain();
        self
    }

    /// Open the view of one transfer. A read learns its size only once it is under way.
    pub fn transfer(&self, title: &str, size: Option<StorageUnits>) -> io::Result<Transfer> {
        let trace = match &self.trace {
            Some(path) => Some(BufWriter::new(File::create(path)?)),
            None => None,
        };
        let is_watched = self.inner.is_live() || trace.is_some();
        let parts = ScreenParts {
            title: title.to_string(),
            size,
            theme: Theme::new(self.inner.depth()),
            surface: self.inner.is_live().then(|| Surface::new(stderr())),
            logs: self.inner.logs(),
            trace,
        };

        let started = Instant::now();
        let (sender, receiver) = unbounded_channel();
        let feed = Arc::new(Feed::new(sender, started.into_std()));
        Ok(Transfer { feed, screen: Screen::new(receiver, started, parts), is_watched })
    }
}
