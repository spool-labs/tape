//! Declares the `tape object` subcommands with their flags, joins their outputs and dispatches each one

use std::path::PathBuf;

use clap::Subcommand;
use ratatui::text::Text;
use serde::Serialize;

use tape_sdk::config::WriteOptions;

use crate::context::Context;
use crate::error::Result;
use crate::output::CliOutput;
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;
use super::get::{run_get, GetOutput};
use super::head::{run_head, HeadOutput};
use super::list::{run_list, ListObjectsOutput};
use super::put::{run_put, PutOutput};
use super::put_many::{run_put_many, PutManyOutput};
use super::remove::{run_remove, RemoveOutput};
use super::sync::job::{run_sync, SyncOutput};
use super::upload::track_flags;

#[derive(Subcommand)]
pub enum ObjectCommand {
    /// Write a named object into a tape bucket.
    Put {
        /// Object name inside the bucket. With no file, message or stdin
        /// this is the file to upload, and the object takes the file's name.
        name: String,

        /// File to upload.
        file: Option<PathBuf>,

        /// Inline message to upload instead of a file.
        #[arg(short = 'm', long = "message")]
        message: Option<String>,

        /// Read bytes from stdin instead of a file.
        #[arg(long)]
        stdin: bool,

        /// Override the inferred MIME content type.
        #[arg(long = "content-type")]
        content_type: Option<String>,

        /// Target tape keypair. Falls back to the active tape set by `tape use`.
        #[arg(long = "tape")]
        tape: Option<PathBuf>,

        /// In-flight slice uploads per track write.
        #[arg(long = "slice-concurrency", default_value_t = WriteOptions::default().slice_concurrency)]
        slice_concurrency: usize,

        /// Pin the stream chunks uploading at once. Left out, the put starts at
        /// one and widens while the link moves more.
        #[arg(long = "store-depth")]
        store_depth: Option<usize>,

        /// Make the object public, so anyone can read it. Without this flag the object is private: the file and its name are encrypted on this machine before they leave, and nodes serve it only to the owner, delegate, or readers with an on-chain share.
        #[arg(long = "public")]
        is_public: bool,

        /// Register the object immutable, so it can never be deleted.
        #[arg(long = "immutable")]
        is_immutable: bool,

        /// Look for a streamed file's chunks on the tape first and reuse the ones found. A private file that fits one track resumes too.
        #[arg(long = "resume")]
        resume: bool,
    },

    /// Write many named objects in one session.
    ///
    /// Reads one object per stdin line, formatted name<TAB>file or
    /// name<TAB>file<TAB>content-type, and streams one JSON result line per
    /// object to stdout as each put completes. Network state bootstrap is paid
    /// once for the whole run.
    PutMany {
        /// Target tape keypair. Falls back to the active tape set by `tape use`.
        #[arg(long = "tape")]
        tape: Option<PathBuf>,

        /// In-flight slice uploads per track write.
        #[arg(long = "slice-concurrency", default_value_t = WriteOptions::default().slice_concurrency)]
        slice_concurrency: usize,

        /// Pin the stream chunks uploading at once. Left out, the put starts at
        /// one and widens while the link moves more.
        #[arg(long = "store-depth")]
        store_depth: Option<usize>,

        /// Make every object public, so anyone can read it. Without this flag every object is private: each file and its name are encrypted on this machine before they leave.
        #[arg(long = "public")]
        is_public: bool,
    },

    /// Download a named object from a tape bucket.
    Get {
        /// Object name inside the bucket.
        name: String,

        /// Destination file. Default: the object's filename. Pass `-` for stdout.
        file: Option<PathBuf>,

        /// Replace the destination file if it already exists.
        #[arg(long)]
        overwrite: bool,

        /// Read from this bucket address instead of the active tape.
        #[arg(long = "bucket")]
        bucket: Option<String>,

        /// Local tape keypair file, or remote tape address (base58). Falls back to the active tape.
        #[arg(long = "tape")]
        tape: Option<PathBuf>,
    },

    /// Fetch named object metadata without downloading bytes.
    Head {
        /// Object name inside the bucket.
        name: String,

        /// Read from this bucket address instead of the active tape.
        #[arg(long = "bucket")]
        bucket: Option<String>,

        /// Local tape keypair file, or remote tape address (base58). Falls back to the active tape.
        #[arg(long = "tape")]
        tape: Option<PathBuf>,
    },

    /// List the objects and folders under a prefix in a tape bucket.
    ///
    /// A listing shows the objects directly under the prefix, and everything
    /// below the next `/` as one folder line.
    ///
    /// With --recursive it shows every object under the prefix, and no
    /// folder lines.
    Ls {
        /// Prefix to list. For a reader on a remote tape, omitting this lists all shared scopes.
        prefix: Option<String>,

        /// List every object under the prefix, with no folder lines.
        #[arg(long = "recursive")]
        is_recursive: bool,

        /// Maximum number of rows to return.
        #[arg(long = "limit")]
        limit: Option<u32>,

        /// Hex cursor returned by a previous list call.
        #[arg(long = "cursor")]
        cursor: Option<String>,

        /// Read from this bucket address instead of the active tape.
        #[arg(long = "bucket")]
        bucket: Option<String>,

        /// Local tape keypair file, or remote tape address (base58). Falls back to the active tape.
        #[arg(long = "tape")]
        tape: Option<PathBuf>,
    },

    /// Remove a named object from a tape bucket.
    Rm {
        /// Object name inside the bucket.
        name: String,

        /// Target tape keypair. Falls back to the active tape set by `tape use`.
        #[arg(long = "tape")]
        tape: Option<PathBuf>,
    },

    /// Upload a directory as named objects, skipping unchanged files.
    Sync {
        /// Directory to upload.
        directory: PathBuf,

        /// Name prefix the directory syncs under.
        #[arg(long = "prefix")]
        prefix: Option<String>,

        /// Upload every file, even ones that look unchanged.
        #[arg(long)]
        force: bool,

        /// Target tape keypair. Falls back to the active tape set by `tape use`.
        #[arg(long = "tape")]
        tape: Option<PathBuf>,

        /// Make every uploaded object public, so anyone can read it. Without this flag every object is private: each file and its name are encrypted on this machine before they leave.
        #[arg(long = "public")]
        is_public: bool,

        /// Register every uploaded object immutable, so it can never be deleted.
        #[arg(long = "immutable")]
        is_immutable: bool,
    },
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum ObjectOutput {
    Put(PutOutput),
    PutMany(PutManyOutput),
    Get(GetOutput),
    Head(HeadOutput),
    List(ListObjectsOutput),
    Remove(RemoveOutput),
    Sync(SyncOutput),
}

impl CliOutput for ObjectOutput {
    fn print_text(&self) {
        match self {
            Self::Put(output) => output.print_text(),
            Self::PutMany(output) => output.print_text(),
            Self::Get(output) => output.print_text(),
            Self::Head(output) => output.print_text(),
            Self::List(output) => output.print_text(),
            Self::Remove(output) => output.print_text(),
            Self::Sync(output) => output.print_text(),
        }
    }
}

impl Styled for ObjectOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        match self {
            Self::Put(output) => output.styled(theme),
            Self::PutMany(output) => output.styled(theme),
            Self::Get(output) => output.styled(theme),
            Self::Head(output) => output.styled(theme),
            Self::List(output) => output.styled(theme),
            Self::Remove(output) => output.styled(theme),
            Self::Sync(output) => output.styled(theme),
        }
    }
}

/// Run one object command.
///
/// Each arm's future goes on the heap. A debug build keeps a stack slot for
/// every arm at once, and these futures are large.
pub async fn run(ctx: &Context, action: ObjectCommand) -> Result<ObjectOutput> {
    match action {
        ObjectCommand::Put {
            name,
            file,
            message,
            stdin,
            content_type,
            tape,
            slice_concurrency,
            store_depth,
            is_public,
            is_immutable,
            resume,
        } => Box::pin(run_put(
            ctx,
            name,
            file.as_deref(),
            message.as_deref(),
            stdin,
            content_type.as_deref(),
            tape.as_deref(),
            WriteOptions {
                slice_concurrency,
                store_depth,
                flags: track_flags(is_public, is_immutable),
                resume,
                ..WriteOptions::default()
            },
            is_public,
        ))
        .await
        .map(ObjectOutput::Put),
        ObjectCommand::PutMany {
            tape,
            slice_concurrency,
            store_depth,
            is_public,
        } => {
            let tape = tape.as_deref();
            let work = run_put_many(ctx, tape, slice_concurrency, store_depth, is_public);
            Box::pin(work).await.map(ObjectOutput::PutMany)
        }
        ObjectCommand::Get {
            name,
            file,
            overwrite,
            bucket,
            tape,
        } => {
            Box::pin(run_get(
                ctx,
                name,
                file.as_deref(),
                overwrite,
                bucket.as_deref(),
                tape.as_deref(),
            ))
            .await
            .map(ObjectOutput::Get)
        }
        ObjectCommand::Head { name, bucket, tape } => {
            let work = run_head(ctx, name, bucket.as_deref(), tape.as_deref());
            Box::pin(work).await.map(ObjectOutput::Head)
        }
        ObjectCommand::Ls {
            prefix,
            is_recursive,
            limit,
            cursor,
            bucket,
            tape,
        } => {
            Box::pin(run_list(
                ctx,
                prefix,
                is_recursive,
                limit,
                cursor,
                bucket.as_deref(),
                tape.as_deref(),
            ))
            .await
            .map(ObjectOutput::List)
        }
        ObjectCommand::Rm { name, tape } => Box::pin(run_remove(ctx, name, tape.as_deref()))
            .await
            .map(ObjectOutput::Remove),
        ObjectCommand::Sync {
            directory,
            prefix,
            force,
            tape,
            is_public,
            is_immutable,
        } => {
            let flags = track_flags(is_public, is_immutable);
            let tape = tape.as_deref();
            let work = run_sync(ctx, &directory, prefix, force, false, tape, flags, is_public);
            Box::pin(work).await.map(ObjectOutput::Sync)
        }
    }
}
