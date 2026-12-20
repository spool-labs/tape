//! `tape deploy` — publish a built static site to a tape.

use std::fs;
use std::path::{Path, PathBuf};

use clap::Args;
use ratatui::text::Text;
use serde::Serialize;
use tape_core::track::types::TrackFlags;

use crate::commands::object::sync::job::run_sync;
use crate::context::Context;
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::style;
use crate::ui::format::format_count;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

/// Browsers read a site through the gateway, so a deploy asks for public tracks
const SITE_FLAGS: u64 = TrackFlags::NONE;

#[derive(Args)]
pub struct DeployArgs {
    /// Root index.html of the built static site.
    pub index_html: PathBuf,

    /// Target tape keypair. Falls back to the active tape set by `tape use`.
    #[arg(long = "tape")]
    pub tape: Option<PathBuf>,

    /// Publish the site below this object-name prefix.
    #[arg(long = "prefix")]
    pub prefix: Option<String>,

    /// Upload every file, even ones that look unchanged.
    #[arg(long)]
    pub force: bool,

    /// Remove remote objects under the prefix that are absent locally. Only
    /// objects of the kind the deploy writes are removed, so a deploy of
    /// public files leaves private objects alone.
    #[arg(long)]
    pub prune: bool,
}

#[derive(Serialize)]
pub struct DeployOutput {
    pub tape_address: String,
    pub subdomain_label: String,
    pub url: String,
    pub uploaded: Vec<String>,
    pub unchanged: usize,
    pub pruned: Vec<String>,
    pub bytes_written: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for DeployOutput {
    fn print_text(&self) {
        println!(
            "Deployed {} files ({} uploaded, {} unchanged)",
            self.uploaded.len() + self.unchanged,
            self.uploaded.len(),
            self.unchanged
        );
        if !self.pruned.is_empty() {
            println!("Pruned {} stale objects", self.pruned.len());
        }
        println!("Tape: {}", self.tape_address);
        println!("URL:  {}", style::id(&self.url));
        if let Some(url) = &self.explorer {
            println!("explorer: {url}");
        }
    }
}

impl Styled for DeployOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let files = self.uploaded.len() + self.unchanged;
        let mut rows = vec![Row::text("url", &self.url), Row::text("tape", &self.tape_address)];
        if !self.pruned.is_empty() {
            rows.push(Row::text("pruned", &format_count(self.pruned.len())));
        }
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }
        let receipt = Receipt {
            headline: "site published".to_string(),
            facts: vec![
                format!("{} files", format_count(files)),
                format!("{} uploaded", format_count(self.uploaded.len())),
            ],
            rows,
        };
        receipt.to_text(theme)
    }
}

pub async fn run(ctx: &Context, args: DeployArgs) -> Result<DeployOutput> {
    let root = validate_site(&args.index_html)?;
    validate_prefix(args.prefix.as_deref())?;
    // a deploy takes no --public, so a private tape makes its files private like any other write there
    let is_public = false;
    let output = run_sync(
        ctx,
        &root,
        args.prefix,
        args.force,
        args.prune,
        args.tape.as_deref(),
        SITE_FLAGS,
        is_public,
    )
    .await?;

    Ok(DeployOutput {
        tape_address: output.bucket_address,
        subdomain_label: output.subdomain_label,
        url: output.url,
        uploaded: output.uploaded,
        unchanged: output.skipped,
        pruned: output.pruned,
        bytes_written: output.bytes_written,
        explorer: output.explorer,
    })
}

fn validate_prefix(prefix: Option<&str>) -> Result<()> {
    let Some(prefix) = prefix else {
        return Ok(());
    };
    let prefix = prefix.trim_matches('/');
    if prefix.is_empty() {
        return Ok(());
    }
    if prefix
        .split('/')
        .any(|segment| segment.is_empty() || segment.starts_with('.'))
    {
        return Err(Error::Invalid(
            "deploy prefix cannot contain empty or dot-prefixed path segments".into(),
        ));
    }
    Ok(())
}

/// Validate the complete local tree before any network request or write.
/// Hidden entries are deliberately ignored, while every visible symlink and
/// non-regular file is rejected. In particular, this makes `.well-known`
/// impossible to publish through `tape deploy`.
fn validate_site(index_html: &Path) -> Result<PathBuf> {
    if index_html.file_name().and_then(|name| name.to_str()) != Some("index.html") {
        return Err(Error::Invalid(
            "deploy entry point must be a file named index.html".into(),
        ));
    }

    let metadata = fs::symlink_metadata(index_html).map_err(|source| Error::Io {
        path: index_html.display().to_string(),
        source,
    })?;
    if !metadata.file_type().is_file() {
        return Err(Error::Invalid(format!(
            "deploy entry point is not a regular file: {}",
            index_html.display()
        )));
    }

    let root = index_html
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    validate_tree(&root)?;
    Ok(root)
}

fn validate_tree(root: &Path) -> Result<()> {
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        let entries = fs::read_dir(&directory).map_err(|source| Error::Io {
            path: directory.display().to_string(),
            source,
        })?;
        for entry in entries {
            let entry = entry.map_err(|source| Error::Io {
                path: directory.display().to_string(),
                source,
            })?;
            if entry.file_name().to_string_lossy().starts_with('.') {
                continue;
            }

            let path = entry.path();
            let file_type = entry.file_type().map_err(|source| Error::Io {
                path: path.display().to_string(),
                source,
            })?;
            if file_type.is_symlink() {
                return Err(Error::Invalid(format!(
                    "site contains a symlink, which deploy does not follow: {}",
                    path.display()
                )));
            }
            if file_type.is_dir() {
                pending.push(path);
            } else if file_type.is_file() {
                fs::File::open(&path).map_err(|source| Error::Io {
                    path: path.display().to_string(),
                    source,
                })?;
            } else {
                return Err(Error::Invalid(format!(
                    "site contains a non-regular file: {}",
                    path.display()
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    fn temp_site(label: &str) -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "tape-deploy-{label}-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir_all(&root).expect("create site root");
        root
    }

    // a deploy asks for public tracks with no flag
    #[test]
    fn public_site() {
        assert!(!TrackFlags::is_private(SITE_FLAGS));
    }

    // Validates a regular index.html and nested asset files.
    #[test]
    fn validates_index_and_assets() {
        let root = temp_site("valid");
        fs::create_dir_all(root.join("assets")).unwrap();
        fs::write(root.join("index.html"), b"index").unwrap();
        fs::write(root.join("assets/app.js"), b"js").unwrap();

        assert_eq!(validate_site(&root.join("index.html")).unwrap(), root);
        fs::remove_dir_all(&root).unwrap();
    }

    // Site entry point must be named index.html.
    #[test]
    fn requires_index_html_entry() {
        let root = temp_site("name");
        fs::write(root.join("home.html"), b"home").unwrap();

        let error = validate_site(&root.join("home.html")).unwrap_err();
        assert!(error.to_string().contains("named index.html"));
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn rejects_hidden_and_traversal_prefixes() {
        assert!(validate_prefix(None).is_ok());
        assert!(validate_prefix(Some("preview/v2")).is_ok());
        assert!(validate_prefix(Some("/.well-known/")).is_err());
        assert!(validate_prefix(Some("preview/../live")).is_err());
        assert!(validate_prefix(Some("preview//live")).is_err());
    }

    // Rejects visible symlinks while ignoring hidden directories.
    #[cfg(unix)]
    #[test]
    fn rejects_visible_symlinks() {
        use std::os::unix::fs::symlink;

        let root = temp_site("links");
        fs::write(root.join("index.html"), b"index").unwrap();
        fs::create_dir_all(root.join(".well-known")).unwrap();
        symlink("/tmp", root.join(".well-known/escape")).unwrap();
        assert!(validate_site(&root.join("index.html")).is_ok());

        symlink("index.html", root.join("visible-link.html")).unwrap();
        let error = validate_site(&root.join("index.html")).unwrap_err();
        assert!(error.to_string().contains("symlink"));
        fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlink_entry() {
        use std::os::unix::fs::symlink;

        let root = temp_site("index-link");
        fs::write(root.join("real.html"), b"index").unwrap();
        symlink("real.html", root.join("index.html")).unwrap();

        let error = validate_site(&root.join("index.html")).unwrap_err();
        assert!(error.to_string().contains("not a regular file"));
        fs::remove_dir_all(&root).unwrap();
    }
}
