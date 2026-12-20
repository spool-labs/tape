//! Walks a directory and pairs every file with its object name, the entry point last

use std::path::{Path, PathBuf};

use crate::error::{Error, Result};

/// Walk the directory and pair every file with its object name (the prefix
/// plus the slash-joined relative path) and size. Dot-files and
/// dot-directories are left out, so editor and OS droppings never get
/// published, and symlinks are left out so only bytes under the root are.
pub struct SyncFile {
    pub name: String,
    pub path: PathBuf,
    pub size: u64,
    pub mtime_ns: u64,
}

pub fn collect_directory_files(directory: &Path, prefix: &str) -> Result<Vec<SyncFile>> {
    let mut files = Vec::new();
    let mut pending = vec![directory.to_path_buf()];

    while let Some(current) = pending.pop() {
        let entries = std::fs::read_dir(&current).map_err(|source| Error::Io {
            path: current.display().to_string(),
            source,
        })?;
        for entry in entries {
            let entry = entry.map_err(|source| Error::Io {
                path: current.display().to_string(),
                source,
            })?;
            let entry_path = entry.path();
            if entry.file_name().to_string_lossy().starts_with('.') {
                continue;
            }
            // `file_type` reads the link itself, `metadata` reads through it.
            // Links are skipped: a target can sit outside the root, and one
            // pointing back into an ancestor never ends.
            let entry_type = entry.file_type().map_err(|source| Error::Io {
                path: entry_path.display().to_string(),
                source,
            })?;
            if entry_type.is_symlink() {
                continue;
            }
            if entry_type.is_dir() {
                pending.push(entry_path);
                continue;
            }
            if !entry_type.is_file() {
                continue;
            }
            let entry_metadata = entry.metadata().map_err(|source| Error::Io {
                path: entry_path.display().to_string(),
                source,
            })?;

            let relative = entry_path
                .strip_prefix(directory)
                .map_err(|error| Error::Invalid(format!("path outside sync root: {error}")))?;
            let segments: Vec<String> = relative
                .components()
                .map(|segment| segment.as_os_str().to_string_lossy().into_owned())
                .collect();
            // An unreadable mtime disables caching for the file, nothing else.
            let mtime_ns = entry_metadata
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0);
            files.push(SyncFile {
                name: format!("{prefix}{}", segments.join("/")),
                path: entry_path,
                size: entry_metadata.len(),
                mtime_ns,
            });
        }
    }

    files.sort_by(|a, b| {
        let a_is_entrypoint = is_entrypoint(&a.name, prefix);
        let b_is_entrypoint = is_entrypoint(&b.name, prefix);
        a_is_entrypoint
            .cmp(&b_is_entrypoint)
            .then_with(|| a.name.cmp(&b.name))
    });
    Ok(files)
}

pub fn is_entrypoint(name: &str, prefix: &str) -> bool {
    name == format!("{prefix}index.html")
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    // the walk names files by relative path, skips dot entries, and sorts
    #[test]
    fn directory_walk() {
        let root = std::env::temp_dir().join(format!("tape-sync-test-{}", std::process::id()));
        fs::create_dir_all(root.join("assets")).expect("create test tree");
        fs::write(root.join("index.html"), b"index").expect("write index");
        fs::write(root.join("assets/app.css"), b"css").expect("write css");
        fs::write(root.join("style.css"), b"css").expect("write root css");
        fs::write(root.join(".hidden"), b"skip").expect("write dot file");
        fs::create_dir_all(root.join(".well-known")).expect("create hidden tree");
        fs::write(root.join(".well-known/domain"), b"never publish").expect("write hidden file");

        let files = collect_directory_files(&root, "site/").expect("walk directory");
        let names: Vec<&str> = files.iter().map(|file| file.name.as_str()).collect();

        assert_eq!(
            names,
            vec!["site/assets/app.css", "site/style.css", "site/index.html"]
        );
        assert!(!is_entrypoint("site/style.css", "site/"));
        assert!(is_entrypoint("site/index.html", "site/"));
        fs::remove_dir_all(&root).expect("clean test tree");
    }

    // a symlink is never published, outward or back at an ancestor
    #[cfg(unix)]
    #[test]
    fn skips_symlinks() {
        let base = std::env::temp_dir().join(format!("tape-sync-link-{}", std::process::id()));
        let root = base.join("root");
        fs::create_dir_all(&root).expect("create test tree");
        fs::write(base.join("secret"), b"secret").expect("write outside file");
        fs::write(root.join("index.html"), b"index").expect("write index");
        std::os::unix::fs::symlink(base.join("secret"), root.join("notes.txt"))
            .expect("link outside file");
        std::os::unix::fs::symlink(&root, root.join("loop")).expect("link ancestor");

        let files = collect_directory_files(&root, "").expect("walk directory");
        let names: Vec<&str> = files.iter().map(|file| file.name.as_str()).collect();

        assert_eq!(names, vec!["index.html"]);
        fs::remove_dir_all(&base).expect("clean test tree");
    }
}
