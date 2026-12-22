//! Mark a tape keypair as the current default so subsequent commands do not
//! need `--tape`. Persists in `cli-config.yaml`.

use std::path::{Path, PathBuf};

use ratatui::text::Text;
use serde::Serialize;

use crate::cassette;
use crate::config;
use crate::context::Context;
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Serialize)]
pub struct UseOutput {
    pub active_tape: PathBuf,
    pub tape_address: String,
}

impl CliOutput for UseOutput {
    fn print_text(&self) {
        println!("active tape: {}", self.active_tape.display());
        println!("address:     {}", self.tape_address);
    }
}

impl Styled for UseOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let receipt = Receipt {
            headline: "tape in use".to_string(),
            facts: Vec::new(),
            rows: vec![
                Row::text("address", &self.tape_address),
                Row::text("keypair", &self.active_tape.display().to_string()),
            ],
        };
        receipt.to_text(theme)
    }
}

pub fn run(ctx: &mut Context, target: &str) -> Result<UseOutput> {
    let resolved = resolve_cassette_path(target, &config::cassettes_dir())?;
    // Validate it is a real keypair before persisting so errors surface immediately.
    let key = cassette::load(&resolved)?;

    ctx.active_cassette = Some(resolved.clone());
    ctx.config.active_cassette = Some(resolved.clone());
    ctx.save_config()?;

    Ok(UseOutput {
        active_tape: resolved,
        tape_address: key.address().to_string(),
    })
}

/// Resolve a file path, saved tape address, or unique address prefix in the cassettes directory.
fn resolve_cassette_path(target: &str, cassettes_dir: &Path) -> Result<PathBuf> {
    if target.is_empty() {
        return Err(Error::Invalid("tape path or address must not be empty".into()));
    }

    let expanded = config::expand(Path::new(target));
    if expanded.exists() {
        return Ok(expanded);
    }

    // Explicit path with separators does not fall back to cassette address lookup.
    if target.contains('/') || target.contains(std::path::MAIN_SEPARATOR) {
        return Err(Error::Invalid(format!(
            "tape keypair file not found: {}",
            expanded.display()
        )));
    }

    let exact = cassettes_dir.join(format!("{target}.json"));
    if exact.is_file() {
        return Ok(exact);
    }

    let mut matches: Vec<(String, PathBuf)> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(cassettes_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() || path.extension().and_then(|ext| ext.to_str()) != Some("json") {
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            if stem.starts_with(target) {
                matches.push((stem.to_string(), path));
            }
        }
    }
    matches.sort_by(|a, b| a.0.cmp(&b.0));

    match matches.len() {
        1 => Ok(matches.into_iter().next().expect("single match").1),
        0 => Err(Error::Invalid(format!(
            "no tape keypair found for '{target}' (checked path and {}); run `tape list` to see saved tapes",
            cassettes_dir.display()
        ))),
        _ => {
            let names: Vec<&str> = matches.iter().map(|(stem, _)| stem.as_str()).collect();
            Err(Error::Invalid(format!(
                "ambiguous tape prefix '{target}' matches multiple cassettes: {}",
                names.join(", ")
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    static NEXT_ID: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(label: &str) -> PathBuf {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "tape-use-resolve-{label}-{}-{id}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    // existing file paths resolve directly without consulting the cassettes directory
    #[test]
    fn resolves_file_path() {
        let root = temp_dir("file");
        let cassettes = root.join("cassettes");
        fs::create_dir_all(&cassettes).expect("create cassettes");
        let file = root.join("custom.tape.json");
        fs::write(&file, b"[]").expect("write file");

        let resolved =
            resolve_cassette_path(file.to_str().unwrap(), &cassettes).expect("resolve file");
        assert_eq!(resolved, file);

        fs::remove_dir_all(&root).expect("clean");
    }

    // exact address and unique prefix match saved cassettes, while ambiguous and missing fail cleanly
    #[test]
    fn resolves_address_and_prefixes() {
        let root = temp_dir("cassettes");
        let cassettes = root.join("cassettes");
        fs::create_dir_all(&cassettes).expect("create cassettes");

        let a1 = cassettes.join("AbCd111111.json");
        let a2 = cassettes.join("AbCd222222.json");
        let b1 = cassettes.join("XyZw999999.json");
        fs::write(&a1, b"[]").expect("write a1");
        fs::write(&a2, b"[]").expect("write a2");
        fs::write(&b1, b"[]").expect("write b1");
        fs::write(cassettes.join("XyZw999999.txt"), b"ignore").expect("write non-json");

        // Exact address match
        assert_eq!(
            resolve_cassette_path("AbCd111111", &cassettes).expect("exact"),
            a1
        );

        // Unique prefix match
        assert_eq!(
            resolve_cassette_path("AbCd2", &cassettes).expect("unique prefix a2"),
            a2
        );
        assert_eq!(
            resolve_cassette_path("XyZ", &cassettes).expect("unique prefix b1"),
            b1
        );

        // Ambiguous prefix fails with candidate list
        let err = resolve_cassette_path("AbCd", &cassettes).expect_err("ambiguous prefix");
        let msg = err.to_string();
        assert!(msg.contains("ambiguous"), "{msg}");
        assert!(msg.contains("AbCd111111"), "{msg}");
        assert!(msg.contains("AbCd222222"), "{msg}");

        // Missing cassette and missing file path both fail clearly
        let missing = resolve_cassette_path("NoSuchTape", &cassettes).expect_err("missing");
        assert!(missing.to_string().contains("no tape keypair found"), "{missing}");

        let missing_path =
            resolve_cassette_path("/no/such/tape.json", &cassettes).expect_err("missing path");
        assert!(
            missing_path.to_string().contains("not found"),
            "{missing_path}"
        );

        fs::remove_dir_all(&root).expect("clean");
    }
}
