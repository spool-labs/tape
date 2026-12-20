use rlimit::{Resource, getrlimit, increase_nofile_limit, setrlimit};

const MIN_FDS: u64 = 65536;

pub fn check_fd_limit() {
    let (soft, hard) = getrlimit(Resource::NOFILE).unwrap_or((0, 0));
    if soft < MIN_FDS {
        eprintln!("warning: open file limit is {soft} (hard: {hard}), recommend at least {MIN_FDS}");
        eprintln!("  run: ulimit -n {MIN_FDS}");

        if hard >= MIN_FDS {
            setrlimit(Resource::NOFILE, MIN_FDS, hard)
                .expect("raise NOFILE soft limit");

            eprintln!("  auto-raised to {MIN_FDS}");
        }
    }
}

/// Best-effort raise of the process open-file soft limit to at least `target`.
///
/// Handles macOS `OPEN_MAX` clamping via `increase_nofile_limit` and never lowers
/// an already-higher soft limit.
pub fn raise_fd_limit(target: u64) -> Option<u64> {
    let (soft, _) = getrlimit(Resource::NOFILE).ok()?;
    if soft >= target {
        return Some(soft);
    }
    increase_nofile_limit(target).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raise_fd_limit_never_lowers_soft_limit() {
        let (before, _) = getrlimit(Resource::NOFILE).expect("getrlimit NOFILE");
        let after = raise_fd_limit(1).expect("raise_fd_limit");
        assert_eq!(after, before);

        let raised = raise_fd_limit(8_192).expect("raise_fd_limit to 8192");
        assert!(raised >= before);
    }
}
