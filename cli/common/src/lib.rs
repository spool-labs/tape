//! Shared plumbing for tape CLI tools — cluster URL resolution, config
//! loading, global arg flattening, output format, typed error extraction.

pub mod args;
pub mod cluster;
pub mod config;
pub mod keys;
pub mod output;
pub mod style;
pub mod tape_error;
pub mod ui;

pub use args::GlobalArgs;
pub use config::{CliConfig, ConfigError};
pub use keys::{ensure_signing_key, key_scheme_value_parser, load_signing_key, parse_key_scheme};
pub use output::{CliOutput, OkMessage, OutputFormat, emit};
pub use tape_error::{as_tape_error, is_already_initialized_runtime};
pub use ui::report::{
    ErrorAdvice, ErrorReportContext, PresentedError, present_error, present_error_with_advice,
    report_failure, report_failure_with_advice,
};
