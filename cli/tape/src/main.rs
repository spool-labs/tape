use std::future::Future;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use self::Command::*;
use clap::{ArgMatches, CommandFactory, FromArgMatches, Parser, Subcommand};
use tokio::signal::ctrl_c;
use tape_cli::commands::{
    balance::run as balance_run,
    bootstrap::run as bootstrap_run,
    close::{CloseArgs, run as close_run},
    create::{CreateArgs, run as create_run},
    current::{CurrentField, run as current_run},
    delegate::run as delegate_run,
    deploy::{DeployArgs, run as deploy_run},
    delete::run as delete_run,
    encryption_key::run as encryption_key_run,
    extend::{ExtendArgs, run as extend_run},
    info::run as info_run,
    keygen::{KeygenArgs, run as keygen_run},
    list::run as list_run,
    object::command::{ObjectCommand, run as object_run},
    read::{ReadMode, run as read_run},
    reader::{
        ReaderCommand, close as reader_close, register as reader_register, run as reader_run,
    },
    renew::{RenewArgs, run as renew_run},
    resize::{ResizeArgs, run as resize_run},
    revoke::run as revoke_run,
    rewind::{RewindArgs, run as rewind_run},
    share::{share as share_run, unshare as unshare_run},
    shares::run as shares_run,
    stake::command::{StakeCommand, run as stake_run},
    use_cmd::run as use_run,
    write::{Args as WriteArgs, run as write_run},
};
use tape_cli::funding::ensure_fee_balance;
use tape_cli::keys::key_scheme_value_parser;
use tape_cli::ui::console::Console;
use tape_cli::ui::failure::Failure;
use tape_cli::ui::format::format_elapsed;
use tape_cli::{Context, OutputFormat, emit, style};
use tape_sdk::SignatureScheme;
use tracing_subscriber::EnvFilter;

/// The exit code of a command stopped by Ctrl-C, as a shell reports one
const INTERRUPTED: u8 = 130;

/// The wait line while a command that pays fees checks the wallet can
const WALLET_WAIT: &str = "checking the wallet";

/// The hint a stopped write of a file leaves, since a second run can reuse what the first put on the tape
const RESUME_HINT: &str = "run it again with --resume to carry on";

#[derive(Parser)]
#[command(
    name = "tape",
    about = "Tapedrive user CLI — read, write, manage tapes",
    version = tape_cli::VERSION,
)]
struct Cli {
    /// Solana RPC endpoint. Accepts `l`/`d`/`e`/`t`/`m` shortcuts (`localhost`,
    /// `devnet`, `edgenet`, `testnet`, `mainnet-beta`) or a full URL. Defaults to
    /// devnet, served by Tapedrive's RPC with Solana's public devnet as the fallback.
    #[arg(short = 'u', long = "url", global = true, env = "TAPE_RPC_URL", help_heading = "Global Options")]
    rpc_url: Option<String>,

    /// Gateway URL for reads, catalog queries, proofs, and share listings.
    /// Writes still go directly to storage nodes.
    #[arg(long = "gateway", global = true, env = "TAPE_GATEWAY_URL", help_heading = "Global Options")]
    gateway_url: Option<String>,

    /// Payer keypair. Defaults to `~/.config/solana/id.json` to match the
    /// solana CLI. Commands that only read start without one.
    #[arg(short = 'k', long = "keypair", global = true, env = "TAPE_KEYPAIR", help_heading = "Global Options")]
    keypair: Option<PathBuf>,

    /// Config file path. Defaults to `~/.tape/cli-config.yaml`.
    #[arg(short = 'c', long = "config", global = true, env = "TAPE_CONFIG", help_heading = "Global Options")]
    config: Option<PathBuf>,

    /// Encryption key file for the tape's private files. Defaults to the
    /// key made from the tape keypair.
    #[arg(long = "encryption-key", value_name = "FILE", global = true, env = "TAPE_ENCRYPTION_KEY", help_heading = "Global Options")]
    encryption_key: Option<PathBuf>,

    /// Output format.
    #[arg(short = 'o', long = "output", global = true, default_value = "text", help_heading = "Global Options")]
    output: OutputFormat,

    /// Verbose logs (sets RUST_LOG=debug if unset).
    #[arg(short = 'v', long = "verbose", global = true, help_heading = "Global Options")]
    verbose: bool,

    /// Print SDK timing summary to stderr after the command finishes.
    #[arg(long = "timings", global = true, help_heading = "Global Options")]
    timings: bool,

    /// Print plain text with no live progress. Also set by TAPE_PLAIN.
    #[arg(long = "plain", global = true, help_heading = "Global Options")]
    is_plain: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Show the wallet's SOL + TAPE balance.
    Balance,

    /// Generate a new wallet/payer keypair (Ed25519 or ML-DSA-44).
    #[command(long_about = "Generate a new wallet/payer keypair and save it locally with owner-only permissions (0600 on Unix).\n\nDefaults to Ed25519 at `~/.tape/wallet.json`. Pass `--key-scheme ml-dsa-44` to generate a post-quantum wallet for Edgenet.\n\nExisting files are never overwritten unless `--overwrite` is passed.\n\nExamples:\n  tape keygen\n  tape keygen --key-scheme ml-dsa-44 --out ~/.tape/edgenet-wallet.json\n  tape keygen --out ./wallet.json --overwrite")]
    Keygen(KeygenArgs),

    /// Delegate TAPE to node staking pools and manage stake accounts.
    #[command(long_about = "Delegate TAPE to a node's staking pool, request unlock, withdraw unlocked stakes, split/merge active stakes, advance pools, and inspect local or on-chain stake accounts.\n\nNew stake keypairs are saved under `~/.tape/stakes/<stake-address>.json` by default. Pass either a node PDA or node authority public key to `--pool`.\n\nExamples:\n  tape stake delegate --pool <NODE_ADDRESS> --amount 100\n  tape stake list\n  tape stake info --stake ~/.tape/stakes/<STAKE_ADDR>.json\n  tape stake unlock --stake ~/.tape/stakes/<STAKE_ADDR>.json\n  tape stake unstake --stake ~/.tape/stakes/<STAKE_ADDR>.json\n  tape stake advance-pool --pool <NODE_ADDRESS>")]
    Stake {
        #[command(subcommand)]
        action: StakeCommand,
    },

    /// Show the active tape address.
    Address,

    /// Show the active tape keypair path.
    Keypair,

    /// Show or clear the bootstrap cache.
    #[command(long_about = "Show the cached bootstrap predictions and peer reputation, or clear them.\n\nThe cache never holds chain data, so clearing it only costs one slower run.\n\nExamples:\n  tape bootstrap\n  tape bootstrap --clear")]
    Bootstrap {
        /// Delete the cache instead of showing it.
        #[arg(long)]
        clear: bool,
    },

    /// Reserve a new tape and save its keypair locally.
    #[command(long_about = "Reserve a new tape on-chain, save the tape keypair locally, and set it as the active tape.\n\nDefaults to 1 GiB for one year. Pass --duration to choose another length, such as 6m or 2y; the CLI buys enough epochs, at the network's current epoch duration, to cover that long from now. The output shows the estimated expiry time.\n\nThis command spends TAPE immediately. It first checks that the wallet can pay the TAPE cost plus SOL for rent and fees, and --dry-run shows the cost, expiry, and wallet balance without reserving. Pass --create-only to leave the current active tape unchanged.\n\n--private and --immutable mark the tape itself: every track written to it is then private or immutable, whoever writes it and through whichever tool, S3 included. A tape keeps these flags for its whole life, and an immutable track can never be deleted. The CLI encrypts every file it writes to a private tape, and the file's name, on this machine before they leave.\n\nExamples:\n  tape create --capacity 100m --duration 7d --dry-run\n  tape create --capacity 100m --duration 7d\n  tape create --capacity 2g --epochs 12 --out ./project.tape.json --create-only\n  tape create --capacity 10g --immutable")]
    Create(CreateArgs),

    /// Select a tape keypair to use for subsequent commands.
    Use {
        /// Path to a tape keypair file.
        tape: PathBuf,
    },

    /// Write data to a tape. Provide a file path, --message, or --stdin.
    #[command(long_about = "Write one object to an existing reserved tape.\n\nInputs up to 1024 bytes are raw on-chain writes and return after the Solana write finalizes. Larger inputs up to the network's track limit (typically 64 MiB) are written as one coded blob track. Files over the limit are written as streams and return a stream-manifest address.\n\nThe track is private unless --public is passed. The CLI encrypts the bytes on this machine with the tape's encryption key. Unnamed private tracks are owner-only; use `tape object put` to write files you plan to share.\n\nExamples:\n  tape write ./photo.jpg\n  tape write ./logo.png --public\n  tape write --message \"hello\"\n  cat archive.tar | tape write --stdin")]
    Write {
        /// File to upload. Files over the network's track limit are streamed.
        file: Option<PathBuf>,

        /// Inline message to upload instead of a file.
        #[arg(short = 'm', long = "message")]
        message: Option<String>,

        /// Read bytes from stdin instead of a file.
        #[arg(long)]
        stdin: bool,

        /// Look for a streamed file's chunks on the tape first and reuse the ones found. A private file that fits one track resumes too.
        #[arg(long)]
        resume: bool,

        /// Make the track public, so anyone can read it. Without this flag the track is private: the file is encrypted on this machine before it leaves, and nodes serve it only to the tape's owner or delegate.
        #[arg(long = "public")]
        is_public: bool,

        /// Register the track immutable, so it can never be deleted.
        #[arg(long = "immutable")]
        is_immutable: bool,

        /// Target tape keypair. Falls back to the active tape set by `tape use`.
        #[arg(long = "tape")]
        tape: Option<PathBuf>,
    },

    /// S3-style object operations on a tape bucket.
    Object {
        #[command(subcommand)]
        action: ObjectCommand,
    },

    /// Publish or update a built static site on a tape.
    #[command(long_about = "Publish every non-hidden file beside the supplied index.html, preserving relative paths. Assets are written before index.html; --prune removes stale remote objects only after publication, and only objects of the kind the deploy writes, so a deploy of public files leaves private objects alone. Symlinks and dot-prefixed paths, including .well-known, are never deployed.\n\nBrowsers read a site through the gateway, so a deploy writes public files and takes no --public. A private tape still makes them private.\n\nPrints the site's URL, https://<label>.tape.site/ by default. Set TAPE_SITE_DOMAIN or site_domain in the config file for a gateway serving sites under another domain.\n\nExample:\n  tape deploy ./dist/index.html")]
    Deploy(DeployArgs),

    /// Read data back by track or stream-manifest address.
    #[command(long_about = "Read data by an address returned from tape write.\n\nBy default, auto mode detects stream manifests and direct tracks. Use --mode track for a raw/blob track address, or --mode stream for a stream-manifest address.\n\nA private track is decrypted automatically when its tape keypair is on this machine, or when this machine's reader key holds an active on-chain share covering it.\n\nExamples:\n  tape read <ADDRESS> --out ./download.bin\n  tape read <ADDRESS> --mode track > message.txt")]
    Read {
        /// Address produced by a previous `write`.
        address: String,

        /// Write output to this file. Default: stdout.
        #[arg(long = "out")]
        out: Option<PathBuf>,

        /// Replace --out if it already exists.
        #[arg(long)]
        overwrite: bool,

        /// Read mode. auto detects stream manifests and direct tracks.
        #[arg(long, default_value = "auto")]
        mode: ReadMode,
    },

    /// List the tapes whose keys are saved on this machine.
    List,

    /// Show on-chain state of a tape.
    Info {
        /// Target tape keypair. Falls back to the active tape set by `tape use`.
        #[arg(long = "tape")]
        tape: Option<PathBuf>,

        /// Tape address to inspect instead of a keypair, for a tape whose
        /// keypair is not held locally.
        #[arg(long, conflicts_with = "tape")]
        address: Option<String>,
    },

    /// Add more epochs to a tape's reservation.
    #[command(long_about = "Extend the lifetime of an existing tape by buying additional epochs, or pass --duration to buy enough epochs to add that much time. The output shows the estimated new expiry time, and --dry-run shows it with the cost without spending.\n\nExamples:\n  tape extend --epochs 24\n  tape extend --duration 7d --dry-run")]
    Extend(ExtendArgs),

    /// Grow a tape's capacity.
    #[command(long_about = "Increase an existing tape's reserved capacity for the rest of its reservation.\n\nUse --add to buy a capacity delta, or --to to grow to a target total capacity. --dry-run shows the cost without spending.\n\nExamples:\n  tape resize --add 100m\n  tape resize --to 2g --dry-run")]
    Resize(ResizeArgs),

    /// Remove every track from a tape, keeping its reservation.
    #[command(long_about = "Remove every track from a tape and invalidate every share granted for it. The reservation, the capacity and the tape number stay, and the tape takes new writes at once.\n\nThis can't be undone, so nothing changes without --yes: the plain command shows what would go. An immutable tape can't be rewound, and an expired tape is renewed instead.\n\nExamples:\n  tape rewind\n  tape rewind --yes")]
    Rewind(RewindArgs),

    /// Reserve an expired tape again under its tape number.
    #[command(long_about = "Reserve an expired tape again. It keeps its address and tape number and comes back empty: the tracks it held before it expired are gone.\n\nDefaults to the capacity the tape had, for one year. Pass --duration to choose another length. This command spends TAPE immediately, and --dry-run shows the cost and expiry without spending.\n\nExamples:\n  tape renew\n  tape renew --capacity 10g --duration 30d --dry-run")]
    Renew(RenewArgs),

    /// Close a tape, removing its tracks and giving up its tape number.
    #[command(long_about = "Close a tape. Every track on it is gone, the tape account's rent comes back to the wallet, and its tape number is never given out again. The TAPE paid for its reservation stays spent.\n\nThis can't be undone, so nothing changes without --yes: the plain command shows what would go. An immutable tape can be closed only after it expires.\n\nExamples:\n  tape close\n  tape close --yes")]
    Close(CloseArgs),

    /// Delete the file at a track from a tape, with the chunk tracks of a large one.
    Delete {
        /// Track address (base58).
        track_address: String,

        /// Target tape keypair. Falls back to the active tape set by `tape use`.
        #[arg(long = "tape")]
        tape: Option<PathBuf>,
    },

    /// Grant a second key the right to write on the tape.
    #[command(long_about = "Set the tape's write delegate: a second key allowed to register and delete tracks on the tape without owning it.\n\nExample:\n  tape delegate <DELEGATE_ADDRESS>")]
    Delegate {
        /// Delegate address (base58) to authorize.
        address: String,

        /// Target tape keypair. Falls back to the active tape set by `tape use`.
        #[arg(long = "tape")]
        tape: Option<PathBuf>,
    },

    /// Remove the tape's current write delegate.
    Revoke {
        /// Target tape keypair. Falls back to the active tape set by `tape use`.
        #[arg(long = "tape")]
        tape: Option<PathBuf>,
    },

    /// Show or manage this machine's reader key.
    #[command(long_about = "Print the public half of this machine's reader key, making the key on first use, or register/close its on-chain hybrid post-quantum encryption key.\n\nBefore a tape owner can share private files with this machine, run `tape reader register` once to publish your hybrid ML-KEM-768 + X25519 encapsulation key on-chain. Hand the printed address to a tape's owner, who passes it to `tape share --reader`.\n\nExamples:\n  tape reader\n  tape reader register\n  tape reader close")]
    Reader {
        /// Signature scheme when creating a new reader keypair. Defaults to the payer wallet's scheme or ed25519.
        #[arg(
            long = "key-scheme",
            value_name = "SCHEME",
            global = true,
            ignore_case = true,
            value_parser = key_scheme_value_parser()
        )]
        key_scheme: Option<SignatureScheme>,

        #[command(subcommand)]
        action: Option<ReaderCommand>,
    },

    /// Share a private file or folder with one reader on-chain.
    #[command(long_about = "Grant one reader on-chain access to a private file, or a folder and everything under it. A path that ends with `/` is a folder, and its share also covers files added to the folder later. Any other path is one file.\n\nThe share is created on-chain for the reader's key (printed with `tape reader`) and backed by an encrypted keyring track on the tape. The reader accesses shared files directly with `--bucket <TAPE_ADDRESS>` or `--tape <TAPE_ADDRESS>` with no share file. A share lasts one day unless --ttl sets another lifetime, and `tape unshare` revokes it.\n\nExamples:\n  tape share notes.txt --reader <KEY>\n  tape share photos/ --reader <KEY> --ttl 604800")]
    Share {
        /// File or folder to share. A path that ends with `/` is a folder.
        #[arg(value_name = "PATH")]
        path: String,

        /// Reader public key (base58), as `tape reader` prints it.
        #[arg(long = "reader", value_name = "KEY")]
        reader: String,

        /// Share lifetime in seconds. Defaults to one day.
        #[arg(long = "ttl")]
        ttl: Option<u64>,

        /// Target tape keypair. Falls back to the active tape set by `tape use`.
        #[arg(long = "tape")]
        tape: Option<PathBuf>,
    },

    /// Revoke one share or every share on the tape.
    #[command(long_about = "Revoke a reader's on-chain share for a file or folder, or pass --all to revoke every share on the tape. Revoking rotates the tape's content key version so revoked readers cannot decrypt future uploads.\n\nExamples:\n  tape unshare photos/ --reader <KEY>\n  tape unshare notes.txt --reader <KEY>\n  tape unshare --all")]
    Unshare {
        /// File or folder whose share to revoke. A path that ends with `/` is a folder.
        #[arg(value_name = "PATH", required_unless_present = "is_all", conflicts_with = "is_all")]
        path: Option<String>,

        /// Reader public key (base58) to revoke.
        #[arg(long = "reader", value_name = "KEY", required_unless_present = "is_all", conflicts_with = "is_all")]
        reader: Option<String>,

        /// Revoke every share on the tape.
        #[arg(long = "all")]
        is_all: bool,

        /// Target tape keypair. Falls back to the active tape set by `tape use`.
        #[arg(long = "tape")]
        tape: Option<PathBuf>,
    },

    /// List active on-chain shares on a tape or incoming shares for this machine.
    #[command(long_about = "List active on-chain shares for a tape, or pass --incoming to list shares granted to this machine's reader key.\n\nWhen listing a tape whose cassette is on this machine, the CLI decrypts each share's human-readable path from its keyring track.\n\nExamples:\n  tape shares\n  tape shares --tape <ADDR_OR_PATH>\n  tape shares --incoming")]
    Shares {
        /// Target tape keypair path or tape address (base58). Falls back to the active tape.
        #[arg(long = "tape", value_name = "ADDR_OR_PATH", conflicts_with = "incoming")]
        tape: Option<String>,

        /// List incoming shares granted to this machine's reader key.
        #[arg(long = "incoming")]
        incoming: bool,
    },

    /// Write the active tape's encryption key to a file.
    #[command(long_about = "Write the active tape's encryption key to a file. The key is the one made from the tape keypair, or the one in the --encryption-key file when that option is given. The key is never printed.\n\n--encryption-key reads this file, and an S3 gateway takes it under `gateway.s3.encryption_keys` to encrypt private uploads to the tape. The key decrypts every private file on the tape, so keep the file as safe as the tape keypair.\n\nExample:\n  tape encryption-key --out ./photos.key")]
    EncryptionKey {
        /// Write the key file here.
        #[arg(long = "out", value_name = "FILE")]
        out: PathBuf,

        /// Replace --out if it already exists.
        #[arg(long)]
        overwrite: bool,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let matches = Cli::command().get_matches();
    let name = command_name(&matches);
    let cli = match Cli::from_arg_matches(&matches) {
        Ok(cli) => cli,
        Err(error) => error.exit(),
    };

    // JSON and debug logs are read by tools and by eye in full, so both run plain
    let is_plain = cli.is_plain || cli.verbose || cli.output == OutputFormat::Json;
    let console = Console::detect(is_plain);

    let default_filter = if cli.verbose { "debug" } else { "error" };
    let _ = tracing_subscriber::fmt()
        .with_writer(console.logs())
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_filter)),
        )
        .try_init();

    let mut ctx = match Context::load(
        cli.rpc_url,
        cli.gateway_url,
        cli.keypair,
        cli.config,
        cli.encryption_key,
        cli.output,
        console,
        cli.timings,
    ) {
        Ok(ctx) => ctx,
        Err(e) => {
            eprintln!("context init failed: {e}");
            return ExitCode::FAILURE;
        }
    };

    let hint = interrupt_hint(&cli.command);
    let started = Instant::now();
    // the command's future lives on the heap, so `main` holds a pointer to it
    let command = Box::pin(dispatch(&mut ctx, cli.command));
    let result = tokio::select! {
        // Safe: a dropped command drops its live region, which hands the cursor back
        result = command => Some(result),
        // Safe: ctrl_c holds nothing between polls
        _ = ctrl_c() => None,
    };
    let Some(result) = result else {
        if let Some(hint) = hint {
            // a hint that can't be printed changes nothing about the stop
            let _ = ctx.console.hint(hint);
        }
        return ExitCode::from(INTERRUPTED);
    };

    if let Some(metrics) = &ctx.metrics {
        if let Err(error) = tape_cli::metrics::print_stderr(metrics.as_ref(), started.elapsed()) {
            eprintln!("timings: {error}");
        }
    }

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            report(&ctx.console, &name, started.elapsed(), &error);
            ExitCode::FAILURE
        }
    }
}

/// The command as the user typed it, such as `write` or `object put`
fn command_name(matches: &ArgMatches) -> String {
    let Some((name, inner)) = matches.subcommand() else {
        return String::new();
    };
    match inner.subcommand_name() {
        Some(inner) => format!("{name} {inner}"),
        None => name.to_string(),
    }
}

/// Print why the command failed: a styled block on a live terminal, today's lines anywhere else
fn report(console: &Console, name: &str, elapsed: Duration, error: &anyhow::Error) {
    let hint = throttle_hint(&format!("{error:#}"));
    if console.is_live() {
        let failure = Failure {
            headline: format!("{name} failed after {}", format_elapsed(elapsed)),
            cause: error.to_string(),
            hint: hint.map(str::to_string),
        };
        if console.report(&failure).is_ok() {
            return;
        }
    }
    eprintln!("error: {}", style::error(error.to_string()));
    if let Some(hint) = hint {
        eprintln!("hint: {hint}");
    }
}

/// Run one command and show what it returns.
///
/// Every command's future goes on the heap. A debug build copies a future onto
/// the stack at each hand-off and keeps a slot for every arm at once, which
/// outgrew the main thread's stack.
async fn dispatch(ctx: &mut Context, command: Command) -> anyhow::Result<()> {
    let format = ctx.output;
    let console = ctx.console.clone();
    let wait = wait_text(&command);
    let wait = wait.as_deref();
    if sends_transactions(&command) {
        console.waiting(WALLET_WAIT, ensure_fee_balance(ctx)).await?;
    }
    match command {
        Balance => {
            let work = Box::pin(balance_run(ctx));
            let out = waiting(&console, wait, work).await?;
            console.show(&out, format)?;
        }
        Keygen(args) => {
            let result = keygen_run(args)?;
            console.show(&result, format)?;
        }
        Stake { action } => {
            let work = Box::pin(stake_run(ctx, action));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Address => {
            let result = current_run(ctx, CurrentField::Address)?;
            emit(&result, format)?;
        }
        Keypair => {
            let result = current_run(ctx, CurrentField::Keypair)?;
            emit(&result, format)?;
        }
        Bootstrap { clear } => {
            let result = bootstrap_run(clear)?;
            emit(&result, format)?;
        }
        Create(args) => {
            let work = Box::pin(create_run(ctx, args));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Use { tape } => {
            let result = use_run(ctx, &tape)?;
            console.show(&result, format)?;
        }
        Write {
            file,
            message,
            stdin,
            resume,
            is_public,
            is_immutable,
            tape,
        } => {
            let args = WriteArgs {
                file: file.as_deref(),
                message: message.as_deref(),
                stdin,
                resume,
                is_public,
                is_immutable,
                tape: tape.as_deref(),
            };
            let result = Box::pin(write_run(ctx, args)).await?;
            console.show(&result, format)?;
        }
        Object { action } => {
            let work = Box::pin(object_run(ctx, action));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Deploy(args) => {
            let work = Box::pin(deploy_run(ctx, args));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Read {
            address,
            out,
            overwrite,
            mode,
        } => {
            let work = Box::pin(read_run(
                ctx,
                &address,
                out.as_deref(),
                overwrite,
                mode,
            ));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        List => {
            let work = Box::pin(list_run(ctx));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Info { tape, address } => {
            let work = Box::pin(info_run(ctx, tape.as_deref(), address.as_deref()));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Extend(args) => {
            let work = Box::pin(extend_run(ctx, args));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Resize(args) => {
            let work = Box::pin(resize_run(ctx, args));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Rewind(args) => {
            let work = Box::pin(rewind_run(ctx, args));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Renew(args) => {
            let work = Box::pin(renew_run(ctx, args));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Close(args) => {
            let work = Box::pin(close_run(ctx, args));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Delete {
            track_address,
            tape,
        } => {
            let work = Box::pin(delete_run(ctx, tape.as_deref(), &track_address));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Delegate { address, tape } => {
            let work = Box::pin(delegate_run(ctx, tape.as_deref(), &address));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Revoke { tape } => {
            let work = Box::pin(revoke_run(ctx, tape.as_deref()));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Reader { key_scheme, action: None } => {
            let result = reader_run(ctx, key_scheme)?;
            emit(&result, format)?;
        }
        Reader { key_scheme, action: Some(ReaderCommand::Register) } => {
            let work = Box::pin(reader_register(ctx, key_scheme));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Reader { action: Some(ReaderCommand::Close), .. } => {
            let work = Box::pin(reader_close(ctx));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Share { path, reader, ttl, tape } => {
            let work = Box::pin(share_run(
                ctx,
                tape.as_deref(),
                &path,
                &reader,
                ttl,
            ));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Unshare { path, reader, is_all, tape } => {
            let work = Box::pin(unshare_run(
                ctx,
                tape.as_deref(),
                path.as_deref(),
                reader.as_deref(),
                is_all,
            ));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        Shares { tape, incoming } => {
            let work = Box::pin(shares_run(ctx, tape.as_deref(), incoming));
            let result = waiting(&console, wait, work).await?;
            console.show(&result, format)?;
        }
        EncryptionKey { out, overwrite } => {
            let result = Box::pin(encryption_key_run(ctx, &out, overwrite)).await?;
            emit(&result, format)?;
        }
    }
    Ok(())
}

/// Run a command's work beside its wait line, when it has one
async fn waiting<Work: Future>(console: &Console, wait: Option<&str>, work: Work) -> Work::Output {
    match wait {
        Some(text) => console.waiting(text, work).await,
        None => work.await,
    }
}

/// What a command's wait line says. A command has none when it answers from
/// this machine, draws its own view, or prints bytes to the terminal as they come.
fn wait_text(command: &Command) -> Option<String> {
    let text = match command {
        Balance => "reading the wallet",
        List => "reading your tapes",
        Info { .. } => "reading the tape",
        Create(args) if args.dry_run => "pricing the tape",
        Create(_) => "reserving the tape",
        Extend(args) if args.dry_run => "pricing the extension",
        Extend(_) => "extending the tape",
        Resize(args) if args.dry_run => "pricing the resize",
        Resize(_) => "resizing the tape",
        Renew(args) if args.dry_run => "pricing the renewal",
        Renew(_) => "renewing the tape",
        Rewind(args) if args.is_confirmed => "rewinding the tape",
        Close(args) if args.is_confirmed => "closing the tape",
        Rewind(_) | Close(_) => "reading the tape",
        Delete { .. } => "deleting the track",
        Delegate { .. } => "setting the delegate",
        Revoke { .. } => "removing the delegate",
        Share { .. } => "creating the share",
        Unshare { is_all: true, .. } => "revoking all shares",
        Unshare { is_all: false, .. } => "revoking the share",
        Shares { .. } => "listing the shares",
        Reader { action: Some(ReaderCommand::Register), .. } => "registering the reader key",
        Reader { action: Some(ReaderCommand::Close), .. } => "closing the reader key",
        Object { action } => return object_wait_text(action),
        Stake { action } => return stake_wait_text(action),
        Read { .. } | Write { .. } | Deploy(_) => return None,
        Address
        | Keygen(_)
        | Keypair
        | Reader { action: None, .. }
        | Bootstrap { .. }
        | Use { .. }
        | EncryptionKey { .. } => {
            return None;
        }
    };
    Some(text.to_string())
}

fn stake_wait_text(action: &StakeCommand) -> Option<String> {
    let text = match action {
        StakeCommand::Delegate(_) => "delegating stake",
        StakeCommand::Unlock { .. } => "requesting stake unlock",
        StakeCommand::Unstake { .. } => "unstaking from pool",
        StakeCommand::AdvancePool { .. } => "advancing pool",
        StakeCommand::Info { .. } => "reading the stake",
        StakeCommand::List => "reading your stakes",
        StakeCommand::Split(_) => "splitting stake",
        StakeCommand::Merge(_) => "merging stakes",
    };
    Some(text.to_string())
}

fn object_wait_text(action: &ObjectCommand) -> Option<String> {
    match action {
        ObjectCommand::Head { name, .. } => Some(format!("reading {name}")),
        ObjectCommand::Ls { .. } => Some("listing the objects".to_string()),
        ObjectCommand::Rm { name, .. } => Some(format!("deleting {name}")),
        // a put, a get and a sync draw their own view, and put-many prints a line for every object
        ObjectCommand::Put { .. }
        | ObjectCommand::Get { .. }
        | ObjectCommand::Sync { .. }
        | ObjectCommand::PutMany { .. } => None,
    }
}

/// What to tell a person who stops a write of a file, which can carry on from what it left on the tape
fn interrupt_hint(command: &Command) -> Option<&'static str> {
    let is_file_write = match command {
        Write { file, .. } => file.is_some(),
        Object { action } => object_writes_file(action),
        Balance
        | Keygen(_)
        | Stake { .. }
        | Address
        | Keypair
        | Bootstrap { .. }
        | Create(_)
        | Use { .. }
        | Deploy(_)
        | Read { .. }
        | List
        | Info { .. }
        | Extend(_)
        | Resize(_)
        | Renew(_)
        | Rewind(_)
        | Close(_)
        | Delete { .. }
        | Delegate { .. }
        | Revoke { .. }
        | Reader { .. }
        | Share { .. }
        | Unshare { .. }
        | Shares { .. }
        | EncryptionKey { .. } => false,
    };
    is_file_write.then_some(RESUME_HINT)
}

fn object_writes_file(action: &ObjectCommand) -> bool {
    match action {
        ObjectCommand::Put { message, stdin, .. } => message.is_none() && !stdin,
        ObjectCommand::PutMany { .. }
        | ObjectCommand::Get { .. }
        | ObjectCommand::Head { .. }
        | ObjectCommand::Ls { .. }
        | ObjectCommand::Rm { .. }
        | ObjectCommand::Sync { .. } => false,
    }
}

fn sends_transactions(command: &Command) -> bool {
    match command {
        Write { .. }
        | Deploy(_)
        | Delete { .. }
        | Delegate { .. }
        | Revoke { .. }
        | Share { .. }
        | Unshare { .. } => true,
        Rewind(args) => args.is_confirmed,
        Close(args) => args.is_confirmed,
        // `reader register` runs its own rent+fee pre-check (`ensure_reader_register_balance`),
        // matching `create`/`extend`/`resize`/`renew`; `reader close` only needs tx fees.
        Reader { action: Some(ReaderCommand::Close), .. } => true,
        Reader { action: Some(ReaderCommand::Register) | None, .. } => false,
        Object { action } => object_sends(action),
        Stake { action } => stake_sends(action),
        Balance
        | Keygen(_)
        | Address
        | Keypair
        | Bootstrap { .. }
        | Create(_)
        | Use { .. }
        | Read { .. }
        | List
        | Info { .. }
        | Extend(_)
        | Resize(_)
        | Renew(_)
        | Shares { .. }
        | EncryptionKey { .. } => false,
    }
}

fn object_sends(action: &ObjectCommand) -> bool {
    match action {
        ObjectCommand::Put { .. }
        | ObjectCommand::PutMany { .. }
        | ObjectCommand::Rm { .. }
        | ObjectCommand::Sync { .. } => true,
        ObjectCommand::Get { .. }
        | ObjectCommand::Head { .. }
        | ObjectCommand::Ls { .. } => false,
    }
}

fn stake_sends(action: &StakeCommand) -> bool {
    match action {
        // Simple single-signer transaction; generic fee check applies directly.
        StakeCommand::AdvancePool { .. } => true,
        // Run their own exact TAPE + SOL rent/2-PQ/3-PQ funded-fallback pre-checks,
        // or are walletless read-only commands (`info`, `list`).
        StakeCommand::Delegate(_)
        | StakeCommand::Unlock { .. }
        | StakeCommand::Unstake { .. }
        | StakeCommand::Split(_)
        | StakeCommand::Merge(_)
        | StakeCommand::Info { .. }
        | StakeCommand::List => false,
    }
}

fn throttle_hint(message: &str) -> Option<&'static str> {
    let message = message.to_lowercase();
    let is_throttled = message.contains("429") || message.contains("too many requests");
    is_throttled.then_some("the RPC endpoint is throttling requests; pass --url or set TAPE_RPC_URL to use your own RPC")
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use tape_cli::commands::object::upload::track_flags;
    use tape_core::track::types::TrackFlags;

    use super::*;

    const UPLOAD: &str = "/files/photo.jpg";
    const SITE: &str = "/site";
    const SITE_INDEX: &str = "/site/index.html";
    const KEY_FILE: &str = "/keys/encryption.json";
    const KEY_COPY: &str = "/keys/copy.json";
    const READER_KEY: &str = "5oNDL3swdJJF1g9DzJiZ4ynHXgszjAEpUkxVYejchzrY";
    const TRACK: &str = "HHzp6JUyPR3Zx7c8AmAFWBibKABfnPg2NYVd5j5JutM5";
    const OBJECT_NAME: &str = "notes.txt";
    const WALLET_FILE: &str = "/missing/wallet.json";
    const CONFIG_FILE: &str = "/missing/cli-config.yaml";

    /// A debug build may use this much stack to reach an object command's own code. The main thread has four times as much
    const STACK_BUDGET: usize = 2 * 1024 * 1024;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(args).expect("parse the command line")
    }

    /// Run one command line with no wallet file and no active tape, and return its error
    fn run_tapeless(args: &[&str]) -> anyhow::Error {
        let cli = parse(args);
        let mut ctx = Context::load(
            Some("l".to_string()),
            cli.gateway_url,
            Some(PathBuf::from(WALLET_FILE)),
            Some(PathBuf::from(CONFIG_FILE)),
            None,
            cli.output,
            Console::detect(true),
            false,
        )
        .expect("load context");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build runtime");

        runtime
            .block_on(dispatch(&mut ctx, cli.command))
            .expect_err("a command with no tape fails")
    }

    /// Parse every write command with `extra` added, and return whether each was passed --public
    fn parse_writes(extra: &[&str]) -> [bool; 4] {
        let write = parse(&[&["tape", "write", UPLOAD], extra].concat());
        let put = parse(&[&["tape", "object", "put", OBJECT_NAME, UPLOAD], extra].concat());
        let put_many = parse(&[&["tape", "object", "put-many"], extra].concat());
        let sync = parse(&[&["tape", "object", "sync", SITE], extra].concat());

        let Write { is_public: write_public, .. } = write.command else {
            unreachable!("the command line is a write");
        };
        let Object { action: ObjectCommand::Put { is_public: put_public, .. } } = put.command else {
            unreachable!("the command line is a put");
        };
        let Object { action: ObjectCommand::PutMany { is_public: many_public, .. } } =
            put_many.command
        else {
            unreachable!("the command line is a put-many");
        };
        let Object { action: ObjectCommand::Sync { is_public: sync_public, .. } } = sync.command
        else {
            unreachable!("the command line is a sync");
        };

        [write_public, put_public, many_public, sync_public]
    }

    // a write command with no flag asks for a private track
    #[test]
    fn private_default() {
        for is_public in parse_writes(&[]) {
            assert!(!is_public);
            assert!(TrackFlags::is_private(track_flags(is_public, false)));
        }
    }

    // --public asks for a public track on every write command
    #[test]
    fn public_flag() {
        for is_public in parse_writes(&["--public"]) {
            assert!(is_public);
            assert!(!TrackFlags::is_private(track_flags(is_public, false)));
        }
    }

    // no write command takes --private, and a deploy takes neither flag
    #[test]
    fn no_private_flag() {
        let writes: [&[&str]; 4] = [
            &["tape", "write", UPLOAD, "--private"],
            &["tape", "object", "put", OBJECT_NAME, UPLOAD, "--private"],
            &["tape", "object", "put-many", "--private"],
            &["tape", "object", "sync", SITE, "--private"],
        ];
        let deploy = parse(&["tape", "deploy", SITE_INDEX]);
        let private_deploy = Cli::try_parse_from(["tape", "deploy", SITE_INDEX, "--private"]);
        let public_deploy = Cli::try_parse_from(["tape", "deploy", SITE_INDEX, "--public"]);

        for args in writes {
            assert!(Cli::try_parse_from(args).is_err());
        }
        assert!(matches!(deploy.command, Deploy(_)));
        assert!(private_deploy.is_err());
        assert!(public_deploy.is_err());
    }

    // a create keeps its flags and their defaults, and takes no --public
    #[test]
    fn create_flags() {
        let plain = parse(&["tape", "create"]);
        let flagged = parse(&["tape", "create", "--capacity", "2g", "--private", "--immutable"]);
        let public = Cli::try_parse_from(["tape", "create", "--public"]);

        let Create(plain) = plain.command else {
            unreachable!("the command line is a create");
        };
        let Create(flagged) = flagged.command else {
            unreachable!("the command line is a create");
        };
        assert_eq!(plain.capacity, "1g");
        assert_eq!(plain.epochs, None);
        assert_eq!(plain.duration, None);
        assert_eq!(plain.out, None);
        assert_eq!(plain.key_scheme, None);
        assert!(!plain.no_delegate_payer);
        assert!(!plain.is_private && !plain.is_immutable && !plain.dry_run);
        assert!(!plain.use_tape && !plain.create_only && !plain.overwrite_key);
        assert_eq!(flagged.capacity, "2g");
        assert!(flagged.is_private && flagged.is_immutable);
        assert!(public.is_err());

        let pq = parse(&[
            "tape",
            "create",
            "--key-scheme",
            "ml-dsa-44",
            "--no-delegate-payer",
        ]);
        let Create(pq) = pq.command else {
            unreachable!("the command line is a create");
        };
        assert_eq!(pq.key_scheme, Some(SignatureScheme::MlDsa44));
        assert!(pq.no_delegate_payer);

        let ed = parse(&["tape", "create", "--key-scheme", "Ed25519"]);
        let Create(ed) = ed.command else {
            unreachable!("the command line is a create");
        };
        assert_eq!(ed.key_scheme, Some(SignatureScheme::Ed25519));
        assert!(!ed.no_delegate_payer);

        assert!(Cli::try_parse_from(["tape", "create", "--key-scheme", "rsa"]).is_err());
    }

    // the encryption key file is a global option, taken before or after the command
    #[test]
    fn encryption_key_option() {
        let before = parse(&["tape", "--encryption-key", KEY_FILE, "address"]);
        let after = parse(&["tape", "object", "ls", "--encryption-key", KEY_FILE]);

        assert_eq!(before.encryption_key.as_deref(), Some(Path::new(KEY_FILE)));
        assert_eq!(after.encryption_key.as_deref(), Some(Path::new(KEY_FILE)));
    }

    // --gateway is a global option that works before or after any command (get, ls, head, read, share, unshare, shares)
    #[test]
    fn gateway_global_option() {
        let gw = "https://gw.tape.network";
        let cases: [&[&str]; 8] = [
            &["tape", "--gateway", gw, "object", "get", OBJECT_NAME],
            &["tape", "object", "get", OBJECT_NAME, "--gateway", gw],
            &["tape", "object", "ls", "--gateway", gw],
            &["tape", "object", "head", OBJECT_NAME, "--gateway", gw],
            &["tape", "read", TRACK, "--gateway", gw],
            &["tape", "share", "photos/", "--reader", READER_KEY, "--gateway", gw],
            &["tape", "unshare", "--all", "--gateway", gw],
            &["tape", "shares", "--incoming", "--gateway", gw],
        ];
        for args in cases {
            let parsed = parse(args);
            assert_eq!(parsed.gateway_url.as_deref(), Some(gw), "args={args:?}");
        }
    }

    // the option needs a file
    #[test]
    fn encryption_key_value() {
        let missing = Cli::try_parse_from(["tape", "address", "--encryption-key"]);

        assert!(missing.is_err());
    }

    // a share takes a path, a reader key, and an optional ttl / tape
    #[test]
    fn share_options() {
        let cli = parse(&[
            "tape", "share", "photos/", "--reader", READER_KEY, "--ttl", "3600", "--tape",
            KEY_FILE,
        ]);

        assert!(sends_transactions(&cli.command));
        let Share { path, reader, ttl, tape } = cli.command else {
            unreachable!("the command line is a share");
        };
        assert_eq!(path, "photos/");
        assert_eq!(reader, READER_KEY);
        assert_eq!(ttl, Some(3600));
        assert_eq!(tape.as_deref(), Some(Path::new(KEY_FILE)));

        assert!(Cli::try_parse_from(["tape", "share", "--reader", READER_KEY]).is_err());
        assert!(Cli::try_parse_from(["tape", "share", "photos/"]).is_err());
        assert!(Cli::try_parse_from(["tape", "share", "--all-tracks", "--reader", READER_KEY]).is_err());
        assert!(
            Cli::try_parse_from([
                "tape", "share", "photos/", "--reader", READER_KEY, "--out", "/tmp/a.share"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "tape", "share", "photos/", "--reader", READER_KEY, "--overwrite"
            ])
            .is_err()
        );
    }

    // unshare takes either <PATH> --reader <KEY> or --all, and rejects partial/conflicting combinations
    #[test]
    fn unshare_options() {
        let single = parse(&["tape", "unshare", "photos/", "--reader", READER_KEY]);
        let all = parse(&["tape", "unshare", "--all"]);

        assert!(sends_transactions(&single.command));
        assert!(sends_transactions(&all.command));
        let Unshare { path, reader, is_all, .. } = single.command else {
            unreachable!("the command line is an unshare");
        };
        assert_eq!(path.as_deref(), Some("photos/"));
        assert_eq!(reader.as_deref(), Some(READER_KEY));
        assert!(!is_all);

        let Unshare { path: all_path, reader: all_reader, is_all: all_flag, .. } = all.command
        else {
            unreachable!("the command line is an unshare");
        };
        assert_eq!(all_path, None);
        assert_eq!(all_reader, None);
        assert!(all_flag);

        assert!(Cli::try_parse_from(["tape", "unshare"]).is_err());
        assert!(Cli::try_parse_from(["tape", "unshare", "photos/"]).is_err());
        assert!(Cli::try_parse_from(["tape", "unshare", "--reader", READER_KEY]).is_err());
        assert!(Cli::try_parse_from(["tape", "unshare", "photos/", "--all"]).is_err());
        assert!(Cli::try_parse_from(["tape", "unshare", "--reader", READER_KEY, "--all"]).is_err());
    }

    // shares lists outgoing shares on a tape (active or --tape) or --incoming shares, and sends no transactions
    #[test]
    fn shares_options() {
        let active = parse(&["tape", "shares"]);
        let by_tape = parse(&["tape", "shares", "--tape", TRACK]);
        let incoming = parse(&["tape", "shares", "--incoming"]);

        assert!(!sends_transactions(&active.command));
        assert!(!sends_transactions(&incoming.command));
        assert!(matches!(active.command, Shares { tape: None, incoming: false }));
        let Shares { tape, incoming: by_tape_incoming } = by_tape.command else {
            unreachable!("the command line is shares");
        };
        assert_eq!(tape.as_deref(), Some(TRACK));
        assert!(!by_tape_incoming);
        assert!(matches!(incoming.command, Shares { tape: None, incoming: true }));
        assert!(Cli::try_parse_from(["tape", "shares", "--tape", TRACK, "--incoming"]).is_err());
    }

    // `tape reader` runs offline, `tape reader register` runs its own rent+fee pre-check,
    // and `tape reader close` uses the generic fee pre-check
    #[test]
    fn reader_command() {
        let show = parse(&["tape", "reader"]);
        let show_pq = parse(&["tape", "reader", "--key-scheme", "ml-dsa-44"]);
        let register = parse(&["tape", "reader", "register"]);
        let register_pq = parse(&["tape", "reader", "register", "--key-scheme", "ml-dsa-44"]);
        let close = parse(&["tape", "reader", "close"]);

        assert!(matches!(show.command, Reader { key_scheme: None, action: None }));
        assert!(!sends_transactions(&show.command));
        assert_eq!(wait_text(&show.command), None);

        assert!(matches!(
            show_pq.command,
            Reader { key_scheme: Some(SignatureScheme::MlDsa44), action: None }
        ));

        assert!(matches!(
            register.command,
            Reader { key_scheme: None, action: Some(ReaderCommand::Register) }
        ));
        assert!(!sends_transactions(&register.command));
        assert_eq!(wait_text(&register.command).as_deref(), Some("registering the reader key"));

        assert!(matches!(
            register_pq.command,
            Reader { key_scheme: Some(SignatureScheme::MlDsa44), action: Some(ReaderCommand::Register) }
        ));

        assert!(matches!(
            close.command,
            Reader { action: Some(ReaderCommand::Close), .. }
        ));
        assert!(sends_transactions(&close.command));
        assert_eq!(wait_text(&close.command).as_deref(), Some("closing the reader key"));

        assert!(Cli::try_parse_from(["tape", "reader", "unknown"]).is_err());
        assert!(Cli::try_parse_from(["tape", "balance", "--key-scheme", "ml-dsa-44"]).is_err());
    }

    // the encryption key command needs the file to write, and replaces one only when asked
    #[test]
    fn encryption_key_command() {
        let kept = parse(&["tape", "encryption-key", "--out", KEY_FILE]);
        let replaced = parse(&["tape", "encryption-key", "--out", KEY_FILE, "--overwrite"]);
        let fileless = Cli::try_parse_from(["tape", "encryption-key"]);

        let EncryptionKey { out, overwrite } = kept.command else {
            unreachable!("the command line is an encryption key");
        };
        assert_eq!(out, Path::new(KEY_FILE));
        assert!(!overwrite);
        assert!(matches!(replaced.command, EncryptionKey { overwrite: true, .. }));
        assert!(fileless.is_err());
    }

    // the encryption key command answers from this machine, with no wallet check and no wait line
    #[test]
    fn encryption_key_local() {
        let cli = parse(&["tape", "encryption-key", "--out", KEY_FILE]);

        assert!(!sends_transactions(&cli.command));
        assert_eq!(wait_text(&cli.command), None);
    }

    // the command takes the global key file option beside its own file
    #[test]
    fn encryption_key_source() {
        let cli = parse(&[
            "tape", "encryption-key", "--encryption-key", KEY_FILE, "--out", KEY_COPY,
        ]);

        let EncryptionKey { out, .. } = cli.command else {
            unreachable!("the command line is an encryption key");
        };
        assert_eq!(cli.encryption_key.as_deref(), Some(Path::new(KEY_FILE)));
        assert_eq!(out, Path::new(KEY_COPY));
    }

    // --share is removed from every read command; readers target remote tapes via --bucket or --tape
    #[test]
    fn no_share_file_option() {
        let rejected: [&[&str]; 4] = [
            &["tape", "read", TRACK, "--share", "/tmp/photos.share"],
            &["tape", "object", "get", "photos/a.jpg", "--share", "/tmp/photos.share"],
            &["tape", "object", "head", "photos/a.jpg", "--share", "/tmp/photos.share"],
            &["tape", "object", "ls", "--share", "/tmp/photos.share"],
        ];
        for args in rejected {
            assert!(Cli::try_parse_from(args).is_err());
        }

        let get_bucket = parse(&["tape", "object", "get", "photos/a.jpg", "--bucket", TRACK]);
        let get_tape = parse(&["tape", "object", "get", "photos/a.jpg", "--tape", TRACK]);
        let head_bucket = parse(&["tape", "object", "head", "photos/a.jpg", "--bucket", TRACK]);
        let ls_bucket = parse(&["tape", "object", "ls", "--bucket", TRACK]);

        assert!(matches!(
            get_bucket.command,
            Object { action: ObjectCommand::Get { bucket: Some(_), .. } }
        ));
        assert!(matches!(
            get_tape.command,
            Object { action: ObjectCommand::Get { tape: Some(_), .. } }
        ));
        assert!(matches!(
            head_bucket.command,
            Object { action: ObjectCommand::Head { bucket: Some(_), .. } }
        ));
        assert!(matches!(
            ls_bucket.command,
            Object { action: ObjectCommand::Ls { bucket: Some(_), prefix: None, .. } }
        ));
    }

    // a listing groups by folder unless it is recursive, and takes no delimiter
    #[test]
    fn recursive_listing() {
        let grouped = parse(&["tape", "object", "ls", "photos/"]);
        let recursive = parse(&["tape", "object", "ls", "photos/", "--recursive"]);
        let delimited = Cli::try_parse_from(["tape", "object", "ls", "--delimiter", "/"]);

        let Object { action: ObjectCommand::Ls { is_recursive: is_grouped_recursive, .. } } =
            grouped.command
        else {
            unreachable!("the command line is a listing");
        };
        let Object { action: ObjectCommand::Ls { is_recursive, prefix, .. } } = recursive.command
        else {
            unreachable!("the command line is a listing");
        };
        assert!(!is_grouped_recursive);
        assert!(is_recursive);
        assert_eq!(prefix.as_deref(), Some("photos/"));
        assert!(delimited.is_err());
    }

    // each object command reaches its own code on a quarter of the main thread's stack, where it stops for lack of a tape
    #[test]
    fn object_stack() {
        let work = || {
            let commands: [&[&str]; 3] = [
                &["tape", "object", "ls"],
                &["tape", "object", "head", OBJECT_NAME],
                &["tape", "object", "get", OBJECT_NAME],
            ];
            for args in commands {
                let error = run_tapeless(args);
                let cause = error.downcast_ref::<tape_cli::Error>();
                assert!(matches!(cause, Some(tape_cli::Error::NoActiveCassette)), "{error}");
            }
        };
        let thread = std::thread::Builder::new()
            .name("object stack budget".to_string())
            .stack_size(STACK_BUDGET)
            .spawn(work)
            .expect("spawn the thread");

        thread.join().expect("the object commands fit the stack budget");
    }

    // `tape keygen` runs offline with ed25519 default and accepts ml-dsa-44 / --out / --overwrite
    #[test]
    fn keygen_options() {
        let default = parse(&["tape", "keygen"]);
        assert!(!sends_transactions(&default.command));
        assert_eq!(wait_text(&default.command), None);
        let Keygen(args) = default.command else {
            unreachable!("expected keygen");
        };
        assert_eq!(args.key_scheme, SignatureScheme::Ed25519);
        assert_eq!(args.out, None);
        assert!(!args.overwrite);

        let pq = parse(&[
            "tape",
            "keygen",
            "--key-scheme",
            "ml-dsa-44",
            "--out",
            KEY_FILE,
            "--overwrite",
        ]);
        let Keygen(pq_args) = pq.command else {
            unreachable!("expected keygen");
        };
        assert_eq!(pq_args.key_scheme, SignatureScheme::MlDsa44);
        assert_eq!(pq_args.out.as_deref(), Some(Path::new(KEY_FILE)));
        assert!(pq_args.overwrite);

        assert!(Cli::try_parse_from(["tape", "keygen", "--key-scheme", "rsa"]).is_err());
    }

    // `tape stake` subcommands parse cleanly with expected aliases, conflicts, and pre-check flags
    #[test]
    fn stake_options() {
        // delegate + alias `add`
        let del = parse(&[
            "tape",
            "stake",
            "delegate",
            "--pool",
            READER_KEY,
            "--amount",
            "12.5",
            "--key-scheme",
            "ml-dsa-44",
        ]);
        assert!(!sends_transactions(&del.command));
        assert_eq!(wait_text(&del.command).as_deref(), Some("delegating stake"));
        let Stake { action: StakeCommand::Delegate(del_args) } = del.command else {
            unreachable!("expected stake delegate");
        };
        assert_eq!(del_args.pool, READER_KEY);
        assert_eq!(del_args.amount, "12.5");
        assert_eq!(del_args.key_scheme, Some(SignatureScheme::MlDsa44));

        let add_alias = parse(&[
            "tape",
            "stake",
            "add",
            "--pool",
            READER_KEY,
            "--amount",
            "100",
            "--stake",
            KEY_FILE,
        ]);
        assert!(matches!(add_alias.command, Stake { action: StakeCommand::Delegate(_) }));

        // --stake conflicts with --out and --key-scheme
        assert!(Cli::try_parse_from([
            "tape", "stake", "delegate", "--pool", READER_KEY, "--amount", "10", "--stake",
            KEY_FILE, "--out", KEY_COPY,
        ])
        .is_err());
        assert!(Cli::try_parse_from([
            "tape", "stake", "delegate", "--pool", READER_KEY, "--amount", "10", "--stake",
            KEY_FILE, "--key-scheme", "ml-dsa-44",
        ])
        .is_err());

        // unlock / unstake / advance-pool
        let unlock = parse(&["tape", "stake", "unlock", "--stake", KEY_FILE]);
        assert!(!sends_transactions(&unlock.command));
        assert_eq!(wait_text(&unlock.command).as_deref(), Some("requesting stake unlock"));

        let unstake = parse(&["tape", "stake", "unstake", "--stake", KEY_FILE]);
        assert!(!sends_transactions(&unstake.command));
        assert_eq!(wait_text(&unstake.command).as_deref(), Some("unstaking from pool"));

        let adv = parse(&["tape", "stake", "advance-pool", "--pool", READER_KEY]);
        assert!(sends_transactions(&adv.command));
        assert_eq!(wait_text(&adv.command).as_deref(), Some("advancing pool"));

        // info requires exactly one of --stake or --address
        let info_stake = parse(&["tape", "stake", "info", "--stake", KEY_FILE]);
        let info_addr = parse(&["tape", "stake", "info", "--address", TRACK]);
        assert!(!sends_transactions(&info_stake.command));
        assert!(!sends_transactions(&info_addr.command));
        assert!(Cli::try_parse_from(["tape", "stake", "info"]).is_err());
        assert!(Cli::try_parse_from([
            "tape", "stake", "info", "--stake", KEY_FILE, "--address", TRACK
        ])
        .is_err());

        // list is walletless read-only
        let list = parse(&["tape", "stake", "list"]);
        assert!(!sends_transactions(&list.command));
        assert_eq!(wait_text(&list.command).as_deref(), Some("reading your stakes"));

        // split and merge
        let split = parse(&[
            "tape", "stake", "split", "--stake", KEY_FILE, "--amount", "5", "--key-scheme",
            "ml-dsa-44",
        ]);
        assert!(!sends_transactions(&split.command));
        assert_eq!(wait_text(&split.command).as_deref(), Some("splitting stake"));

        let merge = parse(&[
            "tape", "stake", "merge", "--source", KEY_FILE, "--dest", KEY_COPY,
        ]);
        assert!(!sends_transactions(&merge.command));
        assert_eq!(wait_text(&merge.command).as_deref(), Some("merging stakes"));
    }
}
