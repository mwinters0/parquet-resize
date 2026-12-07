use std::process::ExitCode;

use clap::Parser;
use parquet_resize::cli::Cli;

// glibc's per-thread arenas can hold freed memory the budget doesn't see (docs/spec.md,
// "Building and shipping").
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> ExitCode {
    // clap prints its own errors and exits 2 (0 for --help and --version).
    let cli = Cli::parse();
    match cli.into_options().and_then(|o| parquet_resize::run(&o)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("parquet-resize: error: {e}");
            ExitCode::from(e.exit_code())
        }
    }
}
