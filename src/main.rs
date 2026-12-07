use std::process::ExitCode;

use clap::{Parser, Subcommand};

// glibc's per-thread arenas can hold freed memory the budget doesn't see (docs/spec.md,
// "Building and shipping").
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Rewrite an ordered run of Parquet files into files of a target size.
#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print the manifest `write` would produce, without writing anything.
    Plan,
    /// Write, verify and rename the outputs into place.
    Write,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let name = match cli.command {
        Command::Plan => "plan",
        Command::Write => "write",
    };
    eprintln!("parquet-resize {name}: not implemented yet");
    ExitCode::FAILURE
}
