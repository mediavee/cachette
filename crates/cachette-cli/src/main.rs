//! Single-binary CLI for Cachette.
//!
//! Every subcommand is synchronous except `serve`, which alone starts a Tokio runtime so CLI
//! commands start in a few milliseconds.

mod cli;
mod common;
mod doctor_cmd;
mod init_cmd;
mod ops_cmd;
mod run_cmd;
mod serve_cmd;

use std::process::ExitCode;

use clap::Parser;

use crate::cli::{Cli, Command};
use crate::common::note;

// Musl's own allocator is several times slower under the server's many small allocations.
#[cfg(target_env = "musl")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> ExitCode {
    let cli = Cli::parse();
    let result = match cli.command {
        Command::Serve(args) => serve_cmd::run(&args).map(|()| ExitCode::SUCCESS),
        Command::Run(args) => run_cmd::run(&args),
        Command::Init(args) => init_cmd::init(&args).map(|()| ExitCode::SUCCESS),
        Command::Setup(args) => init_cmd::setup(&args).map(|()| ExitCode::SUCCESS),
        Command::Diagnose(args) => ops_cmd::diagnose(&args).map(|()| ExitCode::SUCCESS),
        Command::Doctor(args) => doctor_cmd::run(&args),
        Command::PurgeAuthor(args) => ops_cmd::purge_author(&args).map(|()| ExitCode::SUCCESS),
        Command::OidcLogin(args) => ops_cmd::oidc_login(&args).map(|()| ExitCode::SUCCESS),
    };
    result.unwrap_or_else(|error| {
        note(&format!("cachette: {error:#}"));
        ExitCode::FAILURE
    })
}
