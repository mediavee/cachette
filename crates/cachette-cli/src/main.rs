//! Single-binary CLI for Cachette v2.
//!
//! Every subcommand is synchronous except `serve`, which alone starts a Tokio runtime: `exec`
//! and its siblings must start in a few milliseconds, once per build step.

mod cli;
mod common;
mod doctor_cmd;
mod exec_cmd;
mod init_cmd;
mod ops_cmd;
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
        Command::Exec(args) => exec_cmd::run(&args),
        Command::Attach(args) => exec_cmd::attach(&args),
        Command::Supersede(args) => ops_cmd::supersede(&args).map(|()| ExitCode::SUCCESS),
        Command::Status(args) => ops_cmd::status(&args).map(|()| ExitCode::SUCCESS),
        Command::Serve(args) => serve_cmd::run(&args).map(|()| ExitCode::SUCCESS),
        Command::Init(args) => init_cmd::init(&args).map(|()| ExitCode::SUCCESS),
        Command::Setup(args) => init_cmd::setup(&args).map(|()| ExitCode::SUCCESS),
        Command::Doctor(args) => doctor_cmd::run(&args),
        Command::Diagnose(args) => ops_cmd::diagnose(&args).map(|()| ExitCode::SUCCESS),
        Command::PurgeAuthor(args) => ops_cmd::purge_author(&args).map(|()| ExitCode::SUCCESS),
        Command::OidcLogin(args) => ops_cmd::oidc_login(&args).map(|()| ExitCode::SUCCESS),
        Command::Daemon => exec_cmd::daemon().map(|()| ExitCode::SUCCESS),
        Command::SpawnDaemon => exec_cmd::spawn_daemon().map(|()| ExitCode::SUCCESS),
        Command::RunJob { job_id } => exec_cmd::run_job(job_id).map(|()| ExitCode::SUCCESS),
    };
    result.unwrap_or_else(|error| {
        note(&format!("cachette: {error:#}"));
        ExitCode::FAILURE
    })
}
