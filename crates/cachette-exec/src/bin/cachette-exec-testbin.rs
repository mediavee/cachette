//! A stand-in for the `cachette` binary, used by the integration tests.
//!
//! It understands the subcommands the daemon and the client re-execute (`__spawn-daemon`,
//! `__daemon`, `__run-job <id>`) and one helper, `submit-and-wait <spec.json> <wait-max-ms>`, a client that
//! prints the job id and then waits, so a test can kill it mid-wait.

use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use cachette_core::config::HostConfig;
use cachette_core::protocol::JobSpec;
use cachette_exec::{
    Client, DAEMON_SUBCOMMAND, DaemonOptions, ENV_HOST_CONFIG, ENV_STATE_DIR, ExecError,
    GUARDIAN_SUBCOMMAND, SPAWN_DAEMON_SUBCOMMAND, run_daemon, run_job_guardian,
    spawn_detached_daemon,
};
use uuid::Uuid;

fn env_path(name: &str) -> Result<PathBuf, String> {
    std::env::var_os(name)
        .map(PathBuf::from)
        .ok_or_else(|| format!("{name} is not set"))
}

fn run(args: &[String]) -> Result<(), String> {
    let fail = |e: ExecError| e.to_string();
    match args.first().map(String::as_str) {
        Some(GUARDIAN_SUBCOMMAND) => {
            let id = args.get(1).ok_or("missing job id")?;
            let id = Uuid::parse_str(id).map_err(|e| e.to_string())?;
            run_job_guardian(&env_path(ENV_STATE_DIR)?, id).map_err(fail)
        }
        Some(SPAWN_DAEMON_SUBCOMMAND) => spawn_detached_daemon().map_err(fail),
        Some(DAEMON_SUBCOMMAND) => {
            let host =
                HostConfig::from_file(&env_path(ENV_HOST_CONFIG)?).map_err(|e| e.to_string())?;
            let cachette_bin = std::env::current_exe().map_err(|e| e.to_string())?;
            run_daemon(DaemonOptions { host, cachette_bin }).map_err(fail)
        }
        Some("submit-and-wait") => {
            let spec_path = args.get(1).ok_or("missing spec path")?;
            let wait_ms: u64 = args
                .get(2)
                .ok_or("missing wait-max")?
                .parse()
                .map_err(|e: std::num::ParseIntError| e.to_string())?;
            let spec: JobSpec =
                serde_json::from_slice(&std::fs::read(spec_path).map_err(|e| e.to_string())?)
                    .map_err(|e| e.to_string())?;
            let client = Client::new(env_path(ENV_STATE_DIR)?);
            let summary = client.submit_job(spec).map_err(fail)?;
            let mut stdout = std::io::stdout();
            writeln!(stdout, "{}", summary.job_id).map_err(|e| e.to_string())?;
            stdout.flush().map_err(|e| e.to_string())?;
            client
                .wait_job(summary.job_id, Duration::from_millis(wait_ms))
                .map_err(fail)
                .map(drop)
        }
        other => Err(format!("unknown subcommand {other:?}")),
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            let _ = writeln!(std::io::stderr(), "cachette-exec-testbin: {message}");
            ExitCode::FAILURE
        }
    }
}
