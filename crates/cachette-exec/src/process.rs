//! Process-group helpers on top of `rustix`.

use std::process::Command;

use rustix::io::Errno;
use rustix::process::{Pid, Signal, kill_process_group, test_kill_process_group};

/// A group id is only ever signalled when it names a real job group: never `0` (our own group)
/// and never `1` (`init`), whose negations would reach unrelated processes.
fn group_pid(pgid: u32) -> Option<Pid> {
    if pgid <= 1 {
        return None;
    }
    i32::try_from(pgid).ok().and_then(Pid::from_raw)
}

/// Whether any process, zombie included, still belongs to the group.
pub(crate) fn group_exists(pgid: u32) -> bool {
    let Some(group) = group_pid(pgid) else {
        return false;
    };
    // `EPERM`: a member changed user, so there is nothing we may signal either way.
    !matches!(
        test_kill_process_group(group),
        Err(Errno::SRCH | Errno::PERM)
    )
}

/// Sends `signal` to every member of the group; a vanished group is not an error.
pub(crate) fn signal_group(pgid: u32, signal: Signal) {
    if let Some(group) = group_pid(pgid) {
        let _ = kill_process_group(group, signal);
    }
}

/// An opaque token that changes when the pid is reused.
///
/// On Linux this reads field 22 (`starttime`) of `/proc/<pid>/stat` with zero subprocesses;
/// elsewhere it falls back to `ps -o lstart=`.
pub(crate) fn start_token(pid: u32) -> Option<String> {
    if let Some(token) = proc_start_time(pid) {
        return Some(token);
    }
    let out = ps_start_time(pid).output().ok()?;
    let token = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    (out.status.success() && !token.is_empty()).then_some(token)
}

fn proc_start_time(pid: u32) -> Option<String> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // Field 2 (`comm`) may contain spaces and parentheses, so slice after the last `)`.
    let after_comm = stat.rsplit_once(')')?.1;
    // Field 3 (`state`) is index 0 after `)`, so field 22 (`starttime`) is index 19.
    let ticks = after_comm.split_whitespace().nth(19)?;
    (!ticks.is_empty()).then(|| format!("proc:{ticks}"))
}

fn ps_start_time(pid: u32) -> Command {
    let mut command = Command::new("ps");
    command
        .args(["-o", "lstart=", "-p", &pid.to_string()])
        // The token recorded by a guardian is compared with one read later, possibly by another
        // process: the locale and the time zone of whoever runs `ps` must not change its text.
        .env("LC_ALL", "C")
        .env("TZ", "UTC");
    command
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ps_runs_in_the_c_locale_and_utc() {
        let command = ps_start_time(1);
        let envs: Vec<_> = command
            .get_envs()
            .map(|(k, v)| (k.to_str().unwrap(), v.and_then(|v| v.to_str())))
            .collect();
        assert!(envs.contains(&("LC_ALL", Some("C"))), "{envs:?}");
        assert!(envs.contains(&("TZ", Some("UTC"))), "{envs:?}");
    }

    #[test]
    fn our_own_start_token_is_stable() {
        let pid = std::process::id();
        let first = start_token(pid).unwrap();
        assert_eq!(start_token(pid), Some(first));
    }
}
