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

/// An opaque token that changes when the pid is reused: the start time as `ps` prints it.
pub(crate) fn start_token(pid: u32) -> Option<String> {
    let out = Command::new("ps")
        .args(["-o", "lstart=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    let token = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    (out.status.success() && !token.is_empty()).then_some(token)
}
