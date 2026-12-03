//! A daemon started on demand must not stay attached to the client that started it.

use std::fs;
use std::process::Command;

use cachette_exec::{Client, DaemonLaunch, ENV_HOST_CONFIG};
use rustix::process::{Pid, getsid};

use crate::common::{Env, TESTBIN, wait_for_file};

/// Asks the daemon to exit, whatever the test did.
struct StopDaemon(Client);

impl Drop for StopDaemon {
    fn drop(&mut self) {
        let _ = self.0.shutdown_daemon();
    }
}

fn parent_of(pid: u32) -> u32 {
    let out = Command::new("ps")
        .args(["-o", "ppid=", "-p", &pid.to_string()])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().parse().unwrap()
}

#[test]
fn a_daemon_started_by_a_client_is_re_parented_and_leads_its_own_session() {
    let env = Env::new(1);
    let client = Client::new(&env.state).with_daemon_launch(DaemonLaunch {
        cachette_bin: TESTBIN.into(),
        envs: vec![(
            ENV_HOST_CONFIG.to_owned(),
            env.host_toml.to_string_lossy().into_owned(),
        )],
    });
    let _stop = StopDaemon(client.clone());

    // The first request finds no daemon and starts one; this process stays alive throughout.
    client.daemon_status().unwrap();

    let pid_file = env.layout().daemon_pid();
    wait_for_file(&pid_file);
    let pid: u32 = fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_ne!(
        parent_of(pid),
        std::process::id(),
        "the daemon is still a child of its client"
    );
    let daemon = Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
    assert_eq!(
        getsid(Some(daemon)).unwrap(),
        daemon,
        "the daemon is not the leader of its own session"
    );
}
