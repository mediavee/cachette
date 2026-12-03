//! End-to-end tests: real daemons, real guardians, real processes, no fixed port, all in
//! temporary directories.
//!
//! The modules are `cfg(test)` so that clippy's `allow-unwrap-in-tests` covers the helpers.

#[cfg(test)]
mod common;
#[cfg(test)]
mod crash;
#[cfg(test)]
mod daemon_spawn;
#[cfg(test)]
mod environment;
#[cfg(test)]
mod flaky;
#[cfg(test)]
mod guardian_start;
#[cfg(test)]
mod outputs;
#[cfg(test)]
mod remote;
#[cfg(test)]
mod snapshot_aba;
#[cfg(test)]
mod supersede;
#[cfg(test)]
mod wait_attach;
