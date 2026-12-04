//! Core domain types, action hashing, configuration, and protocol contracts for Cachette.
//!
//! This crate is pure: it performs no network access and spawns no child processes. The only
//! OS interaction is reading `cachette.toml` and reading the machine hostname via `uname`.

pub mod action;
pub mod auth;
pub mod config;
pub mod duration;
pub mod error;
pub mod key;
pub mod protocol;
