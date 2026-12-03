//! Core domain types, action hashing, configuration, and protocol contracts for Cachette v2.
//!
//! This crate is pure: it performs no network access and spawns no jobs. The only I/O it does is
//! reading configuration files and probing the host in [`config::HostConfig::default_detected`].

pub mod action;
pub mod auth;
pub mod config;
pub mod duration;
pub mod error;
pub mod key;
pub mod protocol;
