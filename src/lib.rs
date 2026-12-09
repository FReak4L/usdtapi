#![forbid(unsafe_code)]
//! `usdtapi`: Ultra-lean, high-performance Rust financial market and Iranian
//! USDT aggregation REST + SSE API.

pub mod alerts;
#[cfg(feature = "server")]
pub mod api;
pub mod catalog;
pub mod config;
pub mod convert;
pub mod domain;
pub mod jalali;
#[cfg(feature = "server")]
pub mod poller;
pub mod quality;
pub mod sources;
#[cfg(feature = "server")]
pub mod storage;

/// Crate semantic version compiled into the binary.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
