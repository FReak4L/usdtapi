#![forbid(unsafe_code)]
//! `usdtapi`: Ultra-lean, high-performance Rust financial market and Iranian
//! USDT aggregation REST + SSE API.

pub mod convert;
pub mod domain;
pub mod jalali;
pub mod quality;

/// Crate semantic version compiled into the binary.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
