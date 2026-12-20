//! Crate version and default `User-Agent` constants.

/// Crate version reported in `User-Agent`.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Default HTTP `User-Agent` header value recorded in `system.client_connections`.
pub const DEFAULT_USER_AGENT: &str = concat!("coordinatordb-rs/", env!("CARGO_PKG_VERSION"));
