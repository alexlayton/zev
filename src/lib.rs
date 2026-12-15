//! zev library surface.
//!
//! Only the transport-agnostic proxying core lives here, so it can be tested
//! without a tailnet. The CLI (including the Tailscale integration) is in
//! `main.rs`.

pub mod passthrough;
pub mod proxy;
