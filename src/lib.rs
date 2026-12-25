//! A look-aside cache with leases, after "Scaling Memcache at Facebook"
//! (NSDI 2013). The decisions are in DECISIONS.md.

pub mod cache;
pub mod client;
pub mod daemon;
pub mod herd;
pub mod local;
pub mod proto;
pub mod server;
pub mod store;
