//! Upstream JSON-RPC providers, tried in preference order
//!
//! [`pool`] moves each request down the list as upstreams fail it,
//! [`member`] is one provider with its key, cool-off, cap and permits,
//! [`health`] judges whether one provider serves one route, [`checks`]
//! tests a provider that isn't serving and reads tips, [`tip`] turns tip
//! readings into the chain tip, and [`route`] sorts calls into the kinds
//! that are limited and judged apart.

pub mod checks;
pub mod health;
pub mod member;
pub mod pool;
pub mod progress;
pub mod route;
pub mod tip;
