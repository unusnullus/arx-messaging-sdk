//! AM-1809 — Arx bridge over signalapp/libsignal (`libsignal-protocol`).
//!
//! `api` is the surface flutter_rust_bridge exposes to Dart; `store` holds the
//! snapshot stores that turn libsignal's store callbacks into a change set.

pub mod api;
mod clock;
mod error;
#[cfg(feature = "frb")]
mod frb_generated;
mod store;
