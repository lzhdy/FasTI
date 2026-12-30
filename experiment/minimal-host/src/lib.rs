//! Minimal survival host prototype for FasTI experiment.
//!
//! The host only supervises opaque processes, manages version artifacts and
//! records lifecycle/version facts. It does not implement observation,
//! decision or execution semantics, and it never grows its own authority.

pub mod facts;
pub mod handoff;
pub mod host;
pub mod state;
pub mod util;
pub mod worker;

pub use facts::{facts_entry, FactLog, JsonVal};
pub use handoff::handoff_entry;
pub use host::{ctl_entry, host_bin_entry, Host};
pub use worker::worker_entry;
