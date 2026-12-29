//! `workgrid`: a tiny, provider-agnostic coordinator/worker job grid.
//!
//! A **coordinator** owns a list of *units* — each a shell command that does
//! one slice of work. **Workers** connect over TCP (token-authenticated), pull
//! the next pending unit, run it, and stream output lines back. The
//! coordinator appends every unit's output to its own log file and re-queues
//! units whose worker disconnects; units that fail more than `max_attempts`
//! times are marked failed.
//!
//! Nothing here knows about hosting providers or specific workloads.
//!
//! # Job file
//!
//! ```json
//! {
//!   "name": "example",
//!   "units": [
//!     {"id": "u0", "cmd": "echo hello"},
//!     {"id": "u1", "cmd": "sleep 1; echo world"}
//!   ]
//! }
//! ```
//!
//! # Protocol
//!
//! Newline-delimited JSON objects over TCP.
//!
//! Worker → coordinator:
//! `{"t":"hello","token":"…","name":"host#0"}`,
//! `{"t":"get"}`, `{"t":"out","id":"u0","line":"…"}`,
//! `{"t":"exit","id":"u0","code":0}`, `{"t":"beat"}`.
//!
//! Coordinator → worker:
//! `{"t":"welcome","job":"example"}`, `{"t":"deny","msg":"bad token"}`,
//! `{"t":"unit","id":"u0","cmd":"…"}`, `{"t":"idle"}`, `{"t":"stop"}`.
//!
//! Transport is plain TCP: run it on a private network or inside a tunnel; the
//! shared token is the only application-level authentication.

pub mod coord;
pub mod proto;
pub mod worker;
