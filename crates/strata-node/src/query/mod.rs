//! Phase 5 query extensions: live queries (`Watch` with `ENTERED`/`UPDATED`/`LEFT`),
//! time-travel `as_of` / `History` reads, and server-side `Aggregate` pushdown.

pub mod aggregate;
pub mod history;
pub mod watch;
