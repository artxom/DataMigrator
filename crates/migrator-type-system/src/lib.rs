//! Star-topology CanonicalType parser/renderer, heterogeneous SQL dialect helpers,
//! visual column alignment, and cross-database Schema Diff generator.

pub mod dialect;
pub mod diff;
pub mod mapper;

pub use dialect::*;
pub use diff::*;
pub use mapper::*;
