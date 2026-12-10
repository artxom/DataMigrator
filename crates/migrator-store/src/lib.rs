//! SQLite WAL persistence, zero-downgrade XChaCha20-Poly1305 CredentialVault,
//! endpoint-aware SHA-256 checkpoint signatures, Merge-Union index backup storage,
//! and enterprise banking operation audit logs.

pub mod store;
pub mod vault;

pub use store::*;
pub use vault::*;
