//! bucketkeep compiled to WebAssembly, behind a JSON-over-linear-memory ABI.

#[cfg(target_arch = "wasm32")]
pub mod abi;
pub mod api;

pub use api::{Api, Host, request_to_json, response_from_json};
