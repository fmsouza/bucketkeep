//! The HTTP model bucketkeep speaks, and the [`Transport`] seam that moves bytes.

mod headers;
mod transport;
mod url;

#[cfg(all(feature = "std-transport", not(target_arch = "wasm32")))]
pub mod std_transport;

pub use headers::Headers;
#[cfg(all(feature = "std-transport", not(target_arch = "wasm32")))]
pub use std_transport::{StdTransport, StdTransportOptions};
pub use transport::{HttpRequest, HttpResponse, Method, Transport};
pub use url::{Scheme, Url};
