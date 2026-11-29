//! The multipart suite, run against the in-memory server and against the folder backend.

use super::*;

#[path = "."]
mod memory {
    use super::*;
    use crate::testing::suite::MemServer as Server;

    #[allow(clippy::duplicate_mod, reason = "one suite, run against each server")]
    #[path = "test_support_test.rs"]
    mod test_support;

    #[allow(clippy::duplicate_mod, reason = "one suite, run against each server")]
    #[path = "multipart_test.rs"]
    mod suite;

    // What a plain folder cannot keep (see `DirBackend`).
    #[path = "multipart_mem_test.rs"]
    mod memory_only;
}

#[cfg(not(target_arch = "wasm32"))]
#[path = "."]
mod folder {
    use super::*;
    use crate::testing::suite::DirServer as Server;

    #[allow(clippy::duplicate_mod, reason = "one suite, run against each server")]
    #[path = "test_support_test.rs"]
    mod test_support;

    #[allow(clippy::duplicate_mod, reason = "one suite, run against each server")]
    #[path = "multipart_test.rs"]
    mod suite;
}
