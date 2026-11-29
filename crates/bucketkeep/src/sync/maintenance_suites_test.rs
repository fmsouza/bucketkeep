//! The maintenance suite, run against the in-memory server and against the folder backend.

use super::*;

#[path = "."]
mod memory {
    use super::*;
    use crate::testing::suite::MemServer as Server;

    #[allow(clippy::duplicate_mod, reason = "one suite, run against each server")]
    #[path = "maintenance_test.rs"]
    mod suite;
}

#[cfg(not(target_arch = "wasm32"))]
#[path = "."]
mod folder {
    use super::*;
    use crate::testing::suite::DirServer as Server;

    #[allow(clippy::duplicate_mod, reason = "one suite, run against each server")]
    #[path = "maintenance_test.rs"]
    mod suite;
}
