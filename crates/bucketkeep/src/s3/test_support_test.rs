//! Shared fixtures for the S3 client tests.

use std::sync::Arc;

use super::{Config, Credentials, NoSleep, S3Client};
use crate::testing::MemoryS3;
use crate::time::FixedClock;

pub(crate) const T0: u64 = 1_700_000_000_000;

pub(crate) fn client() -> (S3Client<MemoryS3>, MemoryS3, Arc<FixedClock>) {
    let clock = Arc::new(FixedClock::new(T0));
    let server = MemoryS3::new(clock.clone());
    server.add_credentials("ak", "sk");
    server.create_bucket("bkt");
    let config = Config::new(
        "client-1",
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    let c =
        S3Client::with_clock(config, server.clone(), clock.clone()).with_sleeper(Box::new(NoSleep));
    (c, server, clock)
}
