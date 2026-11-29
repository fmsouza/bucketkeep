//! Shared fixtures for the S3 client tests.

use std::sync::Arc;

use super::Server;
use crate::s3::{Config, Credentials, NoSleep, S3Client};
use crate::time::FixedClock;

pub(crate) const T0: u64 = 1_700_000_000_000;

pub(crate) fn client() -> (S3Client<Server>, Server, Arc<FixedClock>) {
    let clock = Arc::new(FixedClock::new(T0));
    let server = Server::new(clock.clone());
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
