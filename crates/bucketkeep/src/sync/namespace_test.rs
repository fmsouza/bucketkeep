use std::sync::Arc;

use super::*;
use crate::http::Method;
use crate::s3::{Config, Credentials, S3Client};
use crate::sync::{MemoryStateStore, Replica, ReplicaOptions};
use crate::testing::MemoryS3;
use crate::time::FixedClock;

struct Net {
    server: MemoryS3,
    clock: Arc<FixedClock>,
}

fn net() -> Net {
    let clock = Arc::new(FixedClock::new(1_764_400_000_000));
    let server = MemoryS3::new(clock.clone());
    server.add_credentials("ak", "sk");
    server.create_bucket("bkt");
    Net { server, clock }
}

fn client(net: &Net) -> S3Client<MemoryS3> {
    let config = Config::new(
        "c",
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    S3Client::with_clock(config, net.server.clone(), net.clock.clone())
}

fn create(net: &Net, prefix: &str) {
    let opts = ReplicaOptions {
        prefix: prefix.into(),
        ..ReplicaOptions::default()
    };
    Replica::open(client(net), opts, MemoryStateStore::new()).unwrap();
}

fn found(net: &Net, root: &str) -> Vec<String> {
    namespaces(&mut client(net), root).unwrap()
}

#[test]
fn lists_namespaces_when_they_sit_under_the_root() {
    // Arrange
    let net = net();
    create(&net, "team/b");
    create(&net, "team/a");
    net.server
        .insert("bkt", "team/plain/file.txt", b"x".to_vec());
    net.server.insert("bkt", "other/c/file.txt", b"x".to_vec());
    // Act
    let under_team = found(&net, "team/");
    // Assert
    assert_eq!(under_team, vec!["team/a", "team/b"]);
}

#[test]
fn accepts_root_without_trailing_slash_when_listing() {
    // Arrange
    let net = net();
    create(&net, "team/a");
    // Act
    let with = found(&net, "team/");
    let without = found(&net, "team");
    // Assert
    assert_eq!(with, without);
}

#[test]
fn finds_namespace_at_bucket_root_when_root_prefix_is_empty() {
    // Arrange
    let net = net();
    create(&net, "");
    // Act
    let all = found(&net, "");
    // Assert
    assert_eq!(all, vec![""]);
}

#[test]
fn finds_namespaces_at_any_depth_when_no_namespace_encloses_them() {
    // Arrange
    let net = net();
    create(&net, "x/y/z/deep");
    create(&net, "top");
    // Act
    let all = found(&net, "");
    // Assert
    assert_eq!(all, vec!["top", "x/y/z/deep"]);
}

#[test]
fn skips_nested_namespace_when_an_outer_namespace_holds_it() {
    // Arrange
    let net = net();
    create(&net, "outer");
    create(&net, "outer/inner");
    // Act
    let all = found(&net, "");
    // Assert
    assert_eq!(all, vec!["outer"]);
}

#[test]
fn ignores_directory_when_bucketkeep_folder_has_no_format_file() {
    // Arrange
    let net = net();
    net.server
        .insert("bkt", "half/.bucketkeep/journal/c/1.json", b"{}".to_vec());
    create(&net, "whole");
    // Act
    let all = found(&net, "");
    // Assert
    assert_eq!(all, vec!["whole"]);
}

#[test]
fn follows_every_page_when_listing_is_truncated() {
    // Arrange
    let net = net();
    for i in 0..1100 {
        let key = format!("many/n{i:04}/.bucketkeep/format.json");
        net.server.insert("bkt", &key, br#"{"format":1}"#.to_vec());
    }
    // Act
    let all = found(&net, "many/");
    // Assert
    assert_eq!(all.len(), 1100);
    assert_eq!(all.first().map(String::as_str), Some("many/n0000"));
}

#[test]
fn lists_with_delimiter_when_looking_for_namespaces() {
    // Arrange
    let net = net();
    create(&net, "team/a");
    for i in 0..50 {
        net.server
            .insert("bkt", &format!("team/plain/f{i}"), b"x".to_vec());
    }
    net.server.clear_requests();
    // Act
    let _ = found(&net, "team/");
    // Assert
    let gets = net
        .server
        .requests()
        .iter()
        .filter(|r| r.method == Method::Get && r.query.iter().any(|(k, _)| k == "list-type"))
        .count();
    assert!(gets <= 6, "{gets} listings");
}

#[test]
fn rejects_root_when_it_is_not_a_valid_prefix() {
    // Arrange
    let net = net();
    // Act
    let res = namespaces(&mut client(&net), "../up");
    // Assert
    assert!(matches!(res, Err(Error::InvalidInput { .. })), "{res:?}");
}
