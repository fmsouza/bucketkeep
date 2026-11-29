//! Finding the namespaces in a bucket.

use crate::http::Transport;
use crate::s3::{ListObjectsV2, S3Client};
use crate::sync::LogicalPath;
use crate::{Error, Result};

/// How many directory levels below the root prefix are searched.
pub const MAX_DEPTH: usize = 16;

/// The namespaces under `root_prefix`: every prefix that holds a `.bucketkeep/format.json`,
/// as the `prefix` a replica opens (no trailing slash; `""` is the bucket root), sorted.
///
/// `root_prefix` is a directory prefix (`""`, `"team"` and `"team/"` are all accepted). It
/// is searched with one delimiter listing per directory, so the cost follows the number of
/// directories, not of objects, and each listing follows its continuation tokens.
///
/// Nested namespaces are not reported: once a directory is a namespace everything below it,
/// including a `.bucketkeep` folder in a subdirectory, is that namespace's own content, so
/// the search does not descend into it. The search goes at most [`MAX_DEPTH`] directories
/// below the root. Encrypted namespaces are found like any other (`format.json` is plain).
pub fn namespaces<T: Transport>(s3: &mut S3Client<T>, root_prefix: &str) -> Result<Vec<String>> {
    let root = root_prefix.trim_end_matches('/');
    let dir = if root.is_empty() {
        String::new()
    } else {
        LogicalPath::new(root)?;
        format!("{root}/")
    };
    let mut found = Vec::new();
    scan(s3, &dir, 0, &mut found)?;
    found.sort();
    Ok(found)
}

fn scan<T: Transport>(
    s3: &mut S3Client<T>,
    dir: &str,
    depth: usize,
    found: &mut Vec<String>,
) -> Result<()> {
    let marker = format!("{dir}.bucketkeep/");
    let children = child_dirs(s3, dir)?;
    if children.contains(&marker) && has_format(s3, &marker)? {
        found.push(dir.trim_end_matches('/').to_string());
        return Ok(());
    }
    if depth >= MAX_DEPTH {
        return Ok(());
    }
    for child in children {
        if child != marker {
            scan(s3, &child, depth + 1, found)?;
        }
    }
    Ok(())
}

/// The immediate subdirectories of `dir` (as full prefixes ending in `/`).
fn child_dirs<T: Transport>(s3: &mut S3Client<T>, dir: &str) -> Result<Vec<String>> {
    let mut req = ListObjectsV2 {
        prefix: dir.to_string(),
        delimiter: Some("/".into()),
        ..ListObjectsV2::default()
    };
    let mut out = Vec::new();
    loop {
        let page = s3.list_objects_v2(&req)?;
        out.extend(page.common_prefixes);
        match page.next_continuation_token {
            Some(t) if page.is_truncated => {
                if req.continuation_token.as_deref() == Some(t.as_str()) {
                    return Err(Error::parse(
                        "ListObjectsV2",
                        "continuation token did not advance",
                    ));
                }
                req.continuation_token = Some(t);
            }
            _ => return Ok(out),
        }
    }
}

fn has_format<T: Transport>(s3: &mut S3Client<T>, marker: &str) -> Result<bool> {
    let key = format!("{marker}format.json");
    let page = s3.list_objects_v2(&ListObjectsV2 {
        prefix: key.clone(),
        max_keys: Some(1),
        ..ListObjectsV2::default()
    })?;
    Ok(page.objects.iter().any(|o| o.key == key))
}

#[cfg(test)]
#[path = "namespace_suites_test.rs"]
mod tests;
