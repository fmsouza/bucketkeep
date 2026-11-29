//! Listing objects (v2 and v1) and object versions.

use crate::encoding::percent;
use crate::http::{HttpRequest, Method, Transport};
use crate::time::Timestamp;
use crate::xml::{self, Element};
use crate::{Error, Result};

use super::S3Client;
use super::client::Call;
use super::object::parse_time;

/// A ListObjectsV2 request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListObjectsV2 {
    /// Only keys starting with this.
    pub prefix: String,
    /// Group keys by this separator into common prefixes.
    pub delimiter: Option<String>,
    /// Start after this key.
    pub start_after: Option<String>,
    /// Continue a previous page.
    pub continuation_token: Option<String>,
    /// Page size (S3 caps it at 1000).
    pub max_keys: Option<u32>,
}

/// One object in a listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectSummary {
    /// Key.
    pub key: String,
    /// Size in bytes.
    pub size: u64,
    /// ETag.
    pub etag: String,
    /// Last write.
    pub last_modified: Option<Timestamp>,
    /// Storage class.
    pub storage_class: Option<String>,
}

/// One page of a listing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListPage {
    /// Objects on this page.
    pub objects: Vec<ObjectSummary>,
    /// Common prefixes (with a delimiter).
    pub common_prefixes: Vec<String>,
    /// Whether more pages follow.
    pub is_truncated: bool,
    /// Where the next page starts: the continuation token (v2) or marker (v1).
    pub next_continuation_token: Option<String>,
}

/// One version (or delete marker) of an object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectVersion {
    /// Key.
    pub key: String,
    /// Version id (`null` for writes made before versioning).
    pub version_id: String,
    /// Whether this is the current version.
    pub is_latest: bool,
    /// Whether this entry is a delete marker.
    pub delete_marker: bool,
    /// ETag (none for delete markers).
    pub etag: Option<String>,
    /// Size (0 for delete markers).
    pub size: u64,
    /// When it was written.
    pub last_modified: Option<Timestamp>,
}

/// One page of ListObjectVersions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VersionsPage {
    /// Versions and delete markers, newest first within a key.
    pub versions: Vec<ObjectVersion>,
    /// Whether more pages follow.
    pub is_truncated: bool,
    /// Key marker for the next page.
    pub next_key_marker: Option<String>,
    /// Version marker for the next page.
    pub next_version_id_marker: Option<String>,
}

/// Decodes keys when the server honoured `encoding-type=url`.
struct KeyDecoder(bool);

impl KeyDecoder {
    fn of(doc: &Element) -> Self {
        Self(doc.child_text("EncodingType").as_deref() == Some("url"))
    }

    fn key(&self, raw: Option<String>) -> Result<String> {
        let raw = raw.unwrap_or_default();
        if self.0 {
            // `+` is a space in this encoding.
            percent::decode(&raw.replace('+', "%20"))
        } else {
            Ok(raw)
        }
    }
}

fn summary(dec: &KeyDecoder, e: &Element) -> Result<ObjectSummary> {
    Ok(ObjectSummary {
        key: dec.key(e.child_text("Key"))?,
        size: e
            .child_text("Size")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0),
        etag: e.child_text("ETag").unwrap_or_default(),
        last_modified: parse_time(e.child_text("LastModified")),
        storage_class: e.child_text("StorageClass"),
    })
}

fn page_of(body: &[u8]) -> Result<(ListPage, KeyDecoder, Element)> {
    let doc = xml::parse(body)?;
    let dec = KeyDecoder::of(&doc);
    let mut page = ListPage {
        is_truncated: doc.child_text("IsTruncated").as_deref() == Some("true"),
        ..ListPage::default()
    };
    for c in doc.children_named("Contents") {
        page.objects.push(summary(&dec, c)?);
    }
    for p in doc.children_named("CommonPrefixes") {
        page.common_prefixes.push(dec.key(p.child_text("Prefix"))?);
    }
    Ok((page, dec, doc))
}

impl<T: Transport> S3Client<T> {
    /// One page of ListObjectsV2.
    pub fn list_objects_v2(&mut self, req: &ListObjectsV2) -> Result<ListPage> {
        let mut url = self.bucket_url();
        url.query.push(("list-type".into(), "2".into()));
        url.query.push(("encoding-type".into(), "url".into()));
        url.query.push(("prefix".into(), req.prefix.clone()));
        if let Some(d) = &req.delimiter {
            url.query.push(("delimiter".into(), d.clone()));
        }
        if let Some(s) = &req.start_after {
            url.query.push(("start-after".into(), s.clone()));
        }
        if let Some(t) = &req.continuation_token {
            url.query.push(("continuation-token".into(), t.clone()));
        }
        if let Some(m) = req.max_keys {
            url.query.push(("max-keys".into(), m.min(1000).to_string()));
        }
        let resp = self.execute(Call::new(
            "ListObjectsV2",
            "",
            HttpRequest::new(Method::Get, url),
        ))?;
        let (mut page, _, doc) = page_of(&resp.body)?;
        page.next_continuation_token = doc.child_text("NextContinuationToken");
        if page.is_truncated && page.next_continuation_token.is_none() {
            return Err(Error::parse(
                "ListObjectsV2",
                "truncated page without a continuation token",
            ));
        }
        Ok(page)
    }

    /// Every object under `prefix` (after `start_after`), following continuation tokens.
    pub fn list_all(
        &mut self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ObjectSummary>> {
        let mut req = ListObjectsV2 {
            prefix: prefix.to_string(),
            start_after: start_after.map(str::to_string),
            ..ListObjectsV2::default()
        };
        let mut out = Vec::new();
        loop {
            let page = self.list_objects_v2(&req)?;
            out.extend(page.objects);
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

    /// One page of the original ListObjects.
    pub fn list_objects_v1(
        &mut self,
        prefix: &str,
        marker: Option<&str>,
        max_keys: u32,
    ) -> Result<ListPage> {
        let mut url = self.bucket_url();
        url.query.push(("encoding-type".into(), "url".into()));
        url.query.push(("prefix".into(), prefix.to_string()));
        if let Some(m) = marker {
            url.query.push(("marker".into(), m.to_string()));
        }
        url.query
            .push(("max-keys".into(), max_keys.clamp(1, 1000).to_string()));
        let resp = self.execute(Call::new(
            "ListObjects",
            "",
            HttpRequest::new(Method::Get, url),
        ))?;
        let (mut page, dec, doc) = page_of(&resp.body)?;
        if page.is_truncated {
            page.next_continuation_token = match doc.child_text("NextMarker") {
                Some(m) => Some(dec.key(Some(m))?),
                None => page.objects.last().map(|o| o.key.clone()),
            };
        }
        Ok(page)
    }

    /// One page of ListObjectVersions.
    pub fn list_object_versions(
        &mut self,
        prefix: &str,
        key_marker: Option<&str>,
        version_id_marker: Option<&str>,
        max_keys: u32,
    ) -> Result<VersionsPage> {
        let mut url = self.bucket_url();
        url.query.push(("versions".into(), String::new()));
        url.query.push(("encoding-type".into(), "url".into()));
        url.query.push(("prefix".into(), prefix.to_string()));
        if let Some(k) = key_marker {
            url.query.push(("key-marker".into(), k.to_string()));
        }
        if let Some(v) = version_id_marker {
            url.query.push(("version-id-marker".into(), v.to_string()));
        }
        url.query
            .push(("max-keys".into(), max_keys.clamp(1, 1000).to_string()));
        let resp = self.execute(Call::new(
            "ListObjectVersions",
            "",
            HttpRequest::new(Method::Get, url),
        ))?;
        let doc = xml::parse(&resp.body)?;
        let dec = KeyDecoder::of(&doc);
        let mut page = VersionsPage {
            is_truncated: doc.child_text("IsTruncated").as_deref() == Some("true"),
            next_key_marker: match doc.child_text("NextKeyMarker") {
                Some(k) => Some(dec.key(Some(k))?),
                None => None,
            },
            next_version_id_marker: doc.child_text("NextVersionIdMarker"),
            ..VersionsPage::default()
        };
        for e in doc.elements() {
            let marker = match e.name.as_str() {
                "Version" => false,
                "DeleteMarker" => true,
                _ => continue,
            };
            page.versions.push(ObjectVersion {
                key: dec.key(e.child_text("Key"))?,
                version_id: e.child_text("VersionId").unwrap_or_else(|| "null".into()),
                is_latest: e.child_text("IsLatest").as_deref() == Some("true"),
                delete_marker: marker,
                etag: e.child_text("ETag"),
                size: e
                    .child_text("Size")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0),
                last_modified: parse_time(e.child_text("LastModified")),
            });
        }
        Ok(page)
    }

    /// Every version and delete marker under `prefix`.
    pub fn list_all_versions(&mut self, prefix: &str) -> Result<Vec<ObjectVersion>> {
        let mut out = Vec::new();
        let (mut key, mut vid): (Option<String>, Option<String>) = (None, None);
        loop {
            let page = self.list_object_versions(prefix, key.as_deref(), vid.as_deref(), 1000)?;
            out.extend(page.versions);
            if !page.is_truncated {
                return Ok(out);
            }
            if page.next_key_marker.is_none()
                || (page.next_key_marker == key && page.next_version_id_marker == vid)
            {
                return Err(Error::parse(
                    "ListObjectVersions",
                    "markers did not advance",
                ));
            }
            key = page.next_key_marker;
            vid = page.next_version_id_marker;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::s3::test_support::client;
    use crate::s3::{PutObject, VersioningStatus};

    fn put(c: &mut crate::s3::S3Client<crate::testing::MemoryS3>, k: &str) {
        c.put_object(PutObject::new(k, b"x".to_vec())).unwrap();
    }

    #[test]
    fn lists_every_key_when_listing_spans_many_pages() {
        // Arrange
        let (mut c, _, _) = client();
        for i in 0..2500 {
            put(&mut c, &format!("p/{i:05}"));
        }
        put(&mut c, "q/outside");
        // Act
        let all = c.list_all("p/", None).unwrap();
        // Assert
        assert_eq!(all.len(), 2500);
        assert_eq!(all[0].key, "p/00000");
        assert_eq!(all[2499].key, "p/02499");
        assert_eq!(all[0].size, 1);
    }

    #[test]
    fn starts_after_key_when_resuming_a_listing() {
        // Arrange
        let (mut c, _, _) = client();
        for k in ["j/1", "j/2", "j/3"] {
            put(&mut c, k);
        }
        // Act
        let rest = c.list_all("j/", Some("j/1")).unwrap();
        // Assert
        let keys: Vec<&str> = rest.iter().map(|o| o.key.as_str()).collect();
        assert_eq!(keys, ["j/2", "j/3"]);
    }

    #[test]
    fn returns_common_prefixes_when_delimiter_is_set() {
        // Arrange
        let (mut c, _, _) = client();
        for k in ["root/a/1", "root/b/1", "root/file"] {
            put(&mut c, k);
        }
        let req = ListObjectsV2 {
            prefix: "root/".into(),
            delimiter: Some("/".into()),
            ..ListObjectsV2::default()
        };
        // Act
        let page = c.list_objects_v2(&req).unwrap();
        // Assert
        assert_eq!(page.common_prefixes, ["root/a/", "root/b/"]);
        assert_eq!(page.objects.len(), 1);
        assert!(!page.is_truncated);
    }

    #[test]
    fn pages_with_marker_when_listing_v1() {
        // Arrange
        let (mut c, _, _) = client();
        for k in ["a", "b", "c"] {
            put(&mut c, k);
        }
        // Act
        let page = c.list_objects_v1("", Some("a"), 10).unwrap();
        // Assert
        let keys: Vec<&str> = page.objects.iter().map(|o| o.key.as_str()).collect();
        assert_eq!(keys, ["b", "c"]);
    }

    #[test]
    fn decodes_keys_when_server_url_encodes_listing() {
        // Arrange
        let doc = b"<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated><Contents><Key>a+b%2Fc%0A.txt</Key><Size>3</Size></Contents><CommonPrefixes><Prefix>dir%20x/</Prefix></CommonPrefixes></ListBucketResult>";
        // Act
        let (page, _, _) = page_of(doc).unwrap();
        // Assert
        assert_eq!(page.objects[0].key, "a b/c\n.txt");
        assert_eq!(page.common_prefixes, ["dir x/"]);
    }

    #[test]
    fn lists_versions_and_markers_when_bucket_is_versioned() {
        // Arrange
        let (mut c, _, _) = client();
        c.put_bucket_versioning(VersioningStatus::Enabled).unwrap();
        put(&mut c, "k");
        put(&mut c, "k");
        c.delete_object("k", None).unwrap();
        // Act
        let page = c.list_object_versions("k", None, None, 100).unwrap();
        // Assert
        assert_eq!(page.versions.len(), 3);
        assert!(page.versions[0].delete_marker);
        assert!(page.versions[0].is_latest);
        assert!(
            page.versions
                .iter()
                .skip(1)
                .all(|v| !v.delete_marker && !v.is_latest)
        );
    }
}
