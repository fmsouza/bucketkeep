//! Object operations.

use crate::encoding::percent;
use crate::http::{Headers, HttpRequest, HttpResponse, Method, Transport};
use crate::time::{Timestamp, parse_http_date, parse_iso8601};
use crate::xml::{self, Element};
use crate::{Error, Result};

use super::S3Client;
use super::client::{Call, Retry, header_value, set_content_md5, set_header, validate_key};

/// A PutObject request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PutObject {
    /// Key.
    pub key: String,
    /// Body.
    pub body: Vec<u8>,
    /// `Content-Type`.
    pub content_type: Option<String>,
    /// `Cache-Control`.
    pub cache_control: Option<String>,
    /// `Content-Encoding`.
    pub content_encoding: Option<String>,
    /// `Content-Disposition`.
    pub content_disposition: Option<String>,
    /// User metadata (`x-amz-meta-<name>`); names are lower-cased by S3.
    pub metadata: Vec<(String, String)>,
    /// Tags set at write time.
    pub tags: Vec<(String, String)>,
    /// `If-None-Match` (`*` writes only if the key is absent).
    pub if_none_match: Option<String>,
    /// `If-Match` (write only over this ETag).
    pub if_match: Option<String>,
    /// `x-amz-storage-class`.
    pub storage_class: Option<String>,
    /// `x-amz-server-side-encryption` (`AES256` or `aws:kms`).
    pub server_side_encryption: Option<String>,
    /// Canned ACL (`x-amz-acl`).
    pub acl: Option<String>,
}

impl PutObject {
    /// Put `body` at `key`.
    pub fn new(key: impl Into<String>, body: Vec<u8>) -> Self {
        Self {
            key: key.into(),
            body,
            ..Self::default()
        }
    }
}

/// What a write returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutObjectOutput {
    /// ETag of the new object, quoted as S3 sends it.
    pub etag: String,
    /// Version id, when the bucket is versioned.
    pub version_id: Option<String>,
}

/// A GetObject request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GetObject {
    /// Key.
    pub key: String,
    /// Inclusive byte range `(first, last)`; `None` for `last` means to the end.
    pub range: Option<(u64, Option<u64>)>,
    /// `If-Match`.
    pub if_match: Option<String>,
    /// `If-None-Match` (a match answers [`Error::NotModified`]).
    pub if_none_match: Option<String>,
    /// `If-Modified-Since`.
    pub if_modified_since: Option<Timestamp>,
    /// A specific version.
    pub version_id: Option<String>,
}

impl GetObject {
    /// Get the latest version of `key`.
    pub fn new(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            ..Self::default()
        }
    }
}

/// An object as read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetObjectOutput {
    /// Body (the requested range only, for range reads).
    pub body: Vec<u8>,
    /// ETag.
    pub etag: String,
    /// `Content-Type`.
    pub content_type: Option<String>,
    /// `Content-Range`, for range reads.
    pub content_range: Option<String>,
    /// `Last-Modified`.
    pub last_modified: Option<Timestamp>,
    /// User metadata.
    pub metadata: Vec<(String, String)>,
    /// Version id.
    pub version_id: Option<String>,
}

/// An object's metadata, from HeadObject.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadObjectOutput {
    /// Size in bytes.
    pub content_length: u64,
    /// ETag.
    pub etag: String,
    /// `Content-Type`.
    pub content_type: Option<String>,
    /// `Last-Modified`.
    pub last_modified: Option<Timestamp>,
    /// User metadata.
    pub metadata: Vec<(String, String)>,
    /// Version id.
    pub version_id: Option<String>,
}

/// What a single delete returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteObjectOutput {
    /// The version removed, or the delete marker's version.
    pub version_id: Option<String>,
    /// Whether a delete marker was created (or removed).
    pub delete_marker: bool,
}

/// One key a batch delete removed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletedObject {
    /// Key.
    pub key: String,
    /// Version removed, or the new delete marker's version.
    pub version_id: Option<String>,
    /// Whether a delete marker was created.
    pub delete_marker: bool,
}

/// One key a batch delete could not remove.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteFailure {
    /// Key.
    pub key: String,
    /// S3 error code.
    pub code: String,
    /// Message.
    pub message: String,
}

/// What a batch delete returns.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeleteObjectsOutput {
    /// Removed keys.
    pub deleted: Vec<DeletedObject>,
    /// Keys that failed.
    pub errors: Vec<DeleteFailure>,
}

/// A server-side copy within the bucket.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CopyObject {
    /// Source key.
    pub source_key: String,
    /// Source version.
    pub source_version_id: Option<String>,
    /// Destination key.
    pub dest_key: String,
    /// Replace content type and metadata with the two fields below instead of copying them.
    pub replace_metadata: bool,
    /// New `Content-Type`, when replacing.
    pub content_type: Option<String>,
    /// New user metadata, when replacing.
    pub metadata: Vec<(String, String)>,
    /// Copy only if the source ETag matches.
    pub source_if_match: Option<String>,
    /// Write only if the destination is absent (`*`).
    pub if_none_match: Option<String>,
}

impl CopyObject {
    /// Copy `source` to `dest`.
    pub fn new(source: impl Into<String>, dest: impl Into<String>) -> Self {
        Self {
            source_key: source.into(),
            dest_key: dest.into(),
            ..Self::default()
        }
    }
}

/// What a copy returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyObjectOutput {
    /// ETag of the new object.
    pub etag: String,
    /// Version id of the new object.
    pub version_id: Option<String>,
    /// When it was written.
    pub last_modified: Option<Timestamp>,
}

/// Largest batch DeleteObjects accepts.
pub(crate) const DELETE_BATCH: usize = 1000;

fn opt_header(req: &mut HttpRequest, name: &str, value: Option<&String>) -> Result<()> {
    match value {
        Some(v) => set_header(req, name, v),
        None => Ok(()),
    }
}

pub(crate) fn set_metadata(req: &mut HttpRequest, meta: &[(String, String)]) -> Result<()> {
    for (k, v) in meta {
        set_header(req, &format!("x-amz-meta-{}", k.to_ascii_lowercase()), v)?;
    }
    Ok(())
}

pub(crate) fn metadata_of(headers: &Headers) -> Vec<(String, String)> {
    headers
        .iter()
        .filter_map(|(k, v)| {
            k.to_ascii_lowercase()
                .strip_prefix("x-amz-meta-")
                .map(|m| (m.to_string(), v.to_string()))
        })
        .collect()
}

fn header(headers: &Headers, name: &str) -> Option<String> {
    headers.get(name).map(str::to_string)
}

fn last_modified(headers: &Headers) -> Option<Timestamp> {
    headers
        .get("last-modified")
        .and_then(|d| parse_http_date(d).ok())
}

pub(crate) fn tagging_doc(tags: &[(String, String)]) -> Vec<u8> {
    let mut set = Element::new("TagSet");
    for (k, v) in tags {
        set.push(
            Element::new("Tag")
                .with_child(Element::text_node("Key", k))
                .with_child(Element::text_node("Value", v)),
        );
    }
    let doc = Element::new("Tagging").with_child(set);
    doc.to_xml().into_bytes()
}

pub(crate) fn parse_tags(body: &[u8]) -> Result<Vec<(String, String)>> {
    let doc = xml::parse(body)?;
    let Some(set) = doc.child("TagSet") else {
        return Ok(Vec::new());
    };
    Ok(set
        .children_named("Tag")
        .map(|t| {
            (
                t.child_text("Key").unwrap_or_default(),
                t.child_text("Value").unwrap_or_default(),
            )
        })
        .collect())
}

pub(crate) fn parse_time(text: Option<String>) -> Option<Timestamp> {
    text.and_then(|t| parse_iso8601(&t).ok())
}

impl<T: Transport> S3Client<T> {
    fn object_request(&self, method: Method, key: &str) -> Result<HttpRequest> {
        validate_key(key)?;
        Ok(HttpRequest::new(method, self.object_url(key)))
    }

    fn object_sub(&self, method: Method, key: &str, sub: &str) -> Result<HttpRequest> {
        let mut req = self.object_request(method, key)?;
        req.url.query.push((sub.to_string(), String::new()));
        Ok(req)
    }

    /// Write an object.
    pub fn put_object(&mut self, put: PutObject) -> Result<PutObjectOutput> {
        let mut req = self.object_request(Method::Put, &put.key)?;
        opt_header(&mut req, "content-type", put.content_type.as_ref())?;
        opt_header(&mut req, "cache-control", put.cache_control.as_ref())?;
        opt_header(&mut req, "content-encoding", put.content_encoding.as_ref())?;
        opt_header(
            &mut req,
            "content-disposition",
            put.content_disposition.as_ref(),
        )?;
        opt_header(&mut req, "if-none-match", put.if_none_match.as_ref())?;
        opt_header(&mut req, "if-match", put.if_match.as_ref())?;
        opt_header(&mut req, "x-amz-storage-class", put.storage_class.as_ref())?;
        opt_header(
            &mut req,
            "x-amz-server-side-encryption",
            put.server_side_encryption.as_ref(),
        )?;
        opt_header(&mut req, "x-amz-acl", put.acl.as_ref())?;
        set_metadata(&mut req, &put.metadata)?;
        if !put.tags.is_empty() {
            let tagging = put
                .tags
                .iter()
                .map(|(k, v)| {
                    format!(
                        "{}={}",
                        percent::encode(k, false),
                        percent::encode(v, false)
                    )
                })
                .collect::<Vec<_>>()
                .join("&");
            req.headers.set("x-amz-tagging", tagging);
        }
        req.body = put.body;
        set_content_md5(&mut req);
        let resp = self.execute(Call::new("PutObject", &put.key, req))?;
        Ok(write_output(&resp))
    }

    /// Read an object (or a range of it).
    pub fn get_object(&mut self, get: GetObject) -> Result<GetObjectOutput> {
        let mut req = self.object_request(Method::Get, &get.key)?;
        if let Some((first, last)) = get.range {
            let spec = match last {
                Some(l) if l < first => {
                    return Err(Error::invalid("range", "last byte precedes first"));
                }
                Some(l) => format!("bytes={first}-{l}"),
                None => format!("bytes={first}-"),
            };
            req.headers.set("range", spec);
        }
        opt_header(&mut req, "if-match", get.if_match.as_ref())?;
        opt_header(&mut req, "if-none-match", get.if_none_match.as_ref())?;
        if let Some(t) = get.if_modified_since {
            req.headers.set("if-modified-since", t.http_date());
        }
        if let Some(v) = &get.version_id {
            req.url.query.push(("versionId".into(), v.clone()));
        }
        let resp = self.execute(Call::new("GetObject", &get.key, req))?;
        let h = &resp.headers;
        Ok(GetObjectOutput {
            etag: header(h, "etag").unwrap_or_default(),
            content_type: header(h, "content-type"),
            content_range: header(h, "content-range"),
            last_modified: last_modified(h),
            metadata: metadata_of(h),
            version_id: header(h, "x-amz-version-id"),
            body: resp.body,
        })
    }

    /// An object's metadata, or `None` if it does not exist.
    pub fn head_object(&mut self, key: &str) -> Result<Option<HeadObjectOutput>> {
        let req = self.object_request(Method::Head, key)?;
        match self.execute(Call::new("HeadObject", key, req)) {
            Ok(resp) => {
                let h = &resp.headers;
                Ok(Some(HeadObjectOutput {
                    content_length: h
                        .get("content-length")
                        .and_then(|l| l.parse().ok())
                        .unwrap_or(0),
                    etag: header(h, "etag").unwrap_or_default(),
                    content_type: header(h, "content-type"),
                    last_modified: last_modified(h),
                    metadata: metadata_of(h),
                    version_id: header(h, "x-amz-version-id"),
                }))
            }
            Err(Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Delete an object, or one version of it.
    pub fn delete_object(
        &mut self,
        key: &str,
        version_id: Option<&str>,
    ) -> Result<DeleteObjectOutput> {
        let mut req = self.object_request(Method::Delete, key)?;
        if let Some(v) = version_id {
            req.url.query.push(("versionId".into(), v.to_string()));
        }
        let resp = self.execute(Call::new("DeleteObject", key, req))?;
        Ok(DeleteObjectOutput {
            version_id: header(&resp.headers, "x-amz-version-id"),
            delete_marker: resp.headers.get("x-amz-delete-marker") == Some("true"),
        })
    }

    /// Delete many keys, in batches of 1000.
    pub fn delete_objects(&mut self, keys: &[&str]) -> Result<DeleteObjectsOutput> {
        let targets: Vec<(&str, Option<&str>)> = keys.iter().map(|k| (*k, None)).collect();
        self.delete_object_versions(&targets)
    }

    /// Delete many `(key, version)` pairs, in batches of 1000.
    pub fn delete_object_versions(
        &mut self,
        targets: &[(&str, Option<&str>)],
    ) -> Result<DeleteObjectsOutput> {
        let mut out = DeleteObjectsOutput::default();
        for batch in targets.chunks(DELETE_BATCH) {
            let mut doc = Element::new("Delete").with_child(Element::text_node("Quiet", "false"));
            for (key, version) in batch {
                validate_key(key)?;
                let mut o = Element::new("Object").with_child(Element::text_node("Key", *key));
                if let Some(v) = version {
                    o.push(Element::text_node("VersionId", *v));
                }
                doc.push(o);
            }
            let mut url = self.bucket_url();
            url.query.push(("delete".into(), String::new()));
            let mut req = HttpRequest::new(Method::Post, url).with_body(doc.to_xml().into_bytes());
            req.headers.set("content-type", "application/xml");
            set_content_md5(&mut req);
            let mut call = Call::new("DeleteObjects", "", req);
            call.retry = Retry::Safe;
            let resp = self.execute(call)?;
            let result = xml::parse(&resp.body)?;
            for d in result.children_named("Deleted") {
                let marker = d.child_text("DeleteMarker").as_deref() == Some("true");
                out.deleted.push(DeletedObject {
                    key: d.child_text("Key").unwrap_or_default(),
                    version_id: d
                        .child_text("DeleteMarkerVersionId")
                        .or_else(|| d.child_text("VersionId")),
                    delete_marker: marker,
                });
            }
            for e in result.children_named("Error") {
                out.errors.push(DeleteFailure {
                    key: e.child_text("Key").unwrap_or_default(),
                    code: e.child_text("Code").unwrap_or_default(),
                    message: e.child_text("Message").unwrap_or_default(),
                });
            }
        }
        Ok(out)
    }

    /// Copy an object within the bucket, server side (up to 5 GiB; larger sources need
    /// [`S3Client::upload_part_copy`]).
    pub fn copy_object(&mut self, copy: CopyObject) -> Result<CopyObjectOutput> {
        validate_key(&copy.source_key)?;
        let mut req = self.object_request(Method::Put, &copy.dest_key)?;
        let source = self.copy_source(&copy.source_key, copy.source_version_id.as_deref());
        req.headers.set("x-amz-copy-source", source);
        opt_header(
            &mut req,
            "x-amz-copy-source-if-match",
            copy.source_if_match.as_ref(),
        )?;
        opt_header(&mut req, "if-none-match", copy.if_none_match.as_ref())?;
        if copy.replace_metadata {
            req.headers.set("x-amz-metadata-directive", "REPLACE");
            opt_header(&mut req, "content-type", copy.content_type.as_ref())?;
            set_metadata(&mut req, &copy.metadata)?;
        }
        let mut call = Call::new("CopyObject", &copy.dest_key, req);
        call.error_in_body = true;
        let resp = self.execute(call)?;
        let doc = xml::parse(&resp.body)?;
        Ok(CopyObjectOutput {
            etag: doc.child_text("ETag").unwrap_or_default(),
            version_id: header(&resp.headers, "x-amz-version-id"),
            last_modified: parse_time(doc.child_text("LastModified")),
        })
    }

    /// Replace an object's tags.
    pub fn put_object_tagging(&mut self, key: &str, tags: &[(String, String)]) -> Result<()> {
        let mut req = self.object_sub(Method::Put, key, "tagging")?;
        req.body = tagging_doc(tags);
        set_content_md5(&mut req);
        self.execute(Call::new("PutObjectTagging", key, req))?;
        Ok(())
    }

    /// An object's tags.
    pub fn get_object_tagging(&mut self, key: &str) -> Result<Vec<(String, String)>> {
        let req = self.object_sub(Method::Get, key, "tagging")?;
        let resp = self.execute(Call::new("GetObjectTagging", key, req))?;
        parse_tags(&resp.body)
    }

    /// Remove an object's tags.
    pub fn delete_object_tagging(&mut self, key: &str) -> Result<()> {
        let req = self.object_sub(Method::Delete, key, "tagging")?;
        self.execute(Call::new("DeleteObjectTagging", key, req))?;
        Ok(())
    }

    /// An object's ETag and size, via GetObjectAttributes.
    pub fn get_object_attributes(&mut self, key: &str) -> Result<(String, u64)> {
        let mut req = self.object_sub(Method::Get, key, "attributes")?;
        req.headers
            .set("x-amz-object-attributes", "ETag,ObjectSize");
        let resp = self.execute(Call::new("GetObjectAttributes", key, req))?;
        let doc = xml::parse(&resp.body)?;
        let size = doc
            .child_text("ObjectSize")
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| Error::parse("GetObjectAttributes", "missing ObjectSize"))?;
        Ok((doc.child_text("ETag").unwrap_or_default(), size))
    }

    /// Set a canned ACL on an object (`private`, `public-read`, ...).
    pub fn put_object_acl(&mut self, key: &str, canned: &str) -> Result<()> {
        let mut req = self.object_sub(Method::Put, key, "acl")?;
        req.headers
            .set("x-amz-acl", header_value("canned acl", canned)?);
        self.execute(Call::new("PutObjectAcl", key, req))?;
        Ok(())
    }

    /// An object's ACL document (XML).
    pub fn get_object_acl(&mut self, key: &str) -> Result<String> {
        let req = self.object_sub(Method::Get, key, "acl")?;
        let resp = self.execute(Call::new("GetObjectAcl", key, req))?;
        Ok(String::from_utf8_lossy(&resp.body).into_owned())
    }
}

pub(crate) fn write_output(resp: &HttpResponse) -> PutObjectOutput {
    PutObjectOutput {
        etag: header(&resp.headers, "etag").unwrap_or_default(),
        version_id: header(&resp.headers, "x-amz-version-id"),
    }
}

#[cfg(test)]
#[path = "object_suites_test.rs"]
mod tests;
