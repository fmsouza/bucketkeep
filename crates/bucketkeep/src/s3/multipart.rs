//! Multipart uploads, and `upload`, which picks single or multipart by size.

use crate::crypto::md5::md5;
use crate::encoding::hex;
use crate::http::{HttpRequest, Method, Transport};
use crate::time::Timestamp;
use crate::xml::{self, Element};
use crate::{Error, Result};

use super::client::{Call, Retry, set_content_md5, set_header, validate_key};
use super::object::{parse_time, set_metadata, write_output};
use super::{PutObject, PutObjectOutput, S3Client};

/// Most parts one upload may have.
pub(crate) const MAX_PARTS: usize = 10_000;

/// How [`S3Client::upload`] writes, and what a multipart upload is created with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadOptions {
    /// Bodies larger than this go multipart, in parts of this size. Real S3 needs at least
    /// 5 MiB for every part but the last.
    pub part_size: usize,
    /// `Content-Type`.
    pub content_type: Option<String>,
    /// User metadata.
    pub metadata: Vec<(String, String)>,
    /// `If-None-Match` on the final write (`*`: only if absent).
    pub if_none_match: Option<String>,
}

impl Default for UploadOptions {
    fn default() -> Self {
        Self {
            part_size: 8 * 1024 * 1024,
            content_type: None,
            metadata: Vec::new(),
            if_none_match: None,
        }
    }
}

/// A part to assemble on completion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedPart {
    /// 1-based part number.
    pub part_number: u32,
    /// ETag UploadPart returned.
    pub etag: String,
}

/// A part already uploaded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartInfo {
    /// Part number.
    pub part_number: u32,
    /// ETag.
    pub etag: String,
    /// Size.
    pub size: u64,
}

/// An upload in progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadInfo {
    /// Key.
    pub key: String,
    /// Upload id.
    pub upload_id: String,
    /// When it started.
    pub initiated: Option<Timestamp>,
}

/// The ETag S3 gives an object joined from `parts`: the MD5 of their MD5s, then `-` and their
/// count. `None` when a part's ETag is not a plain MD5 (encrypted uploads).
fn multipart_etag(parts: &[CompletedPart]) -> Option<String> {
    let mut digests = Vec::with_capacity(parts.len() * 16);
    for p in parts {
        let digest = hex::decode(p.etag.trim_matches('"')).ok()?;
        if digest.len() != 16 {
            return None;
        }
        digests.extend_from_slice(&digest);
    }
    Some(format!("{}-{}", hex::encode(&md5(&digests)), parts.len()))
}

fn check_part_number(n: u32) -> Result<()> {
    if (1..=MAX_PARTS as u32).contains(&n) {
        Ok(())
    } else {
        Err(Error::invalid("part number", "must be 1 to 10000"))
    }
}

impl<T: Transport> S3Client<T> {
    fn upload_request(&self, method: Method, key: &str, upload_id: &str) -> Result<HttpRequest> {
        validate_key(key)?;
        if upload_id.is_empty() {
            return Err(Error::invalid("upload id", "must not be empty"));
        }
        let mut url = self.object_url(key);
        url.query.push(("uploadId".into(), upload_id.to_string()));
        Ok(HttpRequest::new(method, url))
    }

    /// Start a multipart upload; returns its id.
    pub fn create_multipart_upload(&mut self, key: &str, opts: &UploadOptions) -> Result<String> {
        validate_key(key)?;
        let mut url = self.object_url(key);
        url.query.push(("uploads".into(), String::new()));
        let mut req = HttpRequest::new(Method::Post, url);
        if let Some(ct) = &opts.content_type {
            set_header(&mut req, "content-type", ct)?;
        }
        set_metadata(&mut req, &opts.metadata)?;
        let mut call = Call::new("CreateMultipartUpload", key, req);
        // a repeat after a lost answer leaves at most an upload with no parts behind
        call.retry = Retry::Safe;
        let resp = self.execute(call)?;
        xml::parse(&resp.body)?
            .child_text("UploadId")
            .filter(|id| !id.is_empty())
            .ok_or_else(|| Error::parse("CreateMultipartUpload", "no UploadId"))
    }

    /// Upload one part; returns its ETag.
    pub fn upload_part(
        &mut self,
        key: &str,
        upload_id: &str,
        part_number: u32,
        body: Vec<u8>,
    ) -> Result<String> {
        check_part_number(part_number)?;
        let mut req = self.upload_request(Method::Put, key, upload_id)?;
        req.url
            .query
            .push(("partNumber".into(), part_number.to_string()));
        req.body = body;
        set_content_md5(&mut req);
        let resp = self.execute(Call::new("UploadPart", key, req))?;
        resp.headers
            .get("etag")
            .map(str::to_string)
            .ok_or_else(|| Error::parse("UploadPart", "no ETag"))
    }

    /// Copy a byte range (inclusive) of another key in the bucket into one part.
    pub fn upload_part_copy(
        &mut self,
        key: &str,
        upload_id: &str,
        part_number: u32,
        source_key: &str,
        range: Option<(u64, u64)>,
    ) -> Result<String> {
        check_part_number(part_number)?;
        validate_key(source_key)?;
        let mut req = self.upload_request(Method::Put, key, upload_id)?;
        req.url
            .query
            .push(("partNumber".into(), part_number.to_string()));
        req.headers
            .set("x-amz-copy-source", self.copy_source(source_key, None));
        if let Some((first, last)) = range {
            if last < first {
                return Err(Error::invalid("range", "last byte precedes first"));
            }
            req.headers
                .set("x-amz-copy-source-range", format!("bytes={first}-{last}"));
        }
        let mut call = Call::new("UploadPartCopy", key, req);
        call.error_in_body = true;
        let resp = self.execute(call)?;
        xml::parse(&resp.body)?
            .child_text("ETag")
            .ok_or_else(|| Error::parse("UploadPartCopy", "no ETag"))
    }

    /// Parts uploaded so far.
    pub fn list_parts(&mut self, key: &str, upload_id: &str) -> Result<Vec<PartInfo>> {
        let mut out = Vec::new();
        let mut marker: Option<String> = None;
        loop {
            let mut req = self.upload_request(Method::Get, key, upload_id)?;
            if let Some(m) = &marker {
                req.url.query.push(("part-number-marker".into(), m.clone()));
            }
            let resp = self.execute(Call::new("ListParts", key, req))?;
            let doc = xml::parse(&resp.body)?;
            for p in doc.children_named("Part") {
                out.push(PartInfo {
                    part_number: p
                        .child_text("PartNumber")
                        .and_then(|n| n.parse().ok())
                        .unwrap_or(0),
                    etag: p.child_text("ETag").unwrap_or_default(),
                    size: p
                        .child_text("Size")
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0),
                });
            }
            let next = doc.child_text("NextPartNumberMarker");
            if doc.child_text("IsTruncated").as_deref() != Some("true")
                || next.is_none()
                || next == marker
            {
                return Ok(out);
            }
            marker = next;
        }
    }

    fn complete(
        &mut self,
        key: &str,
        upload_id: &str,
        parts: &[CompletedPart],
        if_none_match: Option<&str>,
        body: Option<&[u8]>,
    ) -> Result<PutObjectOutput> {
        if parts.is_empty() {
            return Err(Error::invalid("parts", "at least one part is required"));
        }
        let mut doc = Element::new("CompleteMultipartUpload");
        for p in parts {
            check_part_number(p.part_number)?;
            doc.push(
                Element::new("Part")
                    .with_child(Element::text_node("PartNumber", p.part_number.to_string()))
                    .with_child(Element::text_node("ETag", p.etag.clone())),
            );
        }
        let mut req = self.upload_request(Method::Post, key, upload_id)?;
        req.body = doc.to_xml().into_bytes();
        req.headers.set("content-type", "application/xml");
        if let Some(v) = if_none_match {
            set_header(&mut req, "if-none-match", v)?;
        }
        let mut call = Call::new("CompleteMultipartUpload", key, req);
        call.error_in_body = true;
        // a repeat after a lost answer finds the upload gone (or, create-only, the key taken):
        // `completed_earlier` tells that apart from a real failure
        call.retry = Retry::Safe;
        let resp = match self.execute(call) {
            Ok(resp) => resp,
            Err(e @ (Error::NotFound(_) | Error::Precondition)) if self.last_attempts() > 1 => {
                return self.completed_earlier(key, parts, body).ok_or(e);
            }
            Err(e) => return Err(e),
        };
        let mut out = write_output(&resp);
        if let Some(etag) = xml::parse(&resp.body)?.child_text("ETag") {
            out.etag = etag;
        }
        Ok(out)
    }

    /// Assemble the parts into the object.
    pub fn complete_multipart_upload(
        &mut self,
        key: &str,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<PutObjectOutput> {
        self.complete(key, upload_id, parts, None, None)
    }

    /// The object an earlier attempt of this completion wrote at `key`, when its ETag is the
    /// one these parts make: S3's MD5 of the parts' MD5s and their count, or the MD5 of the
    /// whole body (servers that store the joined object whole) when the body is at hand.
    fn completed_earlier(
        &mut self,
        key: &str,
        parts: &[CompletedPart],
        body: Option<&[u8]>,
    ) -> Option<PutObjectOutput> {
        let head = self.head_object(key).ok().flatten()?;
        let found = head.etag.trim_matches('"');
        let ours = multipart_etag(parts).as_deref() == Some(found)
            || body.is_some_and(|b| hex::encode(&md5(b)) == found);
        ours.then_some(PutObjectOutput {
            etag: head.etag,
            version_id: head.version_id,
        })
    }

    /// Abandon an upload and free its parts.
    pub fn abort_multipart_upload(&mut self, key: &str, upload_id: &str) -> Result<()> {
        let req = self.upload_request(Method::Delete, key, upload_id)?;
        match self.execute(Call::new("AbortMultipartUpload", key, req)) {
            Ok(_) | Err(Error::NotFound(_)) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Uploads in progress under `prefix` (abandoned ones cost storage until aborted).
    pub fn list_multipart_uploads(&mut self, prefix: &str) -> Result<Vec<UploadInfo>> {
        let mut out = Vec::new();
        let (mut key_marker, mut id_marker): (Option<String>, Option<String>) = (None, None);
        loop {
            let mut url = self.bucket_url();
            url.query.push(("uploads".into(), String::new()));
            url.query.push(("prefix".into(), prefix.to_string()));
            if let Some(k) = &key_marker {
                url.query.push(("key-marker".into(), k.clone()));
            }
            if let Some(i) = &id_marker {
                url.query.push(("upload-id-marker".into(), i.clone()));
            }
            let resp = self.execute(Call::new(
                "ListMultipartUploads",
                "",
                HttpRequest::new(Method::Get, url),
            ))?;
            let doc = xml::parse(&resp.body)?;
            for u in doc.children_named("Upload") {
                out.push(UploadInfo {
                    key: u.child_text("Key").unwrap_or_default(),
                    upload_id: u.child_text("UploadId").unwrap_or_default(),
                    initiated: parse_time(u.child_text("Initiated")),
                });
            }
            let next = (
                doc.child_text("NextKeyMarker"),
                doc.child_text("NextUploadIdMarker"),
            );
            if doc.child_text("IsTruncated").as_deref() != Some("true")
                || next.0.is_none()
                || (next.0 == key_marker && next.1 == id_marker)
            {
                return Ok(out);
            }
            (key_marker, id_marker) = next;
        }
    }

    /// Write `body` at `key`: one PutObject when it fits in a part, otherwise a multipart
    /// upload that is aborted if any step fails, so no parts are left behind.
    pub fn upload(
        &mut self,
        key: &str,
        body: &[u8],
        opts: &UploadOptions,
    ) -> Result<PutObjectOutput> {
        if opts.part_size == 0 {
            return Err(Error::invalid("part size", "must be at least 1 byte"));
        }
        if body.len() <= opts.part_size {
            let mut put = PutObject::new(key, body.to_vec());
            put.content_type = opts.content_type.clone();
            put.metadata = opts.metadata.clone();
            put.if_none_match = opts.if_none_match.clone();
            return self.put_object(put);
        }
        if body.len().div_ceil(opts.part_size) > MAX_PARTS {
            return Err(Error::invalid(
                "part size",
                "body needs more than 10000 parts",
            ));
        }
        let id = self.create_multipart_upload(key, opts)?;
        let result = self.upload_parts(key, &id, body, opts);
        if result.is_err() {
            // Best effort: the original error is what the caller needs to see.
            let _ = self.uncancellable(|c| c.abort_multipart_upload(key, &id));
        }
        result
    }

    fn upload_parts(
        &mut self,
        key: &str,
        id: &str,
        body: &[u8],
        opts: &UploadOptions,
    ) -> Result<PutObjectOutput> {
        let mut parts = Vec::new();
        for (i, chunk) in body.chunks(opts.part_size).enumerate() {
            let n = u32::try_from(i + 1).map_err(|_| Error::invalid("part number", "overflow"))?;
            let etag = self.upload_part(key, id, n, chunk.to_vec())?;
            parts.push(CompletedPart {
                part_number: n,
                etag,
            });
        }
        self.complete(key, id, &parts, opts.if_none_match.as_deref(), Some(body))
    }
}

#[cfg(test)]
#[path = "multipart_suites_test.rs"]
mod tests;
