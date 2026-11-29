//! `MemBackend`: objects in a `BTreeMap`, with versions, tags and bucket configuration.

use std::collections::BTreeMap;

use crate::adapter::{
    BackendError, BackendResult, BucketEntry, Deleted, Found, ListedObject, ObjectAttrs,
    ObjectBackend, ObjectInfo, PartEntry, PutRequest, Stored, StoredObject, UploadEntry,
    VersionEntry,
};
use crate::crypto::md5;
use crate::encoding::hex;

#[derive(Debug, Clone)]
struct Object {
    data: Vec<u8>,
    etag: String,
    attrs: ObjectAttrs,
    last_modified: u64,
    version_id: Option<String>,
    delete_marker: bool,
}

impl Object {
    fn info(&self) -> ObjectInfo {
        ObjectInfo {
            etag: self.etag.clone(),
            size: self.data.len() as u64,
            last_modified_ms: self.last_modified,
            attrs: self.attrs.clone(),
            version_id: self.version_id.clone(),
        }
    }
}

#[derive(Debug, Default)]
struct Upload {
    key: String,
    parts: BTreeMap<u32, (Vec<u8>, String)>,
    initiated: u64,
    attrs: ObjectAttrs,
}

#[derive(Debug, Default)]
struct Bucket {
    objects: BTreeMap<String, Vec<Object>>,
    versioning: Option<String>,
    config: BTreeMap<String, Vec<u8>>,
    uploads: BTreeMap<String, Upload>,
    created: u64,
}

impl Bucket {
    fn latest(&self, key: &str) -> Option<&Object> {
        self.objects
            .get(key)
            .and_then(|v| v.last())
            .filter(|o| !o.delete_marker)
    }

    fn versioned(&self) -> bool {
        self.versioning.as_deref() == Some("Enabled")
    }
}

/// The in-memory backend behind [`MemoryS3`](super::MemoryS3).
#[derive(Debug, Default)]
pub struct MemBackend {
    buckets: BTreeMap<String, Bucket>,
    counter: u64,
}

fn etag_of(data: &[u8]) -> String {
    format!("\"{}\"", hex::encode(&md5(data)))
}

impl MemBackend {
    /// An empty backend.
    pub fn new() -> Self {
        Self::default()
    }

    fn next_id(&mut self, prefix: &str) -> String {
        self.counter += 1;
        format!("{prefix}{:016}", self.counter)
    }

    fn bucket(&mut self, name: &str) -> BackendResult<&mut Bucket> {
        self.buckets.get_mut(name).ok_or_else(|| {
            BackendError::new(404, "NoSuchBucket", "The specified bucket does not exist")
        })
    }

    fn store(&mut self, bucket: &str, key: &str, mut o: Object) -> BackendResult<Object> {
        let versioned = self.bucket(bucket)?.versioned();
        if versioned {
            o.version_id = Some(self.next_id("v"));
        }
        let b = self.bucket(bucket)?;
        if versioned {
            b.objects
                .entry(key.to_string())
                .or_default()
                .push(o.clone());
        } else {
            b.objects.insert(key.to_string(), vec![o.clone()]);
        }
        Ok(o)
    }

    fn put_object(
        &mut self,
        req: &PutRequest<'_>,
        data: Vec<u8>,
        etag: String,
    ) -> BackendResult<Stored> {
        let o = Object {
            etag,
            data,
            attrs: req.attrs.clone(),
            last_modified: req.now_ms,
            version_id: None,
            delete_marker: false,
        };
        let o = self.store(req.bucket, req.key, o)?;
        Ok(Stored {
            etag: o.etag,
            version_id: o.version_id,
            last_modified_ms: o.last_modified,
        })
    }
}

impl ObjectBackend for MemBackend {
    fn list_buckets(&mut self) -> BackendResult<Vec<BucketEntry>> {
        Ok(self
            .buckets
            .iter()
            .map(|(name, b)| BucketEntry {
                name: name.clone(),
                created_ms: b.created,
            })
            .collect())
    }

    fn bucket_exists(&mut self, name: &str) -> BackendResult<bool> {
        Ok(self.buckets.contains_key(name))
    }

    fn create_bucket(&mut self, name: &str, now_ms: u64) -> BackendResult<bool> {
        if self.buckets.contains_key(name) {
            return Ok(false);
        }
        self.buckets.insert(
            name.to_string(),
            Bucket {
                created: now_ms,
                ..Bucket::default()
            },
        );
        Ok(true)
    }

    fn delete_bucket(&mut self, name: &str) -> BackendResult<()> {
        if !self.bucket(name)?.objects.is_empty() {
            return Err(BackendError::new(
                409,
                "BucketNotEmpty",
                "The bucket you tried to delete is not empty",
            ));
        }
        self.buckets.remove(name);
        Ok(())
    }

    fn get(
        &mut self,
        bucket: &str,
        key: &str,
        version: Option<&str>,
    ) -> BackendResult<Found<StoredObject>> {
        let b = self.bucket(bucket)?;
        let found = match version {
            Some(v) => b.objects.get(key).and_then(|vs| {
                vs.iter()
                    .find(|o| o.version_id.as_deref().unwrap_or("null") == v)
            }),
            None => b.objects.get(key).and_then(|vs| vs.last()),
        };
        Ok(match found {
            Some(o) if o.delete_marker => Found::DeleteMarker,
            Some(o) => Found::Present(StoredObject {
                data: o.data.clone(),
                info: o.info(),
            }),
            None => Found::Missing,
        })
    }

    fn head(
        &mut self,
        bucket: &str,
        key: &str,
        version: Option<&str>,
    ) -> BackendResult<Found<ObjectInfo>> {
        Ok(match self.get(bucket, key, version)? {
            Found::Present(o) => Found::Present(o.info),
            Found::DeleteMarker => Found::DeleteMarker,
            Found::Missing => Found::Missing,
        })
    }

    fn put_atomic(&mut self, req: &PutRequest<'_>) -> BackendResult<Stored> {
        self.put_object(req, req.body.to_vec(), etag_of(req.body))
    }

    fn put_if_absent(&mut self, req: &PutRequest<'_>) -> BackendResult<Option<Stored>> {
        if self.bucket(req.bucket)?.latest(req.key).is_some() {
            return Ok(None);
        }
        self.put_atomic(req).map(Some)
    }

    fn put_if_match(&mut self, req: &PutRequest<'_>, etag: &str) -> BackendResult<Option<Stored>> {
        if self
            .bucket(req.bucket)?
            .latest(req.key)
            .map(|o| o.etag.as_str())
            != Some(etag)
        {
            return Ok(None);
        }
        self.put_atomic(req).map(Some)
    }

    fn delete(
        &mut self,
        bucket: &str,
        key: &str,
        version: Option<&str>,
        now_ms: u64,
    ) -> BackendResult<Deleted> {
        if let Some(v) = version {
            let b = self.bucket(bucket)?;
            if let Some(versions) = b.objects.get_mut(key) {
                versions.retain(|o| o.version_id.as_deref().unwrap_or("null") != v);
                if versions.is_empty() {
                    b.objects.remove(key);
                }
            }
            return Ok(Deleted {
                version_id: Some(v.to_string()),
                delete_marker: false,
            });
        }
        if self.bucket(bucket)?.versioned() {
            let id = self.next_id("v");
            let marker = Object {
                data: Vec::new(),
                etag: String::new(),
                attrs: ObjectAttrs::default(),
                last_modified: now_ms,
                version_id: Some(id.clone()),
                delete_marker: true,
            };
            self.bucket(bucket)?
                .objects
                .entry(key.to_string())
                .or_default()
                .push(marker);
            Ok(Deleted {
                version_id: Some(id),
                delete_marker: true,
            })
        } else {
            self.bucket(bucket)?.objects.remove(key);
            Ok(Deleted::default())
        }
    }

    fn list(
        &mut self,
        bucket: &str,
        prefix: &str,
        start_after: &str,
        limit: usize,
    ) -> BackendResult<Vec<ListedObject>> {
        let b = self.bucket(bucket)?;
        Ok(b.objects
            .range::<str, _>((
                std::ops::Bound::Excluded(start_after),
                std::ops::Bound::Unbounded,
            ))
            .filter(|(k, _)| k.starts_with(prefix))
            .filter_map(|(k, versions)| {
                versions
                    .last()
                    .filter(|o| !o.delete_marker)
                    .map(|o| ListedObject {
                        key: k.clone(),
                        size: o.data.len() as u64,
                        etag: o.etag.clone(),
                        last_modified_ms: o.last_modified,
                    })
            })
            .take(limit)
            .collect())
    }

    fn create_upload(
        &mut self,
        bucket: &str,
        key: &str,
        attrs: &ObjectAttrs,
        now_ms: u64,
    ) -> BackendResult<String> {
        let id = self.next_id("upload-");
        self.bucket(bucket)?.uploads.insert(
            id.clone(),
            Upload {
                key: key.to_string(),
                initiated: now_ms,
                attrs: attrs.clone(),
                ..Upload::default()
            },
        );
        Ok(id)
    }

    fn upload(&mut self, bucket: &str, id: &str) -> BackendResult<Option<UploadEntry>> {
        Ok(self.bucket(bucket)?.uploads.get(id).map(|u| UploadEntry {
            id: id.to_string(),
            key: u.key.clone(),
            initiated_ms: u.initiated,
        }))
    }

    fn list_uploads(&mut self, bucket: &str, prefix: &str) -> BackendResult<Vec<UploadEntry>> {
        Ok(self
            .bucket(bucket)?
            .uploads
            .iter()
            .filter(|(_, u)| u.key.starts_with(prefix))
            .map(|(id, u)| UploadEntry {
                id: id.clone(),
                key: u.key.clone(),
                initiated_ms: u.initiated,
            })
            .collect())
    }

    fn put_part(
        &mut self,
        bucket: &str,
        id: &str,
        number: u32,
        data: &[u8],
    ) -> BackendResult<String> {
        let etag = etag_of(data);
        let upload = self
            .bucket(bucket)?
            .uploads
            .get_mut(id)
            .ok_or_else(|| BackendError::new(404, "NoSuchUpload", "no such upload"))?;
        upload.parts.insert(number, (data.to_vec(), etag.clone()));
        Ok(etag)
    }

    fn list_parts(&mut self, bucket: &str, id: &str) -> BackendResult<Vec<PartEntry>> {
        let upload = self
            .bucket(bucket)?
            .uploads
            .get(id)
            .ok_or_else(|| BackendError::new(404, "NoSuchUpload", "no such upload"))?;
        Ok(upload
            .parts
            .iter()
            .map(|(n, (data, etag))| PartEntry {
                number: *n,
                size: data.len() as u64,
                etag: etag.clone(),
            })
            .collect())
    }

    fn abort_upload(&mut self, bucket: &str, id: &str) -> BackendResult<bool> {
        Ok(self.bucket(bucket)?.uploads.remove(id).is_some())
    }

    fn complete_upload(
        &mut self,
        bucket: &str,
        id: &str,
        numbers: &[u32],
        now_ms: u64,
    ) -> BackendResult<Stored> {
        let upload = self
            .bucket(bucket)?
            .uploads
            .remove(id)
            .ok_or_else(|| BackendError::new(404, "NoSuchUpload", "no such upload"))?;
        let mut data = Vec::new();
        let mut digests = Vec::new();
        for n in numbers {
            let (bytes, _) = upload.parts.get(n).ok_or_else(|| {
                BackendError::new(400, "InvalidPart", "a listed part was never uploaded")
            })?;
            data.extend_from_slice(bytes);
            digests.extend_from_slice(&md5(bytes));
        }
        let etag = format!("\"{}-{}\"", hex::encode(&md5(&digests)), numbers.len());
        let req = PutRequest {
            bucket,
            key: &upload.key,
            body: &[],
            attrs: &upload.attrs,
            now_ms,
        };
        self.put_object(&req, data, etag)
    }

    fn corrupt(&mut self, bucket: &str, key: &str, data: &[u8], _now_ms: u64) -> BackendResult<()> {
        if let Some(o) = self
            .bucket(bucket)?
            .objects
            .get_mut(key)
            .and_then(|v| v.last_mut())
        {
            o.data = data.to_vec();
        }
        Ok(())
    }

    fn versioning(&mut self, bucket: &str) -> BackendResult<Option<String>> {
        Ok(self.bucket(bucket)?.versioning.clone())
    }

    fn set_versioning(&mut self, bucket: &str, status: &str) -> BackendResult<()> {
        self.bucket(bucket)?.versioning = Some(status.to_string());
        Ok(())
    }

    fn list_versions(&mut self, bucket: &str, prefix: &str) -> BackendResult<Vec<VersionEntry>> {
        let b = self.bucket(bucket)?;
        let mut out = Vec::new();
        for (key, versions) in &b.objects {
            if !key.starts_with(prefix) {
                continue;
            }
            for (i, o) in versions.iter().enumerate().rev() {
                out.push(VersionEntry {
                    key: key.clone(),
                    version_id: o.version_id.clone().unwrap_or_else(|| "null".into()),
                    is_latest: i + 1 == versions.len(),
                    delete_marker: o.delete_marker,
                    etag: o.etag.clone(),
                    size: o.data.len() as u64,
                    last_modified_ms: o.last_modified,
                });
            }
        }
        Ok(out)
    }

    fn tags(&mut self, bucket: &str, key: &str) -> BackendResult<Option<Vec<(String, String)>>> {
        Ok(self
            .bucket(bucket)?
            .latest(key)
            .map(|o| o.attrs.tags.clone()))
    }

    fn set_tags(
        &mut self,
        bucket: &str,
        key: &str,
        tags: Vec<(String, String)>,
    ) -> BackendResult<bool> {
        match self
            .bucket(bucket)?
            .objects
            .get_mut(key)
            .and_then(|v| v.last_mut())
            .filter(|o| !o.delete_marker)
        {
            Some(o) => {
                o.attrs.tags = tags;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn bucket_config(&mut self, bucket: &str, name: &str) -> BackendResult<Option<Vec<u8>>> {
        Ok(self.bucket(bucket)?.config.get(name).cloned())
    }

    fn set_bucket_config(&mut self, bucket: &str, name: &str, doc: &[u8]) -> BackendResult<()> {
        self.bucket(bucket)?
            .config
            .insert(name.to_string(), doc.to_vec());
        Ok(())
    }

    fn delete_bucket_config(&mut self, bucket: &str, name: &str) -> BackendResult<()> {
        self.bucket(bucket)?.config.remove(name);
        Ok(())
    }
}
