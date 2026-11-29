//! Bucket operations and bucket-level configuration documents.

use crate::http::{HttpRequest, Method, Transport};
use crate::time::Timestamp;
use crate::xml::{self, Element};
use crate::{Error, Result};

use super::S3Client;
use super::client::{Call, not_found_code, set_content_md5};
use super::config::validate_bucket;
use super::object::{parse_tags, parse_time, tagging_doc};

/// A bucket, as ListBuckets reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketInfo {
    /// Name.
    pub name: String,
    /// Creation time.
    pub created: Option<Timestamp>,
}

/// A bucket's versioning state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VersioningStatus {
    /// Never enabled.
    Unversioned,
    /// Every write keeps the previous version.
    Enabled,
    /// Was enabled; new writes overwrite the `null` version.
    Suspended,
}

impl<T: Transport> S3Client<T> {
    fn bucket_sub(&self, method: Method, sub: &str) -> HttpRequest {
        let mut url = self.bucket_url();
        url.query.push((sub.to_string(), String::new()));
        HttpRequest::new(method, url)
    }

    /// Every bucket the credentials can see.
    pub fn list_buckets(&mut self) -> Result<Vec<BucketInfo>> {
        let req = HttpRequest::new(Method::Get, self.service_url());
        let resp = self.execute(Call::new("ListBuckets", "", req))?;
        let doc = xml::parse(&resp.body)?;
        Ok(doc
            .child("Buckets")
            .map(|b| {
                b.children_named("Bucket")
                    .map(|e| BucketInfo {
                        name: e.child_text("Name").unwrap_or_default(),
                        created: parse_time(e.child_text("CreationDate")),
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    /// Create a bucket in the configured region.
    pub fn create_bucket(&mut self, name: &str) -> Result<()> {
        validate_bucket(name)?;
        let mut req = HttpRequest::new(Method::Put, self.bucket_url_for(name));
        let region = self.config().region().to_string();
        if region != "us-east-1" {
            let doc = Element::new("CreateBucketConfiguration")
                .with_attr("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/")
                .with_child(Element::text_node("LocationConstraint", region));
            req.body = doc.to_xml().into_bytes();
        }
        self.execute(Call::new("CreateBucket", "", req))?;
        Ok(())
    }

    /// Whether a bucket exists and the credentials may use it.
    pub fn head_bucket(&mut self, name: &str) -> Result<bool> {
        validate_bucket(name)?;
        let req = HttpRequest::new(Method::Head, self.bucket_url_for(name));
        match self.execute(Call::new("HeadBucket", "", req)) {
            Ok(_) => Ok(true),
            Err(Error::NotFound(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Delete an empty bucket.
    pub fn delete_bucket(&mut self, name: &str) -> Result<()> {
        validate_bucket(name)?;
        let req = HttpRequest::new(Method::Delete, self.bucket_url_for(name));
        self.execute(Call::new("DeleteBucket", "", req))?;
        Ok(())
    }

    /// The configured bucket's region (`us-east-1` when S3 answers an empty constraint).
    pub fn get_bucket_location(&mut self) -> Result<String> {
        let req = self.bucket_sub(Method::Get, "location");
        let resp = self.execute(Call::new("GetBucketLocation", "", req))?;
        let text = xml::parse(&resp.body)?.text();
        Ok(if text.trim().is_empty() {
            "us-east-1".to_string()
        } else {
            text.trim().to_string()
        })
    }

    /// The configured bucket's versioning state.
    pub fn get_bucket_versioning(&mut self) -> Result<VersioningStatus> {
        let req = self.bucket_sub(Method::Get, "versioning");
        let resp = self.execute(Call::new("GetBucketVersioning", "", req))?;
        let doc = xml::parse(&resp.body)?;
        Ok(match doc.child_text("Status").as_deref() {
            Some("Enabled") => VersioningStatus::Enabled,
            Some("Suspended") => VersioningStatus::Suspended,
            _ => VersioningStatus::Unversioned,
        })
    }

    /// Enable or suspend versioning on the configured bucket.
    pub fn put_bucket_versioning(&mut self, status: VersioningStatus) -> Result<()> {
        let value = match status {
            VersioningStatus::Enabled => "Enabled",
            VersioningStatus::Suspended => "Suspended",
            VersioningStatus::Unversioned => {
                return Err(Error::invalid(
                    "versioning",
                    "a bucket cannot return to unversioned",
                ));
            }
        };
        let mut req = self.bucket_sub(Method::Put, "versioning");
        let doc = Element::new("VersioningConfiguration")
            .with_attr("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/")
            .with_child(Element::text_node("Status", value));
        req.body = doc.to_xml().into_bytes();
        set_content_md5(&mut req);
        self.execute(Call::new("PutBucketVersioning", "", req))?;
        Ok(())
    }

    fn get_config(&mut self, op: &'static str, sub: &str) -> Result<Option<String>> {
        let req = self.bucket_sub(Method::Get, sub);
        match self.execute(Call::new(op, "", req)) {
            Ok(resp) => Ok(Some(String::from_utf8_lossy(&resp.body).into_owned())),
            Err(e) if not_found_code(&e).is_some_and(|c| c != "NoSuchBucket") => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn put_config(
        &mut self,
        op: &'static str,
        sub: &str,
        doc: &str,
        content_type: &str,
    ) -> Result<()> {
        let mut req = self.bucket_sub(Method::Put, sub);
        req.body = doc.as_bytes().to_vec();
        req.headers.set("content-type", content_type);
        set_content_md5(&mut req);
        self.execute(Call::new(op, "", req))?;
        Ok(())
    }

    fn delete_config(&mut self, op: &'static str, sub: &str) -> Result<()> {
        let req = self.bucket_sub(Method::Delete, sub);
        self.execute(Call::new(op, "", req))?;
        Ok(())
    }

    /// The bucket policy (JSON), if one is set.
    pub fn get_bucket_policy(&mut self) -> Result<Option<String>> {
        self.get_config("GetBucketPolicy", "policy")
    }

    /// Set the bucket policy (JSON).
    pub fn put_bucket_policy(&mut self, policy: &str) -> Result<()> {
        crate::json::parse(policy)?;
        self.put_config("PutBucketPolicy", "policy", policy, "application/json")
    }

    /// Remove the bucket policy.
    pub fn delete_bucket_policy(&mut self) -> Result<()> {
        self.delete_config("DeleteBucketPolicy", "policy")
    }

    /// The CORS configuration (XML), if one is set.
    pub fn get_bucket_cors(&mut self) -> Result<Option<String>> {
        self.get_config("GetBucketCors", "cors")
    }

    /// Set the CORS configuration (XML).
    pub fn put_bucket_cors(&mut self, doc: &str) -> Result<()> {
        xml::parse(doc.as_bytes())?;
        self.put_config("PutBucketCors", "cors", doc, "application/xml")
    }

    /// Remove the CORS configuration.
    pub fn delete_bucket_cors(&mut self) -> Result<()> {
        self.delete_config("DeleteBucketCors", "cors")
    }

    /// The lifecycle configuration (XML), if one is set.
    pub fn get_bucket_lifecycle(&mut self) -> Result<Option<String>> {
        self.get_config("GetBucketLifecycleConfiguration", "lifecycle")
    }

    /// Set the lifecycle configuration (XML).
    pub fn put_bucket_lifecycle(&mut self, doc: &str) -> Result<()> {
        xml::parse(doc.as_bytes())?;
        self.put_config(
            "PutBucketLifecycleConfiguration",
            "lifecycle",
            doc,
            "application/xml",
        )
    }

    /// Remove the lifecycle configuration.
    pub fn delete_bucket_lifecycle(&mut self) -> Result<()> {
        self.delete_config("DeleteBucketLifecycle", "lifecycle")
    }

    /// The default-encryption configuration (XML), if one is set.
    pub fn get_bucket_encryption(&mut self) -> Result<Option<String>> {
        self.get_config("GetBucketEncryption", "encryption")
    }

    /// Set the default-encryption configuration (XML).
    pub fn put_bucket_encryption(&mut self, doc: &str) -> Result<()> {
        xml::parse(doc.as_bytes())?;
        self.put_config("PutBucketEncryption", "encryption", doc, "application/xml")
    }

    /// Remove the default-encryption configuration.
    pub fn delete_bucket_encryption(&mut self) -> Result<()> {
        self.delete_config("DeleteBucketEncryption", "encryption")
    }

    /// The bucket's tags (empty when none are set).
    pub fn get_bucket_tagging(&mut self) -> Result<Vec<(String, String)>> {
        match self.get_config("GetBucketTagging", "tagging")? {
            Some(doc) => parse_tags(doc.as_bytes()),
            None => Ok(Vec::new()),
        }
    }

    /// Replace the bucket's tags.
    pub fn put_bucket_tagging(&mut self, tags: &[(String, String)]) -> Result<()> {
        let doc = String::from_utf8_lossy(&tagging_doc(tags)).into_owned();
        self.put_config("PutBucketTagging", "tagging", &doc, "application/xml")
    }

    /// Remove the bucket's tags.
    pub fn delete_bucket_tagging(&mut self) -> Result<()> {
        self.delete_config("DeleteBucketTagging", "tagging")
    }

    /// The bucket ACL document (XML).
    pub fn get_bucket_acl(&mut self) -> Result<String> {
        let req = self.bucket_sub(Method::Get, "acl");
        let resp = self.execute(Call::new("GetBucketAcl", "", req))?;
        Ok(String::from_utf8_lossy(&resp.body).into_owned())
    }
}

#[cfg(test)]
#[path = "bucket_suites_test.rs"]
mod tests;
