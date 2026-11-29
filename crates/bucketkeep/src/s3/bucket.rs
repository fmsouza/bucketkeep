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
mod tests {
    use super::*;
    use crate::s3::test_support::client;

    #[test]
    fn lists_buckets_when_account_has_some() {
        // Arrange
        let (mut c, server, _) = client();
        server.create_bucket("other");
        // Act
        let buckets = c.list_buckets().unwrap();
        // Assert
        let names: Vec<&str> = buckets.iter().map(|b| b.name.as_str()).collect();
        assert_eq!(names, ["bkt", "other"]);
    }

    #[test]
    fn creates_and_deletes_bucket_when_asked() {
        // Arrange
        let (mut c, _, _) = client();
        // Act
        c.create_bucket("fresh-one").unwrap();
        let exists = c.head_bucket("fresh-one").unwrap();
        c.delete_bucket("fresh-one").unwrap();
        // Assert
        assert!(exists);
        assert!(!c.head_bucket("fresh-one").unwrap());
    }

    #[test]
    fn toggles_versioning_when_configured() {
        // Arrange
        let (mut c, _, _) = client();
        // Act
        let before = c.get_bucket_versioning().unwrap();
        c.put_bucket_versioning(VersioningStatus::Enabled).unwrap();
        let after = c.get_bucket_versioning().unwrap();
        // Assert
        assert_eq!(before, VersioningStatus::Unversioned);
        assert_eq!(after, VersioningStatus::Enabled);
    }

    #[test]
    fn round_trips_policy_when_put_then_get() {
        // Arrange
        let (mut c, _, _) = client();
        let policy = r#"{"Version":"2012-10-17","Statement":[]}"#;
        // Act
        let missing = c.get_bucket_policy().unwrap();
        c.put_bucket_policy(policy).unwrap();
        let got = c.get_bucket_policy().unwrap();
        c.delete_bucket_policy().unwrap();
        // Assert
        assert!(missing.is_none());
        assert_eq!(got.as_deref(), Some(policy));
        assert!(c.get_bucket_policy().unwrap().is_none());
    }

    #[test]
    fn round_trips_config_documents_when_put_then_get() {
        // Arrange
        let (mut c, _, _) = client();
        let cors = "<CORSConfiguration><CORSRule><AllowedMethod>GET</AllowedMethod><AllowedOrigin>*</AllowedOrigin></CORSRule></CORSConfiguration>";
        let lifecycle = "<LifecycleConfiguration><Rule><ID>r</ID><Status>Enabled</Status></Rule></LifecycleConfiguration>";
        let sse = "<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>";
        // Act
        c.put_bucket_cors(cors).unwrap();
        c.put_bucket_lifecycle(lifecycle).unwrap();
        c.put_bucket_encryption(sse).unwrap();
        // Assert
        assert_eq!(c.get_bucket_cors().unwrap().as_deref(), Some(cors));
        assert_eq!(
            c.get_bucket_lifecycle().unwrap().as_deref(),
            Some(lifecycle)
        );
        assert_eq!(c.get_bucket_encryption().unwrap().as_deref(), Some(sse));
        c.delete_bucket_cors().unwrap();
        assert!(c.get_bucket_cors().unwrap().is_none());
    }

    #[test]
    fn round_trips_bucket_tags_when_put_then_get() {
        // Arrange
        let (mut c, _, _) = client();
        let tags = vec![("env".to_string(), "prod".to_string())];
        // Act
        c.put_bucket_tagging(&tags).unwrap();
        // Assert
        assert_eq!(c.get_bucket_tagging().unwrap(), tags);
    }

    #[test]
    fn reports_location_when_asked() {
        // Arrange
        let (mut c, _, _) = client();
        // Act
        let loc = c.get_bucket_location().unwrap();
        // Assert
        assert_eq!(loc, "us-east-1");
    }
}
