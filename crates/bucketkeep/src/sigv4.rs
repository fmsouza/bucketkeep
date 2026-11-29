//! AWS Signature Version 4 for S3, computed by `aws-sigv4`: header signing, presigned URLs, and
//! verification (used by the in-memory test server to prove every request bucketkeep sends would
//! be accepted).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_credential_types::Credentials;
use aws_sigv4::http_request::{
    self as aws, PayloadChecksumKind, PercentEncodingMode, SignableBody, SignableRequest,
    SignatureLocation, SigningSettings, UriPathNormalizationMode,
};
use aws_sigv4::sign::v4;
use aws_smithy_runtime_api::client::identity::Identity;

use crate::crypto::{ct_eq, sha256};
use crate::encoding::hex;
use crate::http::HttpRequest;
use crate::time::{Timestamp, parse_iso8601};
use crate::{Error, Result, Secret};

const ALGORITHM: &str = "AWS4-HMAC-SHA256";
/// The payload-hash value that opts out of signing the body (TLS protects it in transit).
pub const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";
/// Longest validity S3 accepts for a presigned URL: seven days.
pub const MAX_PRESIGN_SECS: u32 = 604_800;
/// Query parameters `aws-sigv4` adds to a presigned URL.
const PRESIGN_PARAMS: [&str; 7] = [
    "X-Amz-Algorithm",
    "X-Amz-Credential",
    "X-Amz-Date",
    "X-Amz-Expires",
    "X-Amz-SignedHeaders",
    "X-Amz-Security-Token",
    "X-Amz-Signature",
];

/// Everything needed to sign one request.
#[derive(Debug, Clone, Copy)]
pub struct SigningParams<'a> {
    /// Access key id.
    pub access_key_id: &'a str,
    /// Secret access key.
    pub secret_access_key: &'a Secret,
    /// Session token for temporary (STS) credentials.
    pub session_token: Option<&'a Secret>,
    /// Region, e.g. `us-east-1` (most S3-compatible servers accept any).
    pub region: &'a str,
    /// Service name: `s3`.
    pub service: &'a str,
    /// Signing time.
    pub time: Timestamp,
}

/// How the body is bound into the signature.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PayloadHash {
    /// SHA-256 of `req.body` (integrity end to end; costs one pass over the body).
    Body,
    /// `UNSIGNED-PAYLOAD`.
    Unsigned,
    /// A hex SHA-256 computed elsewhere.
    Precomputed(String),
}

fn failed(e: impl std::fmt::Display) -> Error {
    Error::invalid("sigv4 signing", e.to_string())
}

fn lossy(secret: &Secret) -> String {
    String::from_utf8_lossy(secret.expose()).into_owned()
}

fn identity(p: &SigningParams<'_>) -> Identity {
    Credentials::new(
        p.access_key_id,
        lossy(p.secret_access_key),
        p.session_token.map(lossy),
        None,
        "bucketkeep",
    )
    .into()
}

/// S3's rules: single percent-encoding of an already-encoded path, no path normalization.
fn s3_settings(location: SignatureLocation) -> SigningSettings {
    let mut settings = SigningSettings::default();
    settings.percent_encoding_mode = PercentEncodingMode::Single;
    settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;
    settings.signature_location = location;
    settings
}

fn system_time(t: Timestamp) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(t.as_ms())
}

/// Request headers to sign: everything set on the request plus `host`, which the transport adds.
fn signable_headers(req: &HttpRequest) -> Vec<(String, String)> {
    let mut headers: Vec<(String, String)> = req
        .headers
        .iter()
        .filter(|(k, _)| !k.eq_ignore_ascii_case("authorization"))
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    if !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("host")) {
        headers.push(("host".into(), req.url.host_header()));
    }
    headers
}

fn run(
    req: &HttpRequest,
    headers: &[(String, String)],
    body: SignableBody<'_>,
    p: &SigningParams<'_>,
    settings: SigningSettings,
) -> Result<(aws::SigningInstructions, String)> {
    let identity = identity(p);
    let params: aws::SigningParams<'_> = v4::SigningParams::builder()
        .identity(&identity)
        .region(p.region)
        .name(p.service)
        .time(system_time(p.time))
        .settings(settings)
        .build()
        .map_err(failed)?
        .into();
    let signable = SignableRequest::new(
        req.method.as_str(),
        req.url.to_string(),
        headers.iter().map(|(k, v)| (k.as_str(), v.as_str())),
        body,
    )
    .map_err(failed)?;
    let (instructions, signature) = aws::sign(signable, &params).map_err(failed)?.into_parts();
    Ok((instructions, signature))
}

/// Sign `req` in place: sets `x-amz-date`, `x-amz-content-sha256`, `x-amz-security-token` (if
/// any) and `Authorization`. Every header present on the request is signed (except those
/// `aws-sigv4` leaves out because proxies rewrite them, such as `user-agent`), so a proxy that
/// alters one invalidates the signature.
pub fn sign(req: &mut HttpRequest, p: &SigningParams<'_>, payload: PayloadHash) -> Result<()> {
    let body = match payload {
        PayloadHash::Body => SignableBody::Bytes(&req.body),
        PayloadHash::Unsigned => SignableBody::UnsignedPayload,
        PayloadHash::Precomputed(h) => SignableBody::Precomputed(h),
    };
    let mut settings = s3_settings(SignatureLocation::Headers);
    settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
    let headers = signable_headers(req);
    let (instructions, _) = run(req, &headers, body, p, settings)?;
    let (added, _) = instructions.into_parts();
    for header in added {
        req.headers.set(header.name(), header.value());
    }
    Ok(())
}

/// A presigned URL for `req` valid for `expires_secs` (1..=604800). The URL carries the
/// credential scope and signature; it grants exactly this method on exactly this key.
pub fn presign(req: &HttpRequest, p: &SigningParams<'_>, expires_secs: u32) -> Result<String> {
    if expires_secs == 0 || expires_secs > MAX_PRESIGN_SECS {
        return Err(Error::invalid(
            "presign expiry",
            "must be 1 to 604800 seconds",
        ));
    }
    let mut settings = s3_settings(SignatureLocation::QueryParams);
    settings.expires_in = Some(Duration::from_secs(u64::from(expires_secs)));
    let headers = signable_headers(req);
    let (instructions, _) = run(req, &headers, SignableBody::UnsignedPayload, p, settings)?;
    let mut url = req.url.clone();
    for (name, value) in instructions.params() {
        url.query.push(((*name).to_string(), value.to_string()));
    }
    Ok(url.to_string())
}

/// Parse the `YYYYMMDDTHHMMSSZ` form used by `x-amz-date`.
pub fn parse_amz_date(s: &str) -> Result<Timestamp> {
    let bad = || Error::parse("x-amz-date", s.to_string());
    if s.len() != 16 || !s.is_ascii() || s.as_bytes()[8] != b'T' || !s.ends_with('Z') {
        return Err(bad());
    }
    parse_iso8601(&format!(
        "{}-{}-{}T{}:{}:{}Z",
        &s[0..4],
        &s[4..6],
        &s[6..8],
        &s[9..11],
        &s[11..13],
        &s[13..15]
    ))
}

struct Claimed {
    access_key: String,
    scope_date: String,
    region: String,
    service: String,
    signed: Vec<String>,
    signature: String,
    amz_date: String,
}

fn parse_credential(cred: &str) -> Result<(String, String, String, String)> {
    let bad = || Error::parse("sigv4 credential", cred.to_string());
    let parts: Vec<&str> = cred.split('/').collect();
    let [ak, date, region, service, "aws4_request"] = parts.as_slice() else {
        return Err(bad());
    };
    Ok((
        ak.to_string(),
        date.to_string(),
        region.to_string(),
        service.to_string(),
    ))
}

fn claimed_from_header(auth: &str, req: &HttpRequest) -> Result<Claimed> {
    let bad = |why: &str| Error::parse("authorization header", why.to_string());
    let rest = auth
        .strip_prefix(ALGORITHM)
        .ok_or_else(|| bad("not AWS4-HMAC-SHA256"))?;
    let (mut cred, mut signed, mut sig) = (None, None, None);
    for part in rest.split(',') {
        let part = part.trim();
        if let Some(v) = part.strip_prefix("Credential=") {
            cred = Some(v);
        } else if let Some(v) = part.strip_prefix("SignedHeaders=") {
            signed = Some(v);
        } else if let Some(v) = part.strip_prefix("Signature=") {
            sig = Some(v);
        }
    }
    let (access_key, scope_date, region, service) =
        parse_credential(cred.ok_or_else(|| bad("no Credential"))?)?;
    Ok(Claimed {
        access_key,
        scope_date,
        region,
        service,
        signed: signed
            .ok_or_else(|| bad("no SignedHeaders"))?
            .split(';')
            .map(str::to_string)
            .collect(),
        signature: sig.ok_or_else(|| bad("no Signature"))?.to_string(),
        amz_date: req
            .headers
            .get("x-amz-date")
            .ok_or_else(|| bad("no x-amz-date"))?
            .to_string(),
    })
}

/// Check `req`'s signature (header or presigned form) against the secret `lookup` returns for its
/// access key, by signing the request again with the claimed scope, time and signed headers.
/// Returns the access key on success. Used by the in-memory S3 server; production code never
/// needs to verify.
pub fn verify(req: &HttpRequest, lookup: impl Fn(&str) -> Option<Secret>) -> Result<String> {
    let denied = |why: &str| Error::invalid("signature", why.to_string());
    let q = |name: &str| {
        req.url
            .query
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    };
    let presigned = q("X-Amz-Signature").is_some();
    let claimed = if let Some(sig) = q("X-Amz-Signature") {
        let (access_key, scope_date, region, service) =
            parse_credential(q("X-Amz-Credential").ok_or_else(|| denied("no credential"))?)?;
        Claimed {
            access_key,
            scope_date,
            region,
            service,
            signed: q("X-Amz-SignedHeaders")
                .unwrap_or("host")
                .split(';')
                .map(str::to_string)
                .collect(),
            signature: sig.to_string(),
            amz_date: q("X-Amz-Date")
                .ok_or_else(|| denied("no date"))?
                .to_string(),
        }
    } else {
        let auth = req
            .headers
            .get("authorization")
            .ok_or_else(|| denied("no authorization"))?;
        claimed_from_header(auth, req)?
    };
    if !claimed.amz_date.starts_with(&claimed.scope_date) {
        return Err(denied("date outside the credential scope"));
    }
    let time = parse_amz_date(&claimed.amz_date)?;
    let secret = lookup(&claimed.access_key).ok_or_else(|| denied("unknown access key"))?;
    let token = if presigned {
        q("X-Amz-Security-Token")
    } else {
        req.headers.get("x-amz-security-token")
    }
    .map(Secret::from);
    let params = SigningParams {
        access_key_id: &claimed.access_key,
        secret_access_key: &secret,
        session_token: token.as_ref(),
        region: &claimed.region,
        service: &claimed.service,
        time,
    };

    // aws-sigv4 adds these itself; everything else signed must be on the request.
    let generated = ["x-amz-date", "x-amz-content-sha256", "x-amz-security-token"];
    let all = signable_headers(req);
    let mut headers: Vec<(String, String)> = Vec::new();
    for name in &claimed.signed {
        if generated.contains(&name.as_str()) {
            continue;
        }
        let mut found = all.iter().filter(|(k, _)| k.eq_ignore_ascii_case(name));
        let Some(first) = found.next() else {
            return Err(denied("a signed header is missing"));
        };
        headers.push(first.clone());
        headers.extend(found.cloned());
    }
    let mut probe = req.clone();
    let mut settings = if presigned {
        probe
            .url
            .query
            .retain(|(k, _)| !PRESIGN_PARAMS.contains(&k.as_str()));
        let expires: u64 = q("X-Amz-Expires")
            .and_then(|e| e.parse().ok())
            .ok_or_else(|| denied("no expiry"))?;
        let mut settings = s3_settings(SignatureLocation::QueryParams);
        settings.expires_in = Some(Duration::from_secs(expires));
        settings
    } else {
        let mut settings = s3_settings(SignatureLocation::Headers);
        if claimed.signed.iter().any(|n| n == "x-amz-content-sha256") {
            settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
        }
        settings
    };
    settings.excluded_headers = None;
    let body = if presigned {
        SignableBody::UnsignedPayload
    } else {
        let payload = req
            .headers
            .get("x-amz-content-sha256")
            .ok_or_else(|| denied("no x-amz-content-sha256"))?;
        if payload == UNSIGNED_PAYLOAD {
            SignableBody::UnsignedPayload
        } else if ct_eq(
            payload.as_bytes(),
            hex::encode(&sha256(&req.body)).as_bytes(),
        ) {
            SignableBody::Precomputed(payload.to_string())
        } else {
            return Err(denied("body does not match x-amz-content-sha256"));
        }
    };
    let (_, expected) = run(&probe, &headers, body, &params, settings)?;
    if ct_eq(expected.as_bytes(), claimed.signature.as_bytes()) {
        Ok(claimed.access_key)
    } else {
        Err(denied("signature does not match"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::{HttpRequest, Method, Url};
    use crate::time::parse_iso8601;

    const AK: &str = "AKIAIOSFODNN7EXAMPLE";
    const SK: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
    const EMPTY_SHA: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    fn params(secret: &Secret) -> SigningParams<'_> {
        SigningParams {
            access_key_id: AK,
            secret_access_key: secret,
            session_token: None,
            region: "us-east-1",
            service: "s3",
            time: parse_iso8601("2013-05-24T00:00:00Z").unwrap(),
        }
    }

    fn req(method: Method, url: &str) -> HttpRequest {
        HttpRequest::new(method, Url::parse(url).unwrap())
    }

    fn signature(r: &HttpRequest) -> &str {
        let auth = r.headers.get("authorization").unwrap();
        auth.rsplit_once("Signature=").unwrap().1
    }

    #[test]
    fn matches_aws_example_when_getting_object_range() {
        // Arrange
        let secret = Secret::from(SK);
        let mut r = req(
            Method::Get,
            "https://examplebucket.s3.amazonaws.com/test.txt",
        )
        .with_header("Range", "bytes=0-9");
        // Act
        sign(&mut r, &params(&secret), PayloadHash::Body).unwrap();
        // Assert
        assert_eq!(
            signature(&r),
            "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
        assert_eq!(
            r.headers.get("authorization").unwrap(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
        assert_eq!(r.headers.get("x-amz-content-sha256"), Some(EMPTY_SHA));
    }

    #[test]
    fn matches_aws_example_when_putting_object_with_reserved_char_in_key() {
        // Arrange
        let secret = Secret::from(SK);
        let mut r = req(
            Method::Put,
            "https://examplebucket.s3.amazonaws.com/test$file.text",
        )
        .with_header("Date", "Fri, 24 May 2013 00:00:00 GMT")
        .with_header("x-amz-storage-class", "REDUCED_REDUNDANCY")
        .with_body(b"Welcome to Amazon S3.".to_vec());
        // Act
        sign(&mut r, &params(&secret), PayloadHash::Body).unwrap();
        // Assert
        assert_eq!(
            signature(&r),
            "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"
        );
    }

    #[test]
    fn matches_aws_example_when_query_is_a_bare_subresource() {
        // Arrange
        let secret = Secret::from(SK);
        let mut r = req(
            Method::Get,
            "https://examplebucket.s3.amazonaws.com/?lifecycle",
        );
        // Act
        sign(&mut r, &params(&secret), PayloadHash::Body).unwrap();
        // Assert
        assert_eq!(
            signature(&r),
            "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"
        );
    }

    #[test]
    fn matches_aws_example_when_query_params_need_sorting() {
        // Arrange
        let secret = Secret::from(SK);
        let mut r = req(
            Method::Get,
            "https://examplebucket.s3.amazonaws.com/?max-keys=2&prefix=J",
        );
        // Act
        sign(&mut r, &params(&secret), PayloadHash::Body).unwrap();
        // Assert
        assert_eq!(
            signature(&r),
            "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
        );
    }

    #[test]
    fn matches_aws_example_when_presigning_a_get() {
        // Arrange
        let secret = Secret::from(SK);
        let r = req(
            Method::Get,
            "https://examplebucket.s3.amazonaws.com/test.txt",
        );
        // Act
        let url = presign(&r, &params(&secret), 86_400).unwrap();
        // Assert
        assert!(url.contains(
            "X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request"
        ));
        assert!(url.ends_with(
            "X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
        ));
    }

    #[test]
    fn rejects_presign_when_expiry_exceeds_seven_days() {
        // Arrange
        let secret = Secret::from(SK);
        let r = req(
            Method::Get,
            "https://examplebucket.s3.amazonaws.com/test.txt",
        );
        // Act
        let result = presign(&r, &params(&secret), 604_801);
        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn signs_session_token_when_credentials_are_temporary() {
        // Arrange
        let secret = Secret::from(SK);
        let token = Secret::from("FwoGZXIvYXdzEXAMPLE");
        let mut p = params(&secret);
        p.session_token = Some(&token);
        let mut r = req(
            Method::Get,
            "https://examplebucket.s3.amazonaws.com/test.txt",
        );
        // Act
        sign(&mut r, &p, PayloadHash::Unsigned).unwrap();
        // Assert
        assert_eq!(
            r.headers.get("x-amz-security-token"),
            Some("FwoGZXIvYXdzEXAMPLE")
        );
        assert!(
            r.headers
                .get("authorization")
                .unwrap()
                .contains("x-amz-security-token")
        );
        assert_eq!(
            r.headers.get("x-amz-content-sha256"),
            Some("UNSIGNED-PAYLOAD")
        );
    }

    #[test]
    fn parses_amz_date_when_format_is_basic_iso() {
        // Arrange / Act
        let t = parse_amz_date("20130524T010203Z").unwrap();
        // Assert
        assert_eq!(t.amz_date(), "20130524T010203Z");
        assert!(parse_amz_date("2013-05-24T01:02:03Z").is_err());
        assert!(parse_amz_date("20130524X010203Z").is_err());
    }

    #[test]
    fn verifies_request_when_it_was_signed_with_the_same_secret() {
        // Arrange
        let secret = Secret::from(SK);
        let mut r = req(
            Method::Put,
            "http://127.0.0.1:9000/bucket/ü dir/a+b~.txt?x-id=1",
        )
        .with_body(b"data".to_vec());
        sign(&mut r, &params(&secret), PayloadHash::Body).unwrap();
        // Act
        let who = verify(&r, |ak| (ak == AK).then(|| Secret::from(SK)));
        // Assert
        assert_eq!(who.unwrap(), AK);
    }

    #[test]
    fn rejects_request_when_body_was_changed_after_signing() {
        // Arrange
        let secret = Secret::from(SK);
        let mut r = req(Method::Put, "http://127.0.0.1:9000/bucket/k").with_body(b"data".to_vec());
        sign(&mut r, &params(&secret), PayloadHash::Body).unwrap();
        r.body = b"evil".to_vec();
        // Act
        let result = verify(&r, |_| Some(Secret::from(SK)));
        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn rejects_request_when_secret_differs() {
        // Arrange
        let secret = Secret::from(SK);
        let mut r = req(Method::Get, "http://127.0.0.1:9000/bucket/k");
        sign(&mut r, &params(&secret), PayloadHash::Body).unwrap();
        // Act
        let result = verify(&r, |_| Some(Secret::from("other")));
        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn verifies_presigned_url_when_signature_matches() {
        // Arrange
        let secret = Secret::from(SK);
        let r = req(Method::Get, "http://127.0.0.1:9000/bucket/a b.txt");
        let url = presign(&r, &params(&secret), 60).unwrap();
        let presigned = req(Method::Get, &url);
        // Act
        let who = verify(&presigned, |_| Some(Secret::from(SK)));
        // Assert
        assert_eq!(who.unwrap(), AK);
    }
}
