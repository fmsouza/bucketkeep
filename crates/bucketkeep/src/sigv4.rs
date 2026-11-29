//! AWS Signature Version 4 for S3: header signing, presigned URLs, and verification (used by
//! the in-memory test server to prove every request bucketkeep sends would be accepted).

use crate::crypto::{ct_eq, hmac_sha256, sha256};
use crate::encoding::{hex, percent};
use crate::http::{HttpRequest, Url};
use crate::time::{Timestamp, parse_iso8601};
use crate::{Error, Result, Secret};

const ALGORITHM: &str = "AWS4-HMAC-SHA256";
/// The payload-hash value that opts out of signing the body (TLS protects it in transit).
pub const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";
/// Longest validity S3 accepts for a presigned URL: seven days.
pub const MAX_PRESIGN_SECS: u32 = 604_800;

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

fn canonical_uri(url: &Url) -> String {
    percent::encode(&url.path, true)
}

fn canonical_query(pairs: &[(String, String)], skip_signature: bool) -> String {
    let mut encoded: Vec<(String, String)> = pairs
        .iter()
        .filter(|(k, _)| !(skip_signature && k == "X-Amz-Signature"))
        .map(|(k, v)| (percent::encode(k, false), percent::encode(v, false)))
        .collect();
    encoded.sort();
    encoded
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn canonical_value(v: &str) -> String {
    v.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Lowercased, sorted `(name, value)` pairs for the named headers (all of them when `only` is
/// `None`). Repeated headers are joined with commas, as SigV4 specifies.
fn canonical_headers(req: &HttpRequest, only: Option<&[&str]>) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for (k, v) in req.headers.iter() {
        let name = k.to_ascii_lowercase();
        if name == "authorization" || only.is_some_and(|o| !o.contains(&name.as_str())) {
            continue;
        }
        let value = canonical_value(v);
        match out.iter_mut().find(|(n, _)| *n == name) {
            Some((_, existing)) => {
                existing.push(',');
                existing.push_str(&value);
            }
            None => out.push((name, value)),
        }
    }
    if !out.iter().any(|(n, _)| n == "host") && only.is_none_or(|o| o.contains(&"host")) {
        out.push(("host".into(), req.url.host_header()));
    }
    out.sort();
    out
}

fn canonical_request(
    req: &HttpRequest,
    query: &str,
    headers: &[(String, String)],
    payload: &str,
) -> String {
    let mut out = String::new();
    out.push_str(req.method.as_str());
    out.push('\n');
    out.push_str(&canonical_uri(&req.url));
    out.push('\n');
    out.push_str(query);
    out.push('\n');
    for (k, v) in headers {
        out.push_str(k);
        out.push(':');
        out.push_str(v);
        out.push('\n');
    }
    out.push('\n');
    out.push_str(&signed_names(headers));
    out.push('\n');
    out.push_str(payload);
    out
}

fn signed_names(headers: &[(String, String)]) -> String {
    headers
        .iter()
        .map(|(k, _)| k.as_str())
        .collect::<Vec<_>>()
        .join(";")
}

fn scope(date: &str, region: &str, service: &str) -> String {
    format!("{date}/{region}/{service}/aws4_request")
}

fn signing_key(secret: &Secret, date: &str, region: &str, service: &str) -> [u8; 32] {
    let mut k = Vec::with_capacity(4 + secret.expose().len());
    k.extend_from_slice(b"AWS4");
    k.extend_from_slice(secret.expose());
    let k_date = hmac_sha256(&k, date.as_bytes());
    k.fill(0);
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    hmac_sha256(&k_service, b"aws4_request")
}

fn signature(
    secret: &Secret,
    amz_date: &str,
    scope_date: &str,
    region: &str,
    service: &str,
    canonical: &str,
) -> String {
    let string_to_sign = format!(
        "{ALGORITHM}\n{amz_date}\n{}\n{}",
        scope(scope_date, region, service),
        hex::encode(&sha256(canonical.as_bytes()))
    );
    let key = signing_key(secret, scope_date, region, service);
    hex::encode(&hmac_sha256(&key, string_to_sign.as_bytes()))
}

/// Sign `req` in place: sets `x-amz-date`, `x-amz-content-sha256`, `x-amz-security-token` (if
/// any) and `Authorization`. Every header present on the request is signed, so a proxy that
/// alters one invalidates the signature.
pub fn sign(req: &mut HttpRequest, p: &SigningParams<'_>, payload: PayloadHash) {
    let amz_date = p.time.amz_date();
    let payload_hash = match payload {
        PayloadHash::Body => hex::encode(&sha256(&req.body)),
        PayloadHash::Unsigned => UNSIGNED_PAYLOAD.to_string(),
        PayloadHash::Precomputed(h) => h,
    };
    req.headers.set("x-amz-date", amz_date.clone());
    req.headers
        .set("x-amz-content-sha256", payload_hash.clone());
    if let Some(token) = p.session_token {
        req.headers.set(
            "x-amz-security-token",
            String::from_utf8_lossy(token.expose()).into_owned(),
        );
    }
    let headers = canonical_headers(req, None);
    let canonical = canonical_request(
        req,
        &canonical_query(&req.url.query, false),
        &headers,
        &payload_hash,
    );
    let date = p.time.date_stamp();
    let sig = signature(
        p.secret_access_key,
        &amz_date,
        &date,
        p.region,
        p.service,
        &canonical,
    );
    req.headers.set(
        "Authorization",
        format!(
            "{ALGORITHM} Credential={}/{},SignedHeaders={},Signature={sig}",
            p.access_key_id,
            scope(&date, p.region, p.service),
            signed_names(&headers)
        ),
    );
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
    let amz_date = p.time.amz_date();
    let date = p.time.date_stamp();
    let mut url = req.url.clone();
    let headers = canonical_headers(req, None);
    url.query.push(("X-Amz-Algorithm".into(), ALGORITHM.into()));
    url.query.push((
        "X-Amz-Credential".into(),
        format!("{}/{}", p.access_key_id, scope(&date, p.region, p.service)),
    ));
    url.query.push(("X-Amz-Date".into(), amz_date.clone()));
    url.query
        .push(("X-Amz-Expires".into(), expires_secs.to_string()));
    if let Some(token) = p.session_token {
        url.query.push((
            "X-Amz-Security-Token".into(),
            String::from_utf8_lossy(token.expose()).into_owned(),
        ));
    }
    url.query
        .push(("X-Amz-SignedHeaders".into(), signed_names(&headers)));
    let probe = HttpRequest {
        url: url.clone(),
        ..req.clone()
    };
    let canonical = canonical_request(
        &probe,
        &canonical_query(&url.query, false),
        &headers,
        UNSIGNED_PAYLOAD,
    );
    let sig = signature(
        p.secret_access_key,
        &amz_date,
        &date,
        p.region,
        p.service,
        &canonical,
    );
    url.query.push(("X-Amz-Signature".into(), sig));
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
/// access key. Returns the access key on success. Used by the in-memory S3 server; production
/// code never needs to verify.
pub fn verify(req: &HttpRequest, lookup: impl Fn(&str) -> Option<Secret>) -> Result<String> {
    let denied = |why: &str| Error::invalid("signature", why.to_string());
    let q = |name: &str| {
        req.url
            .query
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    };
    let (claimed, query, payload) = if let Some(sig) = q("X-Amz-Signature") {
        let (access_key, scope_date, region, service) =
            parse_credential(q("X-Amz-Credential").ok_or_else(|| denied("no credential"))?)?;
        let claimed = Claimed {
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
        };
        (
            claimed,
            canonical_query(&req.url.query, true),
            UNSIGNED_PAYLOAD.to_string(),
        )
    } else {
        let auth = req
            .headers
            .get("authorization")
            .ok_or_else(|| denied("no authorization"))?;
        let claimed = claimed_from_header(auth, req)?;
        let payload = req
            .headers
            .get("x-amz-content-sha256")
            .ok_or_else(|| denied("no x-amz-content-sha256"))?
            .to_string();
        if payload != UNSIGNED_PAYLOAD
            && !ct_eq(
                payload.as_bytes(),
                hex::encode(&sha256(&req.body)).as_bytes(),
            )
        {
            return Err(denied("body does not match x-amz-content-sha256"));
        }
        (claimed, canonical_query(&req.url.query, false), payload)
    };
    if !claimed.amz_date.starts_with(&claimed.scope_date) {
        return Err(denied("date outside the credential scope"));
    }
    parse_amz_date(&claimed.amz_date)?;
    let secret = lookup(&claimed.access_key).ok_or_else(|| denied("unknown access key"))?;
    let names: Vec<&str> = claimed.signed.iter().map(String::as_str).collect();
    let headers = canonical_headers(req, Some(&names));
    if headers.len() != names.len() {
        return Err(denied("a signed header is missing"));
    }
    let canonical = canonical_request(req, &query, &headers, &payload);
    let expected = signature(
        &secret,
        &claimed.amz_date,
        &claimed.scope_date,
        &claimed.region,
        &claimed.service,
        &canonical,
    );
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
        sign(&mut r, &params(&secret), PayloadHash::Body);
        // Assert
        assert_eq!(
            signature(&r),
            "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
        assert_eq!(
            r.headers.get("authorization").unwrap(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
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
        sign(&mut r, &params(&secret), PayloadHash::Body);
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
        sign(&mut r, &params(&secret), PayloadHash::Body);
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
        sign(&mut r, &params(&secret), PayloadHash::Body);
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
        sign(&mut r, &p, PayloadHash::Unsigned);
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
        sign(&mut r, &params(&secret), PayloadHash::Body);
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
        sign(&mut r, &params(&secret), PayloadHash::Body);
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
        sign(&mut r, &params(&secret), PayloadHash::Body);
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
