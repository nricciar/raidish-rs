//! The S3 REST API (path-style, and virtual-hosted under `s3_domain`):
//! buckets (list, create, delete, head, location), objects (put, get with
//! ranges and conditions, head, delete, batch delete, copy), listings (v1
//! and v2, prefixes, delimiters, pages), multipart uploads (create, parts,
//! copy parts, list, complete, abort). Requests are signed with SigV4
//! (headers or presigned URLs, plain or `aws-chunked` bodies).
//!
//! A request for a bucket another node runs is proxied there (see
//! `crate::frontend`); that node checks its signature.

use super::{Bucket, CHUNK, MAX_PUT, ObjectMeta, Part, Reading, S3Error, Segment};
use crate::committer::PoolAdmin;
use crate::dataset::DatasetFormat;
use crate::frontend::http::{self as fhttp, Body, BodyError, PayloadReader, empty, full};
use crate::frontend::{Frontend, Local, Located};
use crate::sigv4::{self, AuthError};
use crate::vdev::Pool;
use base64::Engine;
use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::body::{Frame, Incoming};
use hyper::header::{HeaderMap, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use md5::{Digest, Md5};
use raidish_core::role::Mutable;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::net::TcpListener;

const XMLNS: &str = "http://s3.amazonaws.com/doc/2006-03-01/";
/// Bucket subresources not supported (answered NotImplemented).
const UNSUPPORTED_BUCKET: &[&str] = &[
    "acl",
    "policy",
    "cors",
    "lifecycle",
    "tagging",
    "encryption",
    "website",
    "logging",
    "notification",
    "replication",
    "requestPayment",
    "object-lock",
    "ownershipControls",
    "publicAccessBlock",
    "accelerate",
    "analytics",
    "inventory",
    "metrics",
    "intelligent-tiering",
    "versions",
    "policyStatus",
];
const UNSUPPORTED_OBJECT: &[&str] = &[
    "acl",
    "tagging",
    "retention",
    "legal-hold",
    "torrent",
    "restore",
    "select",
    "attributes",
];
/// The standard headers an object keeps.
const KEPT_HEADERS: &[&str] = &[
    "content-encoding",
    "content-disposition",
    "cache-control",
    "content-language",
    "expires",
];
const MAX_USER_META: usize = 2048;

pub async fn serve<R: Mutable>(fe: Arc<Frontend<R>>, l: TcpListener) {
    fhttp::serve(l, fe.tls().https.clone(), move |req| {
        let fe = fe.clone();
        async move { handle(fe, req).await }
    })
    .await
}

/// An S3 error response.
#[derive(Debug)]
pub struct Err3 {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
}

fn e3(status: StatusCode, code: &'static str, message: impl Into<String>) -> Err3 {
    Err3 {
        status,
        code,
        message: message.into(),
    }
}

impl From<S3Error> for Err3 {
    fn from(e: S3Error) -> Self {
        use StatusCode as S;
        match e {
            S3Error::NoSuchKey => e3(
                S::NOT_FOUND,
                "NoSuchKey",
                "The specified key does not exist.",
            ),
            S3Error::NoSuchUpload => e3(
                S::NOT_FOUND,
                "NoSuchUpload",
                "The specified multipart upload does not exist.",
            ),
            S3Error::InvalidPart(m) => e3(S::BAD_REQUEST, "InvalidPart", m),
            S3Error::InvalidPartOrder => e3(
                S::BAD_REQUEST,
                "InvalidPartOrder",
                "The list of parts was not in ascending order.",
            ),
            S3Error::EntityTooSmall => e3(
                S::BAD_REQUEST,
                "EntityTooSmall",
                "Your proposed upload is smaller than the minimum allowed object size.",
            ),
            S3Error::EntityTooLarge => e3(
                S::BAD_REQUEST,
                "EntityTooLarge",
                "Your proposed upload exceeds the maximum allowed object size.",
            ),
            S3Error::KeyTooLong => e3(S::BAD_REQUEST, "KeyTooLongError", "Your key is too long."),
            S3Error::InvalidArgument(m) => e3(S::BAD_REQUEST, "InvalidArgument", m),
            S3Error::Unavailable => unavailable(),
            S3Error::Fs(e) => {
                use crate::types::ErrorKind as K;
                match e.kind() {
                    K::Invalid => e3(S::BAD_REQUEST, "InvalidArgument", e.message()),
                    // Its lease is someone else's, or no committer: later.
                    K::Unavailable | K::Conflict => {
                        e3(S::SERVICE_UNAVAILABLE, "ServiceUnavailable", e.message())
                    }
                    _ => e3(S::INTERNAL_SERVER_ERROR, "InternalError", e.to_string()),
                }
            }
        }
    }
}

impl From<AuthError> for Err3 {
    fn from(e: AuthError) -> Self {
        let status = match e {
            AuthError::Malformed(_) => StatusCode::BAD_REQUEST,
            _ => StatusCode::FORBIDDEN,
        };
        e3(status, e.s3_code(), e.message())
    }
}

impl From<BodyError> for Err3 {
    fn from(e: BodyError) -> Self {
        use StatusCode as S;
        match e {
            BodyError::Sha256Mismatch => e3(
                S::BAD_REQUEST,
                "XAmzContentSHA256Mismatch",
                "The provided 'x-amz-content-sha256' header does not match what was computed.",
            ),
            BodyError::BadChunkSignature => e3(
                S::FORBIDDEN,
                "SignatureDoesNotMatch",
                "A chunk signature does not match.",
            ),
            BodyError::BadChecksum(h) => e3(
                S::BAD_REQUEST,
                "BadDigest",
                format!(
                    "The {} you specified did not match the calculated checksum.",
                    h
                ),
            ),
            BodyError::Malformed(m) => e3(S::BAD_REQUEST, "InvalidRequest", m),
            BodyError::TooLarge => S3Error::EntityTooLarge.into(),
            BodyError::BadLength => e3(
                S::BAD_REQUEST,
                "IncompleteBody",
                "You did not provide the number of bytes specified by the Content-Length HTTP header.",
            ),
            BodyError::Io(m) => e3(S::BAD_REQUEST, "IncompleteBody", m),
        }
    }
}

fn unavailable() -> Err3 {
    e3(
        StatusCode::SERVICE_UNAVAILABLE,
        "SlowDown",
        "The bucket is moving between nodes; please retry.",
    )
}

fn no_bucket() -> Err3 {
    e3(
        StatusCode::NOT_FOUND,
        "NoSuchBucket",
        "The specified bucket does not exist",
    )
}

fn not_implemented(what: &str) -> Err3 {
    e3(
        StatusCode::NOT_IMPLEMENTED,
        "NotImplemented",
        format!("{} isn't supported by raidish", what),
    )
}

fn request_id() -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    format!("{:016X}", crate::fs::new_guid(n))
}

// ---- XML ----------------------------------------------------------------

pub fn esc(s: &str) -> String {
    let mut o = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => o.push_str("&amp;"),
            '<' => o.push_str("&lt;"),
            '>' => o.push_str("&gt;"),
            '"' => o.push_str("&quot;"),
            '\'' => o.push_str("&apos;"),
            c => o.push(c),
        }
    }
    o
}

/// A small XML writer.
struct Xml(String);

impl Xml {
    fn new(root: &str) -> Self {
        Xml(format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<{} xmlns=\"{}\">",
            root, XMLNS
        ))
    }
    fn open(&mut self, n: &str) -> &mut Self {
        self.0.push_str(&format!("<{}>", n));
        self
    }
    fn close(&mut self, n: &str) -> &mut Self {
        self.0.push_str(&format!("</{}>", n));
        self
    }
    fn el(&mut self, n: &str, v: &str) -> &mut Self {
        self.0.push_str(&format!("<{0}>{1}</{0}>", n, esc(v)));
        self
    }
    fn done(mut self, root: &str) -> String {
        self.0.push_str(&format!("</{}>", root));
        self.0
    }
}

/// A request body's XML; malformed is S3's `MalformedXML`.
fn parse_xml(b: &[u8]) -> Result<crate::xml::El, Err3> {
    std::str::from_utf8(b)
        .ok()
        .and_then(|x| crate::xml::parse_root(x).ok())
        .ok_or_else(|| {
            e3(
                StatusCode::BAD_REQUEST,
                "MalformedXML",
                "The XML you provided was not well-formed",
            )
        })
}

// ---- times ----------------------------------------------------------------

fn iso(ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(ms as i64)
        .unwrap_or_default()
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}

fn http_date(ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(ms as i64)
        .unwrap_or_default()
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string()
}

fn parse_http_date(s: &str) -> Option<u64> {
    chrono::DateTime::parse_from_rfc2822(s)
        .ok()
        .map(|d| d.timestamp_millis() as u64)
}

// ---- requests --------------------------------------------------------------

/// What a request is addressed to.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Target {
    Service,
    Bucket(String),
    Object(String, String),
}

fn target<R: Mutable>(
    fe: &Frontend<R>,
    method: &Method,
    uri: &hyper::Uri,
    headers: &HeaderMap,
) -> Result<Target, Err3> {
    let host = headers
        .get("host")
        .and_then(|h| h.to_str().ok())
        .map(str::to_string)
        .or_else(|| uri.authority().map(|a| a.as_str().to_string()))
        .unwrap_or_default();
    let host = host.rsplit_once(':').map_or(host.as_str(), |(h, p)| {
        if p.bytes().all(|b| b.is_ascii_digit()) {
            h
        } else {
            host.as_str()
        }
    });
    let path = uri.path();
    let decode = |s: &str| {
        String::from_utf8(sigv4::uri_decode(s)).map_err(|_| {
            e3(
                StatusCode::BAD_REQUEST,
                "InvalidURI",
                "Couldn't parse the specified URI.",
            )
        })
    };
    if let Some(domain) = &fe.config().s3_domain
        && let Some(b) = host.strip_suffix(&format!(".{}", domain))
        && !b.is_empty()
    {
        let key = decode(path.strip_prefix('/').unwrap_or(path))?;
        return Ok(if key.is_empty() {
            Target::Bucket(b.to_string())
        } else {
            Target::Object(b.to_string(), key)
        });
    }
    let rest = path.strip_prefix('/').unwrap_or(path);
    if rest.is_empty() {
        let _ = method;
        return Ok(Target::Service);
    }
    let (b, key) = rest.split_once('/').unwrap_or((rest, ""));
    let b = decode(b)?;
    let key = decode(key)?;
    Ok(if key.is_empty() {
        Target::Bucket(b)
    } else {
        Target::Object(b, key)
    })
}

/// A request, parsed and authenticated.
struct Req {
    method: Method,
    headers: HeaderMap,
    query: Vec<(String, String)>,
    signed: sigv4::Signed,
    body: Option<Incoming>,
}

impl Req {
    fn q(&self, k: &str) -> Option<&str> {
        self.query
            .iter()
            .find(|(n, _)| n == k)
            .map(|(_, v)| v.as_str())
    }
    fn has(&self, k: &str) -> bool {
        self.query.iter().any(|(n, _)| n == k)
    }
    fn h(&self, k: &str) -> Option<&str> {
        self.headers.get(k).and_then(|v| v.to_str().ok())
    }
    fn reader(&mut self) -> PayloadReader {
        PayloadReader::new(
            self.body.take().expect("one body"),
            self.signed.payload.clone(),
            self.signed.chunks.clone(),
            &self.headers,
        )
    }
    /// The whole (small) body, checked.
    async fn small_body(&mut self, max: usize) -> Result<Vec<u8>, Err3> {
        let mut r = self.reader();
        let mut out = Vec::new();
        while let Some(d) = r.next().await? {
            out.extend_from_slice(&d);
            if out.len() > max {
                return Err(BodyError::TooLarge.into());
            }
        }
        if let Some(md5) = self.h("content-md5") {
            let got = base64::engine::general_purpose::STANDARD.encode(Md5::digest(&out));
            if got != md5 {
                return Err(e3(
                    StatusCode::BAD_REQUEST,
                    "BadDigest",
                    "The Content-MD5 you specified did not match what we received.",
                ));
            }
        }
        Ok(out)
    }
}

async fn handle<R: Mutable>(fe: Arc<Frontend<R>>, req: Request<Incoming>) -> Response<Body> {
    let rid = request_id();
    let head = req.method() == Method::HEAD;
    let resource = req.uri().path().to_string();
    let mut resp = match route(&fe, req).await {
        Ok(r) => r,
        Err(e) => {
            let body = if head {
                empty()
            } else {
                full(format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{}</Code><Message>{}</Message><Resource>{}</Resource><RequestId>{}</RequestId></Error>",
                    e.code,
                    esc(&e.message),
                    esc(&resource),
                    rid
                ))
            };
            let mut r = fhttp::status(e.status, body);
            r.headers_mut()
                .insert("content-type", HeaderValue::from_static("application/xml"));
            r
        }
    };
    if let Ok(v) = HeaderValue::from_str(&rid) {
        resp.headers_mut().insert("x-amz-request-id", v.clone());
        resp.headers_mut().insert("x-amz-id-2", v);
    }
    resp.headers_mut()
        .insert("server", HeaderValue::from_static("raidish"));
    resp
}

async fn route<R: Mutable>(
    fe: &Arc<Frontend<R>>,
    req: Request<Incoming>,
) -> Result<Response<Body>, Err3> {
    let t = target(fe, req.method(), req.uri(), req.headers())?;
    let bucket_name = match &t {
        Target::Bucket(b) | Target::Object(b, _) => Some(b.clone()),
        Target::Service => None,
    };
    let mut local = None;
    let mut exists = false;
    if let Some(b) = &bucket_name {
        match fe.locate(b, DatasetFormat::S3, fhttp::forwarded(&req), Local::bucket) {
            Located::Here(bk) => {
                local = Some(bk);
                exists = true;
            }
            Located::There(o) => {
                let port = fe.config().s3_port().ok_or_else(unavailable)?;
                return fhttp::proxy(fe.tls(), req, &o.addr, port)
                    .await
                    .ok_or_else(unavailable);
            }
            Located::Unavailable => return Err(unavailable()),
            // Only a bucket's creation goes on (below).
            Located::Missing => {}
        }
    }
    let (parts, body) = req.into_parts();
    let signed = sigv4::verify(
        fe.auth(),
        "s3",
        &parts.method,
        &parts.uri,
        &parts.headers,
        None,
    )?;
    // A readonly token's keys read (GET, HEAD) and nothing else.
    if !matches!(parts.method, Method::GET | Method::HEAD)
        && fe.auth().role(&signed.access_key) < crate::pki::Role::Admin
    {
        return Err(e3(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "Access Denied: this access key is read-only",
        ));
    }
    let mut r = Req {
        query: sigv4::query_pairs(parts.uri.query()),
        method: parts.method,

        headers: parts.headers,
        signed,
        body: Some(body),
    };
    match (t, local) {
        (Target::Service, _) => match r.method {
            Method::GET => list_buckets(fe),
            _ => Err(e3(
                StatusCode::METHOD_NOT_ALLOWED,
                "MethodNotAllowed",
                "The specified method is not allowed against this resource.",
            )),
        },
        (Target::Bucket(b), None) if !exists => {
            if r.method == Method::PUT && r.query.is_empty() {
                create_bucket(fe, &b, &mut r).await
            } else {
                Err(no_bucket())
            }
        }
        (Target::Object(..), None) => Err(no_bucket()),
        (Target::Bucket(_), None) => Err(unavailable()),
        (Target::Bucket(_), Some(bk)) => bucket_op(fe, &bk, &mut r).await,
        (Target::Object(_, key), Some(bk)) => object_op(fe, &bk, &key, &mut r).await,
    }
}

fn xml_response(status: StatusCode, xml: String) -> Response<Body> {
    let mut r = fhttp::status(status, full(xml));
    r.headers_mut()
        .insert("content-type", HeaderValue::from_static("application/xml"));
    r
}

fn ok_empty(status: StatusCode) -> Response<Body> {
    fhttp::status(status, empty())
}

mod buckets;
mod copy;
mod multipart;
mod objects;

use buckets::*;
use copy::*;
use multipart::*;
use objects::*;

#[cfg(test)]
#[path = "../../tests/s3_http_tests.rs"]
mod tests;
