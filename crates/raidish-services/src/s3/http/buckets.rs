//! The service (listing and creating buckets) and bucket operations.

use super::*;

// ---- the service ------------------------------------------------------------

pub(super) fn list_buckets<R: Mutable>(fe: &Frontend<R>) -> Result<Response<Body>, Err3> {
    let mut x = Xml::new("ListAllMyBucketsResult");
    x.open("Owner")
        .el("ID", "raidish")
        .el("DisplayName", "raidish")
        .close("Owner")
        .open("Buckets");
    for (name, r) in fe.routes() {
        if r.format != DatasetFormat::S3 {
            continue;
        }
        x.open("Bucket")
            .el("Name", &name)
            .el("CreationDate", &iso(r.created_ms))
            .close("Bucket");
    }
    x.close("Buckets");
    Ok(xml_response(
        StatusCode::OK,
        x.done("ListAllMyBucketsResult"),
    ))
}

pub(super) async fn create_bucket<R: Mutable>(
    fe: &Arc<Frontend<R>>,
    name: &str,
    r: &mut Req,
) -> Result<Response<Body>, Err3> {
    let bucket = crate::types::BucketName::try_from(name)
        .map_err(|e| e3(StatusCode::BAD_REQUEST, "InvalidBucketName", e.to_string()))?;
    let body = r.small_body(64 * 1024).await?;
    if !body.iter().all(|b| b.is_ascii_whitespace()) {
        let x = parse_xml(&body)?;
        if let Some(loc) = x.text_of("LocationConstraint")
            && !loc.is_empty()
            && loc != fe.config().region()
        {
            return Err(e3(
                StatusCode::BAD_REQUEST,
                "IllegalLocationConstraintException",
                format!("This node's region is {}", fe.config().region()),
            ));
        }
    }
    let req = crate::committer::CreateDataset {
        name: bucket.into(),

        format: DatasetFormat::S3,
        props: Default::default(),
    };
    match fe.committer().create_dataset(&req).await {
        Ok(()) => {}
        Err(e) => {
            if e.kind() == crate::types::ErrorKind::Exists {
                return Err(e3(
                    StatusCode::CONFLICT,
                    "BucketAlreadyExists",
                    "The requested bucket name is not available.",
                ));
            }
            return Err(e3(
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailable",
                e.to_string(),
            ));
        }
    }
    // Answer once it's served somewhere (the agents place it).
    let n = name.to_string();
    fe.wait_routes(20, |routes| {
        routes.get(&n).is_some_and(|r| r.owner.is_some())
    })
    .await;
    let mut resp = ok_empty(StatusCode::OK);
    if let Ok(v) = HeaderValue::from_str(&format!("/{}", name)) {
        resp.headers_mut().insert("location", v);
    }
    Ok(resp)
}

// ---- buckets ---------------------------------------------------------------

pub(super) async fn bucket_op<R: Mutable>(
    fe: &Arc<Frontend<R>>,
    bk: &Arc<Bucket<Pool, R>>,
    r: &mut Req,
) -> Result<Response<Body>, Err3> {
    if let Some(sub) = UNSUPPORTED_BUCKET.iter().find(|s| r.has(s)) {
        return Err(not_implemented(&format!(
            "the bucket's {} subresource",
            sub
        )));
    }
    match r.method.clone() {
        Method::HEAD => {
            let mut resp = ok_empty(StatusCode::OK);
            if let Ok(v) = HeaderValue::from_str(&fe.config().region()) {
                resp.headers_mut().insert("x-amz-bucket-region", v);
            }
            Ok(resp)
        }
        Method::GET if r.has("location") => {
            let region = fe.config().region();
            let v = if region == "us-east-1" {
                String::new()
            } else {
                region
            };
            Ok(xml_response(
                StatusCode::OK,
                format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<LocationConstraint xmlns=\"{}\">{}</LocationConstraint>",
                    XMLNS,
                    esc(&v)
                ),
            ))
        }
        Method::GET if r.has("versioning") => Ok(xml_response(
            StatusCode::OK,
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<VersioningConfiguration xmlns=\"{}\"/>",
                XMLNS
            ),
        )),
        Method::GET if r.has("uploads") => list_uploads(bk, r).await,
        Method::GET => list_objects(bk, r).await,
        Method::PUT => Err(e3(
            StatusCode::CONFLICT,
            "BucketAlreadyOwnedByYou",
            "Your previous request to create the named bucket succeeded and you already own it.",
        )),
        Method::DELETE => delete_bucket(fe, bk).await,
        Method::POST if r.has("delete") => delete_objects(bk, r).await,
        _ => Err(not_implemented("this bucket request")),
    }
}

pub(super) async fn delete_bucket<R: Mutable>(
    fe: &Arc<Frontend<R>>,
    bk: &Arc<Bucket<Pool, R>>,
) -> Result<Response<Body>, Err3> {
    let not_empty = || {
        e3(
            StatusCode::CONFLICT,
            "BucketNotEmpty",
            "The bucket you tried to delete is not empty",
        )
    };
    if !bk.is_empty().await? {
        return Err(not_empty());
    }
    // Reopened when this ends, whichever way (I-35), unless deleted.
    let closed = bk.close();
    if !bk.is_empty().await? {
        return Err(not_empty());
    }
    match fe.delete_service(&bk.tree.name).await {
        Ok(true) => {
            closed.keep();
            Ok(ok_empty(StatusCode::NO_CONTENT))
        }
        Ok(false) => Err(no_bucket()),
        Err(m) => Err(e3(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", m)),
    }
}

pub(super) fn token_encode(s: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(s)
}

pub(super) fn token_decode(s: &str) -> Result<String, Err3> {
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(s)
        .ok()
        .and_then(|b| String::from_utf8(b).ok())
        .ok_or_else(|| {
            e3(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "The continuation token provided is incorrect",
            )
        })
}

pub(super) async fn list_objects<R: Mutable>(
    bk: &Arc<Bucket<Pool, R>>,
    r: &Req,
) -> Result<Response<Body>, Err3> {
    let v2 = r.q("list-type") == Some("2");
    let prefix = r.q("prefix").unwrap_or("").to_string();
    let delimiter = r
        .q("delimiter")
        .filter(|d| !d.is_empty())
        .map(str::to_string);
    let max: usize = match r.q("max-keys") {
        Some(m) => m
            .parse::<i64>()
            .map_err(|_| {
                e3(
                    StatusCode::BAD_REQUEST,
                    "InvalidArgument",
                    "Provided max-keys not an integer or within integer range",
                )
            })?
            .clamp(0, 1000) as usize,
        None => 1000,
    };
    let url = r.q("encoding-type") == Some("url");
    let enc = |s: &str| {
        if url {
            sigv4::uri_encode(s.as_bytes(), false)
        } else {
            s.to_string()
        }
    };
    let after = if v2 {
        match r.q("continuation-token") {
            Some(t) => Some(token_decode(t)?),
            None => r.q("start-after").map(str::to_string),
        }
    } else {
        r.q("marker").map(str::to_string)
    };
    let l = bk
        .list(&prefix, after.as_deref(), delimiter.as_deref(), max)
        .await?;
    let mut x = Xml::new("ListBucketResult");
    x.el("Name", &bk.tree.name).el("Prefix", &enc(&prefix));
    if let Some(d) = &delimiter {
        x.el("Delimiter", &enc(d));
    }
    x.el("MaxKeys", &max.to_string());
    if url {
        x.el("EncodingType", "url");
    }
    x.el("IsTruncated", if l.truncated { "true" } else { "false" });
    if v2 {
        x.el(
            "KeyCount",
            &(l.objects.len() + l.prefixes.len()).to_string(),
        );
        if let Some(t) = r.q("continuation-token") {
            x.el("ContinuationToken", t);
        }
        if let Some(s) = r.q("start-after") {
            x.el("StartAfter", &enc(s));
        }
        if l.truncated
            && let Some(last) = &l.last
        {
            x.el("NextContinuationToken", &token_encode(last));
        }
    } else {
        x.el("Marker", &enc(r.q("marker").unwrap_or("")));
        if l.truncated
            && let Some(last) = &l.last
        {
            x.el("NextMarker", &enc(last));
        }
    }
    let owner = !v2 || r.q("fetch-owner") == Some("true");
    for (k, m) in &l.objects {
        x.open("Contents")
            .el("Key", &enc(k))
            .el("LastModified", &iso(m.last_modified_ms))
            .el("ETag", &format!("\"{}\"", m.etag))
            .el("Size", &m.size.to_string())
            .el("StorageClass", "STANDARD");
        if owner {
            x.open("Owner")
                .el("ID", "raidish")
                .el("DisplayName", "raidish")
                .close("Owner");
        }
        x.close("Contents");
    }
    for p in &l.prefixes {
        x.open("CommonPrefixes")
            .el("Prefix", &enc(p))
            .close("CommonPrefixes");
    }
    Ok(xml_response(StatusCode::OK, x.done("ListBucketResult")))
}

pub(super) async fn delete_objects<R: Mutable>(
    bk: &Arc<Bucket<Pool, R>>,
    r: &mut Req,
) -> Result<Response<Body>, Err3> {
    let body = r.small_body(2 << 20).await?;
    let x = parse_xml(&body)?;
    let quiet = x.text_of("Quiet").as_deref() == Some("true");
    let keys: Vec<String> = x
        .find_all("Object")
        .filter_map(|o| o.text_of("Key"))
        .collect();
    if keys.len() > 1000 {
        return Err(e3(
            StatusCode::BAD_REQUEST,
            "MalformedXML",
            "At most 1000 keys per request",
        ));
    }
    let mut out = Xml::new("DeleteResult");
    for k in keys {
        match bk.delete_object(&k).await {
            Ok(_) => {
                if !quiet {
                    out.open("Deleted").el("Key", &k).close("Deleted");
                }
            }
            Err(e) => {
                let e: Err3 = e.into();
                out.open("Error")
                    .el("Key", &k)
                    .el("Code", e.code)
                    .el("Message", &e.message)
                    .close("Error");
            }
        }
    }
    Ok(xml_response(StatusCode::OK, out.done("DeleteResult")))
}

pub(super) async fn list_uploads<R: Mutable>(
    bk: &Arc<Bucket<Pool, R>>,
    r: &Req,
) -> Result<Response<Body>, Err3> {
    let max: usize = r
        .q("max-uploads")
        .and_then(|m| m.parse().ok())
        .unwrap_or(1000usize)
        .min(1000);
    let prefix = r.q("prefix").unwrap_or("");
    let key_marker = r.q("key-marker").unwrap_or("");
    let id_marker = r.q("upload-id-marker");
    // By key, then id (uploads are kept by id).
    let mut all: Vec<(String, super::super::Upload)> = bk
        .uploads(None, usize::MAX)
        .await?
        .into_iter()
        .filter(|(_, u)| u.key.starts_with(prefix))
        .filter(|(id, u)| {
            u.key.as_str() > key_marker
                || (u.key == key_marker && id_marker.is_some_and(|m| id.as_str() > m))
        })
        .collect();
    all.sort_by(|a, b| (&a.1.key, &a.0).cmp(&(&b.1.key, &b.0)));
    let truncated = all.len() > max;
    all.truncate(max);
    let mut x = Xml::new("ListMultipartUploadsResult");
    x.el("Bucket", &bk.tree.name)
        .el("KeyMarker", key_marker)
        .el("UploadIdMarker", id_marker.unwrap_or(""))
        .el("Prefix", prefix)
        .el("MaxUploads", &max.to_string())
        .el("IsTruncated", if truncated { "true" } else { "false" });
    if truncated && let Some((id, u)) = all.last() {
        x.el("NextKeyMarker", &u.key).el("NextUploadIdMarker", id);
    }
    for (id, u) in &all {
        x.open("Upload")
            .el("Key", &u.key)
            .el("UploadId", id)
            .open("Initiator")
            .el("ID", "raidish")
            .el("DisplayName", "raidish")
            .close("Initiator")
            .open("Owner")
            .el("ID", "raidish")
            .el("DisplayName", "raidish")
            .close("Owner")
            .el("StorageClass", "STANDARD")
            .el("Initiated", &iso(u.initiated_ms))
            .close("Upload");
    }
    Ok(xml_response(
        StatusCode::OK,
        x.done("ListMultipartUploadsResult"),
    ))
}
