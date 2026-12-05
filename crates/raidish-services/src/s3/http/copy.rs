//! Copying objects (and parts) from another object.

use super::*;

// ---- copies ----------------------------------------------------------------

/// The source of a copy: its metadata and (a range of) its bytes.
pub(super) async fn open_source<R: Mutable>(
    fe: &Arc<Frontend<R>>,
    r: &Req,
    range: Option<std::ops::Range<u64>>,
) -> Result<(String, String, ObjectMeta, Body), Err3> {
    let src = r.h("x-amz-copy-source").unwrap_or("");
    let src = src.split('?').next().unwrap_or("");
    let src = String::from_utf8(sigv4::uri_decode(src.trim_start_matches('/'))).map_err(|_| {
        e3(
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            "Bad x-amz-copy-source",
        )
    })?;
    let (sb, sk) = src
        .split_once('/')
        .filter(|(b, k)| !b.is_empty() && !k.is_empty())
        .ok_or_else(|| {
            e3(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "Copy Source must mention the source bucket and key: sourcebucket/sourcekey",
            )
        })?;
    let (sb, sk) = (sb.to_string(), sk.to_string());
    if let Some(l) = fe.local(&sb)
        && let Local::S3(b) = &*l
    {
        let (meta, hold) = b.head_held(&sk).await?.ok_or(S3Error::NoSuchKey)?;
        if let Err(code) = conditions(r, "x-amz-copy-source-", &meta) {
            return Err(e3(
                code,
                "PreconditionFailed",
                "At least one of the pre-conditions you specified did not hold",
            ));
        }
        let (a, z) = match range {
            Some(rg) if meta.size == 0 || rg.end > meta.size => {
                return Err(e3(
                    StatusCode::BAD_REQUEST,
                    "InvalidRange",
                    "The specified copy source range is not satisfiable",
                ));
            }
            Some(rg) => (rg.start, rg.end - 1),
            None => (0, meta.size.saturating_sub(1)),
        };
        let body = if meta.size == 0 {
            empty()
        } else {
            object_body(b, &meta, hold, a, z)
        };
        return Ok((sb, sk, meta, body));
    }
    // Another node's: ask it, signing as one of ours.
    let route = fe
        .route(&sb)
        .filter(|r| r.format == DatasetFormat::S3)
        .ok_or_else(no_bucket)?;
    let owner = route.owner.ok_or_else(unavailable)?;
    let (ak, secret) = fe.auth().internal()?;
    let port = fe.config().s3_port().ok_or_else(unavailable)?;
    let path = format!(
        "/{}/{}",
        sigv4::uri_encode(sb.as_bytes(), true),
        sigv4::uri_encode(sk.as_bytes(), false)
    );
    let uri: hyper::Uri = path.parse().map_err(|_| no_bucket())?;
    let mut headers = HeaderMap::new();
    let host = format!("{}:{}", owner.addr, port);
    headers.insert(
        "host",
        HeaderValue::from_str(&host).map_err(|_| unavailable())?,
    );
    if let Some(rg) = range {
        headers.insert(
            "range",
            HeaderValue::from_str(&format!("bytes={}-{}", rg.start, rg.end - 1)).unwrap(),
        );
    }
    for n in [
        "if-match",
        "if-none-match",
        "if-modified-since",
        "if-unmodified-since",
    ] {
        if let Some(v) = r.h(&format!("x-amz-copy-source-{}", n))
            && let Ok(v) = HeaderValue::from_str(v)
        {
            headers.insert(n, v);
        }
    }
    let full_uri: hyper::Uri = format!("https://{}{}", host, path)
        .parse()
        .map_err(|_| unavailable())?;
    for (k, v) in sigv4::sign(
        &ak,
        &secret,
        &fe.config().region(),
        "s3",
        &Method::GET,
        &full_uri,
        &headers,
        b"",
    ) {
        headers.insert(
            hyper::header::HeaderName::from_bytes(k.as_bytes()).unwrap(),
            HeaderValue::from_str(&v).unwrap(),
        );
    }
    let mut req = Request::new(http_body_util::Empty::<Bytes>::new());
    *req.method_mut() = Method::GET;
    *req.uri_mut() = uri;
    *req.headers_mut() = headers;
    let resp = fhttp::proxy(fe.tls(), req, &owner.addr, port)
        .await
        .ok_or_else(unavailable)?;
    match resp.status() {
        StatusCode::OK | StatusCode::PARTIAL_CONTENT => {}
        StatusCode::NOT_FOUND => return Err(S3Error::NoSuchKey.into()),
        StatusCode::PRECONDITION_FAILED | StatusCode::NOT_MODIFIED => {
            return Err(e3(
                StatusCode::PRECONDITION_FAILED,
                "PreconditionFailed",
                "At least one of the pre-conditions you specified did not hold",
            ));
        }
        StatusCode::RANGE_NOT_SATISFIABLE => {
            return Err(e3(
                StatusCode::BAD_REQUEST,
                "InvalidRange",
                "The specified copy source range is not satisfiable",
            ));
        }
        s => return Err(e3(s, "InternalError", "Reading the copy source failed")),
    }
    let h = resp.headers();
    let get = |n: &str| h.get(n).and_then(|v| v.to_str().ok()).map(str::to_string);
    let meta = ObjectMeta {
        size: get("content-range")
            .and_then(|c| c.rsplit('/').next().and_then(|s| s.parse().ok()))
            .or_else(|| get("content-length").and_then(|s| s.parse().ok()))
            .unwrap_or(0),
        etag: get("etag")
            .unwrap_or_default()
            .trim_matches('"')
            .to_string(),
        last_modified_ms: get("last-modified")
            .and_then(|d| parse_http_date(&d))
            .unwrap_or(0),
        content_type: get("content-type"),
        headers: KEPT_HEADERS
            .iter()
            .filter_map(|k| get(k).map(|v| (k.to_string(), v)))
            .collect(),
        user: h
            .iter()
            .filter_map(|(k, v)| {
                k.as_str().strip_prefix("x-amz-meta-").map(|n| {
                    (
                        n.to_string(),
                        String::from_utf8_lossy(v.as_bytes()).into_owned(),
                    )
                })
            })
            .collect(),
        segments: Vec::new(),
    };
    Ok((sb, sk, meta, resp.into_body()))
}

/// Copy `body` into a new body of `bk`.
pub(super) async fn copy_into<R: Mutable>(
    bk: &Arc<Bucket<Pool, R>>,
    mut body: Body,
    expected: Option<u64>,
) -> Result<(Segment, [u8; 16]), Err3> {
    let mut w = bk.new_body(expected).await?;
    while let Some(f) = body.frame().await {
        let f = match f {
            Ok(f) => f,
            Err(e) => {
                w.abort().await;
                return Err(e3(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalError",
                    format!("reading the copy source: {}", e),
                ));
            }
        };
        if let Ok(d) = f.into_data()
            && let Err(e) = w.write(&d).await
        {
            w.abort().await;
            return Err(e.into());
        }
    }
    Ok(w.finish().await?)
}

pub(super) async fn copy_object<R: Mutable>(
    fe: &Arc<Frontend<R>>,
    bk: &Arc<Bucket<Pool, R>>,
    key: &str,
    r: &mut Req,
) -> Result<Response<Body>, Err3> {
    let replace = r
        .h("x-amz-metadata-directive")
        .is_some_and(|d| d.eq_ignore_ascii_case("REPLACE"));
    let (sb, sk, src, body) = open_source(fe, r, None).await?;
    if sb == bk.tree.name.as_str() && sk == key && !replace {
        return Err(e3(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "This copy request is illegal because it is trying to copy an object to itself without changing the object's metadata, storage class, website redirect location or encryption attributes.",
        ));
    }
    if src.size > MAX_PUT {
        return Err(e3(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "The specified copy source is larger than the maximum allowable size for a copy source: 5368709120",
        ));
    }
    let mut meta = if replace {
        meta_from(r)?
    } else {
        ObjectMeta {
            headers: src
                .headers
                .iter()
                .filter(|(k, _)| !k.starts_with("x-amz-checksum-"))
                .cloned()
                .collect(),
            ..src.clone()
        }
    };
    let (seg, md5) = copy_into(bk, body, Some(src.size)).await?;
    meta.size = seg.size;
    meta.etag = hex::encode(md5);
    meta.last_modified_ms = crate::cluster::now_ms();
    meta.segments = vec![seg];
    if let Err(e) = bk.put_object(key, meta.clone()).await {
        let _ = bk.discard(seg.body).await;
        return Err(e.into());
    }
    let mut x = Xml::new("CopyObjectResult");
    x.el("LastModified", &iso(meta.last_modified_ms))
        .el("ETag", &format!("\"{}\"", meta.etag));
    Ok(xml_response(StatusCode::OK, x.done("CopyObjectResult")))
}
