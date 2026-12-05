//! Object operations: put, get, head, delete, and their conditions.

use super::*;

// ---- objects ---------------------------------------------------------------

pub(super) async fn object_op<R: Mutable>(
    fe: &Arc<Frontend<R>>,
    bk: &Arc<Bucket<Pool, R>>,
    key: &str,
    r: &mut Req,
) -> Result<Response<Body>, Err3> {
    if let Some(sub) = UNSUPPORTED_OBJECT.iter().find(|s| r.has(s)) {
        return Err(not_implemented(&format!(
            "the object's {} subresource",
            sub
        )));
    }
    match r.method.clone() {
        Method::PUT if r.has("uploadId") => {
            if r.h("x-amz-copy-source").is_some() {
                upload_part_copy(fe, bk, r).await
            } else {
                upload_part(bk, r).await
            }
        }
        Method::PUT if r.h("x-amz-copy-source").is_some() => copy_object(fe, bk, key, r).await,
        Method::PUT => put_object(bk, key, r).await,
        Method::GET if r.has("uploadId") => list_parts(bk, key, r).await,
        Method::GET | Method::HEAD => get_object(bk, key, r).await,
        Method::DELETE if r.has("uploadId") => {
            bk.abort(r.q("uploadId").unwrap_or("")).await?;
            Ok(ok_empty(StatusCode::NO_CONTENT))
        }
        Method::DELETE => {
            bk.delete_object(key).await?;
            Ok(ok_empty(StatusCode::NO_CONTENT))
        }
        Method::POST if r.has("uploads") => create_upload(bk, key, r).await,
        Method::POST if r.has("uploadId") => complete_upload(fe, bk, key, r).await,
        _ => Err(not_implemented("this object request")),
    }
}

/// The metadata a PUT (or a copy with REPLACE, or a new upload) gives.
pub(super) fn meta_from(r: &Req) -> Result<ObjectMeta, Err3> {
    let mut headers = Vec::new();
    for h in KEPT_HEADERS {
        if let Some(v) = r.h(h) {
            let v = if *h == "content-encoding" {
                // aws-chunked is how it was sent, not what it is.
                v.split(',')
                    .map(str::trim)
                    .filter(|e| !e.eq_ignore_ascii_case("aws-chunked"))
                    .collect::<Vec<_>>()
                    .join(",")
            } else {
                v.to_string()
            };
            if !v.is_empty() {
                headers.push((h.to_string(), v));
            }
        }
    }
    let mut user = Vec::new();
    let mut size = 0;
    for (k, v) in &r.headers {
        if let Some(n) = k.as_str().strip_prefix("x-amz-meta-") {
            let v = String::from_utf8_lossy(v.as_bytes()).into_owned();
            size += n.len() + v.len();
            user.push((n.to_string(), v));
        }
    }
    if size > MAX_USER_META {
        return Err(e3(
            StatusCode::BAD_REQUEST,
            "MetadataTooLarge",
            "Your metadata headers exceed the maximum allowed metadata size.",
        ));
    }
    user.sort();
    Ok(ObjectMeta {
        size: 0,
        etag: String::new(),
        last_modified_ms: 0,
        content_type: Some(
            r.h("content-type")
                .unwrap_or("binary/octet-stream")
                .to_string(),
        ),
        headers,
        user,
        segments: Vec::new(),
    })
}

/// Read the request's body into a new body of `bk`: the body, its MD5,
/// the checksums it was sent with.
pub(super) async fn receive<R: Mutable>(
    bk: &Arc<Bucket<Pool, R>>,
    r: &mut Req,
) -> Result<(Segment, [u8; 16], Vec<(String, String)>), Err3> {
    let mut rd = r.reader();
    if rd.expected.is_some_and(|n| n > MAX_PUT) {
        return Err(S3Error::EntityTooLarge.into());
    }
    let mut w = bk.new_body(rd.expected).await?;
    loop {
        match rd.next().await {
            Ok(Some(d)) => {
                if let Err(e) = w.write(&d).await {
                    w.abort().await;
                    return Err(e.into());
                }
                if w.size > MAX_PUT {
                    w.abort().await;
                    return Err(S3Error::EntityTooLarge.into());
                }
            }
            Ok(None) => break,
            Err(e) => {
                w.abort().await;
                return Err(e.into());
            }
        }
    }
    let (seg, md5) = w.finish().await?;
    if let Some(want) = r.h("content-md5") {
        let got = base64::engine::general_purpose::STANDARD.encode(md5);
        if got != want {
            let _ = bk.discard(seg.body).await;
            return Err(e3(
                StatusCode::BAD_REQUEST,
                "BadDigest",
                "The Content-MD5 you specified did not match what we received.",
            ));
        }
    }
    Ok((seg, md5, rd.verified.clone()))
}

pub(super) fn etag_header(resp: &mut Response<Body>, etag: &str) {
    if let Ok(v) = HeaderValue::from_str(&format!("\"{}\"", etag)) {
        resp.headers_mut().insert("etag", v);
    }
}

pub(super) async fn put_object<R: Mutable>(
    bk: &Arc<Bucket<Pool, R>>,
    key: &str,
    r: &mut Req,
) -> Result<Response<Body>, Err3> {
    if key.len() > super::super::MAX_KEY {
        return Err(S3Error::KeyTooLong.into());
    }
    let mut meta = meta_from(r)?;
    let (seg, md5, sums) = receive(bk, r).await?;
    meta.size = seg.size;
    meta.etag = hex::encode(md5);
    meta.last_modified_ms = crate::cluster::now_ms();
    meta.segments = vec![seg];
    meta.headers.extend(sums.iter().cloned());
    if let Err(e) = bk.put_object(key, meta.clone()).await {
        let _ = bk.discard(seg.body).await;
        return Err(e.into());
    }
    let mut resp = ok_empty(StatusCode::OK);
    etag_header(&mut resp, &meta.etag);
    for (k, v) in sums {
        if let (Ok(n), Ok(v)) = (
            hyper::header::HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(&v),
        ) {
            resp.headers_mut().insert(n, v);
        }
    }
    Ok(resp)
}

/// Whether `etag` is among a conditional header's ETags.
pub(super) fn etag_in(list: &str, etag: &str) -> bool {
    list.split(',')
        .map(str::trim)
        .any(|t| t == "*" || t.trim_start_matches("W/").trim_matches('"') == etag)
}

/// The conditional headers (`prefix`: "" or "x-amz-copy-source-") against
/// `meta`: Err(status) to answer instead.
pub(super) fn conditions(r: &Req, prefix: &str, meta: &ObjectMeta) -> Result<(), StatusCode> {
    let h = |n: &str| r.h(&format!("{}{}", prefix, n));
    let modified = meta.last_modified_ms / 1000 * 1000;
    let failed = StatusCode::PRECONDITION_FAILED;
    let not_modified = if prefix.is_empty() {
        StatusCode::NOT_MODIFIED
    } else {
        StatusCode::PRECONDITION_FAILED
    };
    if let Some(m) = h("if-match") {
        if !etag_in(m, &meta.etag) {
            return Err(failed);
        }
    } else if let Some(since) = h("if-unmodified-since").and_then(parse_http_date)
        && modified > since
    {
        return Err(failed);
    }
    if let Some(m) = h("if-none-match") {
        if etag_in(m, &meta.etag) {
            return Err(not_modified);
        }
    } else if let Some(since) = h("if-modified-since").and_then(parse_http_date)
        && modified <= since
    {
        return Err(not_modified);
    }
    Ok(())
}

/// The chunks to read for bytes `start..=end` of `meta`: (body, chunk,
/// from, to) within each chunk.
pub(super) fn plan(meta: &ObjectMeta, start: u64, end: u64) -> Vec<(u64, u64, usize, usize)> {
    let mut out = Vec::new();
    let mut off = 0u64;
    for s in &meta.segments {
        let (lo, hi) = (off, off + s.size); // [lo, hi)
        off = hi;
        if s.size == 0 || hi <= start || lo > end {
            continue;
        }
        let a = start.max(lo) - lo;
        let b = (end + 1).min(hi) - lo; // exclusive
        let mut c = a / CHUNK as u64;
        while c * (CHUNK as u64) < b {
            let cs = c * CHUNK as u64;
            let from = a.max(cs) - cs;
            let to = b.min(cs + CHUNK as u64) - cs;
            out.push((s.body, c, from as usize, to as usize));
            c += 1;
        }
    }
    out
}

/// Bytes `start..=end` of `meta`, as a streamed body.
pub(super) fn object_body<R: Mutable>(
    bk: &Arc<Bucket<Pool, R>>,
    meta: &ObjectMeta,
    hold: Reading<Pool, R>,
    start: u64,
    end: u64,
) -> Body {
    let steps = if meta.size == 0 {
        Vec::new()
    } else {
        plan(meta, start, end)
    };
    // Read on a task (the reads aren't Sync; the channel is), a few
    // chunks ahead.
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(2);
    let bk = bk.clone();
    tokio::spawn(async move {
        let _hold = hold;
        for (body, chunk, from, to) in steps {
            let item = match bk.read_chunk(body, chunk).await {
                Ok(Some(c)) if c.len() >= to => Ok(Frame::data(Bytes::from(c).slice(from..to))),
                Ok(_) => Err(std::io::Error::other("an object's body is missing a chunk")),
                Err(e) => Err(std::io::Error::other(format!("{:?}", e))),
            };
            let failed = item.is_err();
            if tx.send(item).await.is_err() || failed {
                return;
            }
        }
    });
    let s = futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|i| (i, rx)) });
    http_body_util::StreamBody::new(s).boxed()
}

pub(super) fn object_headers(
    resp: &mut Response<Body>,
    meta: &ObjectMeta,
    r: &Req,
    checksums: bool,
) {
    let h = resp.headers_mut();
    let mut set = |k: &str, v: &str| {
        if let (Ok(n), Ok(v)) = (
            hyper::header::HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            h.insert(n, v);
        }
    };
    set("etag", &format!("\"{}\"", meta.etag));
    set("last-modified", &http_date(meta.last_modified_ms));
    set("accept-ranges", "bytes");
    if let Some(ct) = &meta.content_type {
        set("content-type", ct);
    }
    for (k, v) in &meta.headers {
        if k.starts_with("x-amz-checksum-") && !checksums {
            continue;
        }
        set(k, v);
    }
    for (k, v) in &meta.user {
        set(&format!("x-amz-meta-{}", k), v);
    }
    if meta.segments.len() > 1 && r.has("partNumber") {
        set("x-amz-mp-parts-count", &meta.segments.len().to_string());
    }
    // Overrides asked for in the query (presigned downloads).
    for (q, header) in [
        ("response-content-type", "content-type"),
        ("response-content-language", "content-language"),
        ("response-expires", "expires"),
        ("response-cache-control", "cache-control"),
        ("response-content-disposition", "content-disposition"),
        ("response-content-encoding", "content-encoding"),
    ] {
        if let Some(v) = r.q(q) {
            set(header, v);
        }
    }
}

pub(super) async fn get_object<R: Mutable>(
    bk: &Arc<Bucket<Pool, R>>,
    key: &str,
    r: &Req,
) -> Result<Response<Body>, Err3> {
    let (meta, hold) = bk.head_held(key).await?.ok_or(S3Error::NoSuchKey)?;
    if let Err(code) = conditions(r, "", &meta) {
        let mut resp = ok_empty(code);
        if code == StatusCode::NOT_MODIFIED {
            etag_header(&mut resp, &meta.etag);
        } else {
            return Err(e3(
                code,
                "PreconditionFailed",
                "At least one of the pre-conditions you specified did not hold",
            ));
        }
        return Ok(resp);
    }
    let size = meta.size;
    let mut range = None;
    if let Some(p) = r.q("partNumber") {
        let n: usize = p.parse().map_err(|_| {
            e3(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "Part number must be an integer",
            )
        })?;
        if n == 0 || n > meta.segments.len().max(1) {
            return Err(e3(
                StatusCode::RANGE_NOT_SATISFIABLE,
                "InvalidPartNumber",
                "The requested partnumber is not satisfiable",
            ));
        }
        let start: u64 = meta.segments[..n - 1].iter().map(|s| s.size).sum();
        let len = meta.segments.get(n - 1).map_or(0, |s| s.size);
        if len > 0 {
            range = Some(start..start + len);
        }
    } else {
        match fhttp::parse_range(r.h("range"), size) {
            fhttp::ByteRange::Part(rg) => range = Some(rg),
            fhttp::ByteRange::Unsatisfiable => {
                return Err(e3(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    "InvalidRange",
                    "The requested range is not satisfiable",
                ));
            }
            fhttp::ByteRange::All => {}
        }
    }
    let status = match range {
        Some(_) => StatusCode::PARTIAL_CONTENT,
        None => StatusCode::OK,
    };
    let span = range.clone().unwrap_or(0..size);
    // `end` is the last byte (HTTP's ranges are inclusive).
    let (start, end, len) = (
        span.start,
        span.end.saturating_sub(1),
        span.end - span.start,
    );
    let body = if r.method == Method::HEAD || len == 0 {
        empty()
    } else {
        object_body(bk, &meta, hold, start, end)
    };
    let mut resp = fhttp::status(status, body);
    let checksums = range.is_none()
        && r.h("x-amz-checksum-mode")
            .is_some_and(|m| m.eq_ignore_ascii_case("enabled"));
    object_headers(&mut resp, &meta, r, checksums);
    let h = resp.headers_mut();
    h.insert("content-length", HeaderValue::from(len));
    if status == StatusCode::PARTIAL_CONTENT
        && let Ok(v) = HeaderValue::from_str(&format!("bytes {}-{}/{}", start, end, size))
    {
        h.insert("content-range", v);
    }
    Ok(resp)
}
