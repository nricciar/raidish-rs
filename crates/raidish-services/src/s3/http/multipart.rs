//! Multipart uploads.

use super::*;

// ---- multipart -------------------------------------------------------------

pub(super) async fn create_upload<R: Mutable>(
    bk: &Arc<Bucket<Pool, R>>,
    key: &str,
    r: &Req,
) -> Result<Response<Body>, Err3> {
    let meta = meta_from(r)?;
    let id = bk.create_upload(key, meta).await?;
    let mut x = Xml::new("InitiateMultipartUploadResult");
    x.el("Bucket", &bk.tree.name)
        .el("Key", key)
        .el("UploadId", &id);
    Ok(xml_response(
        StatusCode::OK,
        x.done("InitiateMultipartUploadResult"),
    ))
}

pub(super) fn part_number(r: &Req) -> Result<u32, Err3> {
    r.q("partNumber")
        .and_then(|p| p.parse().ok())
        .filter(|n| (1..=super::super::MAX_PARTS).contains(n))
        .ok_or_else(|| {
            e3(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "Part number must be an integer between 1 and 10000, inclusive",
            )
        })
}

pub(super) async fn upload_part<R: Mutable>(
    bk: &Arc<Bucket<Pool, R>>,
    r: &mut Req,
) -> Result<Response<Body>, Err3> {
    let n = part_number(r)?;
    let id = r.q("uploadId").unwrap_or("").to_string();
    bk.upload(&id).await?;
    let (seg, md5, sums) = receive(bk, r).await?;
    let part = Part {
        body: seg.body,
        size: seg.size,
        md5,
        last_modified_ms: crate::cluster::now_ms(),
    };
    bk.put_part(&id, n, part.clone()).await?;
    let mut resp = ok_empty(StatusCode::OK);
    etag_header(&mut resp, &part.etag());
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

pub(super) async fn upload_part_copy<R: Mutable>(
    fe: &Arc<Frontend<R>>,
    bk: &Arc<Bucket<Pool, R>>,
    r: &mut Req,
) -> Result<Response<Body>, Err3> {
    let n = part_number(r)?;
    let id = r.q("uploadId").unwrap_or("").to_string();
    bk.upload(&id).await?;
    let range = match r.h("x-amz-copy-source-range") {
        Some(h) => {
            let spec = h.trim().strip_prefix("bytes=").unwrap_or("");
            let (a, b) = spec.split_once('-').unwrap_or(("", ""));
            match (a.parse::<u64>(), b.parse::<u64>()) {
                (Ok(a), Ok(b)) if a <= b && b < u64::MAX => Some(a..b + 1),
                _ => {
                    return Err(e3(
                        StatusCode::BAD_REQUEST,
                        "InvalidArgument",
                        "The x-amz-copy-source-range value must be of the form bytes=first-last",
                    ));
                }
            }
        }
        None => None,
    };
    let wanted = range.as_ref().map(|rg| rg.end - rg.start);
    let (_, _, src, body) = open_source(fe, r, range).await?;
    let expected = wanted.unwrap_or(src.size);
    let (seg, md5) = copy_into(bk, body, Some(expected)).await?;
    let part = Part {
        body: seg.body,
        size: seg.size,
        md5,
        last_modified_ms: crate::cluster::now_ms(),
    };
    bk.put_part(&id, n, part.clone()).await?;
    let mut x = Xml::new("CopyPartResult");
    x.el("LastModified", &iso(part.last_modified_ms))
        .el("ETag", &format!("\"{}\"", part.etag()));
    Ok(xml_response(StatusCode::OK, x.done("CopyPartResult")))
}

pub(super) async fn list_parts<R: Mutable>(
    bk: &Arc<Bucket<Pool, R>>,
    key: &str,
    r: &Req,
) -> Result<Response<Body>, Err3> {
    let id = r.q("uploadId").unwrap_or("");
    let up = bk.upload(id).await?;
    if up.key != key {
        return Err(S3Error::NoSuchUpload.into());
    }
    let max: usize = r
        .q("max-parts")
        .and_then(|m| m.parse().ok())
        .unwrap_or(1000usize)
        .min(1000);
    let marker: u32 = r
        .q("part-number-marker")
        .and_then(|m| m.parse().ok())
        .unwrap_or(0);
    let mut parts = bk.parts(id, marker, max + 1).await?;
    let truncated = parts.len() > max;
    parts.truncate(max);
    let mut x = Xml::new("ListPartsResult");
    x.el("Bucket", &bk.tree.name)
        .el("Key", key)
        .el("UploadId", id)
        .el("PartNumberMarker", &marker.to_string())
        .el("MaxParts", &max.to_string())
        .el("IsTruncated", if truncated { "true" } else { "false" })
        .el("StorageClass", "STANDARD");
    if let Some((n, _)) = parts.last() {
        x.el("NextPartNumberMarker", &n.to_string());
    }
    for (n, p) in &parts {
        x.open("Part")
            .el("PartNumber", &n.to_string())
            .el("LastModified", &iso(p.last_modified_ms))
            .el("ETag", &format!("\"{}\"", p.etag()))
            .el("Size", &p.size.to_string())
            .close("Part");
    }
    Ok(xml_response(StatusCode::OK, x.done("ListPartsResult")))
}

pub(super) async fn complete_upload<R: Mutable>(
    fe: &Arc<Frontend<R>>,
    bk: &Arc<Bucket<Pool, R>>,
    key: &str,
    r: &mut Req,
) -> Result<Response<Body>, Err3> {
    let id = r.q("uploadId").unwrap_or("").to_string();
    let up = bk.upload(&id).await?;
    if up.key != key {
        return Err(S3Error::NoSuchUpload.into());
    }
    let body = r.small_body(4 << 20).await?;
    let x = parse_xml(&body)?;
    let mut parts = Vec::new();
    for p in x.find_all("Part") {
        let n: u32 = p
            .text_of("PartNumber")
            .and_then(|n| n.parse().ok())
            .ok_or_else(|| {
                e3(
                    StatusCode::BAD_REQUEST,
                    "MalformedXML",
                    "A part has no PartNumber",
                )
            })?;
        parts.push((n, p.text_of("ETag").unwrap_or_default()));
    }
    let (key, meta) = bk.complete(&id, parts).await?;
    let host = r.h("host").unwrap_or(&fe.addr()).to_string();
    let mut out = Xml::new("CompleteMultipartUploadResult");
    out.el(
        "Location",
        &format!(
            "https://{}/{}/{}",
            host,
            bk.tree.name,
            sigv4::uri_encode(key.as_bytes(), false)
        ),
    )
    .el("Bucket", &bk.tree.name)
    .el("Key", &key)
    .el("ETag", &format!("\"{}\"", meta.etag));
    Ok(xml_response(
        StatusCode::OK,
        out.done("CompleteMultipartUploadResult"),
    ))
}
