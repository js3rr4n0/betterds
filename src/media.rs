//! Image pipeline.
//!
//! Upload: client already downscales/re-encodes in the browser, then POSTs
//! raw bytes (no base64, no multipart). Server side:
//!   1. BLAKE3 content hash -> if we've seen these bytes, reuse (dedup).
//!   2. Decode with strict size/alloc limits, apply EXIF orientation.
//!   3. Re-encode to WebP (strips EXIF/GPS metadata). Screenshots (PNG) try
//!      lossless too and keep it if it isn't much bigger.
//!   4. Make a 400px WebP thumbnail and an 8px RGB inline preview.
//!
//! Download: `/media/<hash>/{thumb,full}` are immutable, so they carry
//! `Cache-Control: immutable` + an ETag; browsers/CDNs fetch each image once.
//! Chat frames only carry metadata + the ~100-byte preview.

use crate::state::State;
use axum::body::{Body, Bytes};
use axum::extract::{Path, State as Ax};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use betterds::proto::Attachment;
use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader, Limits};
use std::io::Cursor;
use std::sync::Arc;

pub const MAX_UPLOAD: usize = 25 * 1024 * 1024;
const MAX_SIDE: u32 = 4096;
const THUMB_SIDE: u32 = 400;
const PREVIEW_SIDE: u32 = 8;

fn bearer(h: &HeaderMap) -> Option<&str> {
    h.get(header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
}

pub async fn upload(Ax(state): Ax<Arc<State>>, headers: HeaderMap, body: Bytes) -> Response {
    if bearer(&headers).and_then(|t| state.auth(t)).is_none() {
        return (StatusCode::UNAUTHORIZED, "bad token").into_response();
    }
    if body.is_empty() {
        return (StatusCode::BAD_REQUEST, "empty body").into_response();
    }
    let st = state.clone();
    match tokio::task::spawn_blocking(move || ingest(&st, &body)).await {
        Ok(Ok(a)) => Json(a).into_response(),
        Ok(Err(e)) => (StatusCode::UNPROCESSABLE_ENTITY, e.to_string()).into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

pub fn ingest(state: &State, data: &[u8]) -> anyhow::Result<Attachment> {
    let hash = hex::encode(&blake3::hash(data).as_bytes()[..16]);
    if let Some(a) = state.db.media(&hash)? {
        return Ok(a); // dedup: identical bytes already processed
    }

    let format = image::guess_format(data)?;
    anyhow::ensure!(
        matches!(
            format,
            ImageFormat::Png | ImageFormat::Jpeg | ImageFormat::Gif | ImageFormat::WebP
        ),
        "unsupported image format"
    );
    let animated = match format {
        ImageFormat::Gif => {
            use image::AnimationDecoder;
            image::codecs::gif::GifDecoder::new(Cursor::new(data))?
                .into_frames()
                .take(2)
                .count()
                > 1
        }
        ImageFormat::WebP => {
            image::codecs::webp::WebPDecoder::new(Cursor::new(data))?.has_animation()
        }
        _ => false,
    };

    let mut limits = Limits::default();
    limits.max_image_width = Some(16384);
    limits.max_image_height = Some(16384);
    limits.max_alloc = Some(512 * 1024 * 1024);
    let mut reader = ImageReader::with_format(Cursor::new(data), format);
    reader.limits(limits);
    let mut decoder = reader.into_decoder()?;
    let orientation = decoder.orientation()?;
    let mut img = DynamicImage::from_decoder(decoder)?;
    img.apply_orientation(orientation);

    let full: Vec<u8> = if animated {
        // Keep animations as-is (re-encoding animated WebP/GIF is costly and
        // usually not smaller); they're still served immutable + lazily.
        data.to_vec()
    } else {
        if img.width() > MAX_SIDE || img.height() > MAX_SIDE {
            img = img.resize(MAX_SIDE, MAX_SIDE, image::imageops::FilterType::Lanczos3);
        }
        encode_webp(
            &img,
            if format == ImageFormat::Png {
                90.0
            } else {
                82.0
            },
            format == ImageFormat::Png,
        )
    };

    let thumb_img = if img.width() > THUMB_SIDE || img.height() > THUMB_SIDE {
        img.thumbnail(THUMB_SIDE, THUMB_SIDE)
    } else {
        img.clone()
    };
    let thumb = encode_webp(&thumb_img, 75.0, false);

    let p = thumb_img.thumbnail(PREVIEW_SIDE, PREVIEW_SIDE).to_rgb8();

    let a = Attachment {
        hash: hash.clone(),
        width: img.width(),
        height: img.height(),
        size: full.len() as u32,
        animated,
        preview_w: p.width() as u8,
        preview_h: p.height() as u8,
        preview: p.into_raw(),
    };

    std::fs::create_dir_all(&state.media_dir)?;
    write_atomic(&state.media_dir.join(format!("{hash}.full")), &full)?;
    write_atomic(&state.media_dir.join(format!("{hash}.thumb")), &thumb)?;
    state.db.write(crate::db::Write::Media(hash, a.clone()));
    Ok(a)
}

fn encode_webp(img: &DynamicImage, quality: f32, try_lossless: bool) -> Vec<u8> {
    let has_alpha = img.color().has_alpha();
    let (buf, w, h) = if has_alpha {
        let b = img.to_rgba8();
        let (w, h) = b.dimensions();
        (b.into_raw(), w, h)
    } else {
        let b = img.to_rgb8();
        let (w, h) = b.dimensions();
        (b.into_raw(), w, h)
    };
    let enc = if has_alpha {
        webp::Encoder::from_rgba(&buf, w, h)
    } else {
        webp::Encoder::from_rgb(&buf, w, h)
    };
    let lossy = enc.encode(quality).to_vec();
    if try_lossless {
        // Screenshots / UI / text compress extremely well losslessly and
        // look much crisper; prefer that unless it costs > 1.5x.
        let lossless = enc.encode_lossless().to_vec();
        if lossless.len() * 2 <= lossy.len() * 3 {
            return lossless;
        }
    }
    lossy
}

fn write_atomic(path: &std::path::Path, data: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, data)?;
    std::fs::rename(tmp, path)
}

pub async fn serve(
    Ax(state): Ax<Arc<State>>,
    Path((hash, kind)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    if hash.len() != 32
        || !hash
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    if kind != "thumb" && kind != "full" {
        return StatusCode::NOT_FOUND.into_response();
    }
    let etag = format!("\"{hash}-{kind}\"");
    if headers
        .get(header::IF_NONE_MATCH)
        .is_some_and(|v| v.as_bytes() == etag.as_bytes())
    {
        return (StatusCode::NOT_MODIFIED, [(header::ETAG, etag)]).into_response();
    }
    let path = state.media_dir.join(format!("{hash}.{kind}"));
    let Ok(file) = tokio::fs::File::open(&path).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Ok(meta) = file.metadata().await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    // Sniff the 4-byte magic to pick the MIME type.
    let mut magic = [0u8; 4];
    {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        let mut f = file;
        if f.read_exact(&mut magic).await.is_err() || f.rewind().await.is_err() {
            return StatusCode::NOT_FOUND.into_response();
        }
        let mime = match &magic {
            b"GIF8" => "image/gif",
            _ => "image/webp",
        };
        let body = Body::from_stream(tokio_util::io::ReaderStream::with_capacity(f, 64 * 1024));
        (
            [
                (header::CONTENT_TYPE, mime.to_string()),
                (header::CONTENT_LENGTH, meta.len().to_string()),
                (
                    header::CACHE_CONTROL,
                    "public, max-age=31536000, immutable".to_string(),
                ),
                (header::ETAG, etag),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_string()),
            ],
            body,
        )
            .into_response()
    }
}
