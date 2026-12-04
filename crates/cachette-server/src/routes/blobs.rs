use std::io::{self, ErrorKind};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::{Json, Router};
use cachette_core::auth::TrustTier;
use cachette_core::key::{CacheKey, CacheProtocol, ContentHash};
use cachette_store::{EntryMeta, GetStream, ObjectMeta, PutRequest, PutResult, StoreError};
use futures_util::{StreamExt, stream};
use http::header::{ALLOW, CONTENT_LENGTH, CONTENT_TYPE, ETAG, EXPECT, LAST_MODIFIED};
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use serde_json::json;
use tokio::time::{self, Instant};

use crate::auth::Identity;
use crate::routes::{App, BlobDownload, Deadline, HttpError, ResponseTier};

pub(super) fn router() -> Router<Arc<App>> {
    Router::new()
        .route("/gradle/{*key}", any(gradle))
        .route("/sccache", any(dav_root))
        .route("/sccache/", any(dav_root))
        .route("/sccache/{*key}", any(sccache))
        .route("/bazel/ac/{key}", any(bazel_ac))
        .route("/bazel/cas/{key}", any(bazel_cas))
}

async fn gradle(
    State(app): State<Arc<App>>,
    Path(key): Path<String>,
    request: Request,
) -> Result<Response, HttpError> {
    blob(app, CacheProtocol::Gradle, &key, request).await
}

async fn sccache(
    State(app): State<Arc<App>>,
    Path(key): Path<String>,
    request: Request,
) -> Result<Response, HttpError> {
    blob(app, CacheProtocol::Sccache, &key, request).await
}

async fn dav_root(State(app): State<Arc<App>>, request: Request) -> Result<Response, HttpError> {
    let identity = app.auth.authenticate(request.headers())?;
    dav(&identity, request.method(), request.uri().path(), None)
}

async fn bazel_ac(
    State(app): State<Arc<App>>,
    Path(key): Path<String>,
    request: Request,
) -> Result<Response, HttpError> {
    bazel(app, CacheProtocol::BazelAc, &key, request).await
}

async fn bazel_cas(
    State(app): State<Arc<App>>,
    Path(key): Path<String>,
    request: Request,
) -> Result<Response, HttpError> {
    bazel(app, CacheProtocol::BazelCas, &key, request).await
}

async fn bazel(
    app: Arc<App>,
    protocol: CacheProtocol,
    key: &str,
    request: Request,
) -> Result<Response, HttpError> {
    ContentHash::from_hex(key).map_err(|_| HttpError::BadRequest("expected a SHA-256 digest"))?;
    blob(app, protocol, key, request).await
}

pub(super) async fn blob(
    app: Arc<App>,
    protocol: CacheProtocol,
    raw: &str,
    request: Request,
) -> Result<Response, HttpError> {
    let identity = app.auth.authenticate(request.headers())?;
    if protocol == CacheProtocol::Sccache
        && matches!(request.method().as_str(), "PROPFIND" | "MKCOL")
        && let Some(collection) = raw.strip_suffix('/')
    {
        CacheKey::new(collection).map_err(|_| HttpError::BadRequest("invalid collection path"))?;
        return dav(&identity, request.method(), request.uri().path(), None);
    }
    let key = CacheKey::new(raw).map_err(|_| HttpError::BadRequest("invalid cache key"))?;
    match *request.method() {
        Method::HEAD => head(&app, &identity, protocol, &key).await,
        Method::GET => download(&app, &identity, protocol, &key).await,
        Method::PUT => {
            let (mut response, tier) = match upload(&app, &identity, protocol, &key, request).await
            {
                Ok(put) => (
                    upload_response(protocol, StatusCode::CREATED),
                    Some(put.tier),
                ),
                Err(HttpError::Store(StoreError::AlreadyExists)) => {
                    let tier = app
                        .store
                        .head(&identity.tenant, identity.role, protocol, &key)
                        .await
                        .ok()
                        .map(|(_, tier)| tier)
                        .or_else(|| identity.role.write_tier());
                    (upload_response(protocol, StatusCode::OK), tier)
                }
                Err(error) => (error.into_response(), identity.role.write_tier()),
            };
            if let Some(tier) = tier {
                response.extensions_mut().insert(ResponseTier(tier));
            }
            Ok(response)
        }
        _ if protocol == CacheProtocol::Sccache => {
            let meta = if request.method().as_str() == "PROPFIND" {
                Some(
                    app.store
                        .head(&identity.tenant, identity.role, protocol, &key)
                        .await?,
                )
            } else {
                None
            };
            dav(
                &identity,
                request.method(),
                request.uri().path(),
                meta.as_ref(),
            )
        }
        _ => Ok((StatusCode::METHOD_NOT_ALLOWED, [(ALLOW, "GET, HEAD, PUT")]).into_response()),
    }
}

fn upload_response(protocol: CacheProtocol, status: StatusCode) -> Response {
    if protocol == CacheProtocol::Turbo {
        Json(json!({"urls": []})).into_response()
    } else {
        status.into_response()
    }
}

async fn head(
    app: &App,
    identity: &Identity,
    protocol: CacheProtocol,
    key: &CacheKey,
) -> Result<Response, HttpError> {
    let (meta, tier) = app
        .store
        .head(&identity.tenant, identity.role, protocol, key)
        .await?;
    object_response(Body::empty(), &meta, tier, protocol)
}

pub(super) async fn download(
    app: &App,
    identity: &Identity,
    protocol: CacheProtocol,
    key: &CacheKey,
) -> Result<Response, HttpError> {
    let (stream, meta, tier) = app
        .store
        .open_get(&identity.tenant, identity.role, protocol, key)
        .await?;
    respond_download(stream, &meta, tier, protocol)
}

pub(super) fn respond_download(
    stream: GetStream,
    meta: &EntryMeta,
    tier: TrustTier,
    protocol: CacheProtocol,
) -> Result<Response, HttpError> {
    let (body, download) = match stream {
        GetStream::Bytes(bytes) => {
            let len = bytes.len();
            (Body::from(bytes), BlobDownload::InMemory(len))
        }
        GetStream::Stream(stream, permit) => (
            Body::from_stream(stream.map(move |chunk| {
                let _permit = &permit;
                chunk
            })),
            BlobDownload::Streamed,
        ),
        _ => return Err(HttpError::Internal),
    };
    let mut response = object_response(body, meta, tier, protocol)?;
    response.extensions_mut().insert(download);
    Ok(response)
}

fn object_response(
    body: Body,
    meta: &EntryMeta,
    tier: TrustTier,
    protocol: CacheProtocol,
) -> Result<Response, HttpError> {
    let mut response = Response::new(body);
    response.extensions_mut().insert(ResponseTier(tier));
    let headers = response.headers_mut();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    headers.insert(CONTENT_LENGTH, HeaderValue::from(meta.size));
    if let Some(created) = modified(meta) {
        headers.insert(
            LAST_MODIFIED,
            HeaderValue::from_str(&created).map_err(|_| HttpError::Internal)?,
        );
    }
    if protocol == CacheProtocol::Sccache {
        headers.insert(
            ETAG,
            HeaderValue::from_str(&etag(meta)).map_err(|_| HttpError::Internal)?,
        );
    }
    if protocol == CacheProtocol::Turbo {
        if let Some(tag) = &meta.object.artifact_tag {
            headers.insert(
                "x-artifact-tag",
                HeaderValue::from_str(tag).map_err(|_| HttpError::Internal)?,
            );
        }
        if let Some(duration) = meta.object.artifact_duration_ms {
            headers.insert("x-artifact-duration", HeaderValue::from(duration));
        }
    }
    Ok(response)
}

pub(super) async fn upload(
    app: &App,
    identity: &Identity,
    protocol: CacheProtocol,
    key: &CacheKey,
    request: Request,
) -> Result<PutResult, HttpError> {
    let (parts, body) = request.into_parts();
    let deadline = parts
        .extensions
        .get::<Deadline>()
        .map_or_else(|| Instant::now() + app.request_timeout, |value| value.0);
    let expect_continue = parts
        .headers
        .get(EXPECT)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("100-continue"));
    let mut body = body.into_data_stream();
    let result = async {
        if identity.role.write_tier().is_none() {
            return Err(HttpError::Forbidden);
        }
        let length = parts
            .headers
            .get(CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .ok_or(HttpError::MissingLength)?
            .parse::<u64>()
            .map_err(|_| HttpError::BadRequest("invalid Content-Length"))?;
        let meta = if protocol == CacheProtocol::Turbo {
            artifact_meta(&parts.headers)?
        } else {
            ObjectMeta::default()
        };
        let put = PutRequest {
            tenant: &identity.tenant,
            role: identity.role,
            author: &identity.author,
            protocol,
            key,
            content_length: length,
        };
        let body = stream::unfold(&mut body, |body| async move {
            match time::timeout_at(deadline, body.next()).await {
                Ok(Some(chunk)) => Some((
                    chunk.map_err(|_| StoreError::InvalidInput("invalid request body")),
                    body,
                )),
                Ok(None) => None,
                Err(_) => Some((
                    Err(io::Error::new(ErrorKind::TimedOut, "request body timed out").into()),
                    body,
                )),
            }
        });
        let result = app
            .store
            .put_stream(put, meta, body)
            .await
            .map_err(|error| match error {
                StoreError::Io(error) if error.kind() == ErrorKind::TimedOut => HttpError::Timeout,
                error => error.into(),
            })?;
        app.metrics.written(protocol, length);
        Ok(result)
    }
    .await;
    if result.is_err() && !expect_continue {
        while let Ok(Some(Ok(_))) = time::timeout_at(deadline, body.next()).await {}
    }
    result
}

fn artifact_meta(headers: &HeaderMap) -> Result<ObjectMeta, HttpError> {
    let header = |name| {
        headers
            .get(name)
            .map(|value| value.to_str())
            .transpose()
            .map_err(|_| HttpError::BadRequest("invalid artifact header"))
    };
    let tag = header("x-artifact-tag")?.map(str::to_owned);
    let duration = header("x-artifact-duration")?
        .map(str::parse)
        .transpose()
        .map_err(|_| HttpError::BadRequest("invalid artifact duration"))?;
    Ok(ObjectMeta {
        artifact_tag: tag,
        artifact_duration_ms: duration,
    })
}

fn dav(
    identity: &Identity,
    method: &Method,
    href: &str,
    entry: Option<&(EntryMeta, TrustTier)>,
) -> Result<Response, HttpError> {
    const METHODS: &str = "GET, HEAD, PUT, PROPFIND, MKCOL, OPTIONS";
    match method.as_str() {
        "MKCOL" if identity.role.write_tier().is_none() => Err(HttpError::Forbidden),
        "MKCOL" => Ok(StatusCode::CREATED.into_response()),
        "PROPFIND" => {
            let href = href
                .replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;");
            let props = entry.map_or_else(
                || concat!("<D:resourcetype><D:collection/></D:resourcetype>",
                    "<D:getlastmodified>Thu, 01 Jan 1970 00:00:00 GMT</D:getlastmodified>").to_owned(),
                |(meta, _)| {
                    let modified = modified(meta).unwrap_or_default();
                    let etag = etag(meta);
                    format!("<D:resourcetype/><D:getcontentlength>{}</D:getcontentlength><D:getlastmodified>{modified}</D:getlastmodified><D:getetag>{etag}</D:getetag><D:getcontenttype>application/octet-stream</D:getcontenttype>", meta.size)
                },
            );
            let xml = format!(
                r#"<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:"><D:response><D:href>{href}</D:href><D:propstat><D:prop>{props}</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response></D:multistatus>"#
            );
            let mut response = (
                StatusCode::MULTI_STATUS,
                [(CONTENT_TYPE, "application/xml; charset=utf-8")],
                xml,
            )
                .into_response();
            if let Some((_, tier)) = entry {
                response.extensions_mut().insert(ResponseTier(*tier));
            }
            Ok(response)
        }
        "OPTIONS" => Ok((
            StatusCode::OK,
            [(ALLOW, METHODS), (HeaderName::from_static("dav"), "1")],
        )
            .into_response()),
        _ => Ok((StatusCode::METHOD_NOT_ALLOWED, [(ALLOW, METHODS)]).into_response()),
    }
}

fn modified(meta: &EntryMeta) -> Option<String> {
    SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_secs(meta.created_at))
        .map(httpdate::fmt_http_date)
}

fn etag(meta: &EntryMeta) -> String {
    format!(r#""{}""#, meta.content_blake3)
}
