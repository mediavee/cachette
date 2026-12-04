mod api;
mod blobs;
mod turbo;

use std::convert::Infallible;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, IntoResponseParts, Response, ResponseParts};
use axum::routing::get;
use axum::{Json, Router};
use cachette_core::auth::TrustTier;
use cachette_core::key::CacheProtocol;
use cachette_store::{CacheStore, StoreError};
use futures_util::{StreamExt, stream};
use http::header::{CONTENT_TYPE, WWW_AUTHENTICATE};
use http::{HeaderValue, StatusCode};
use serde_json::json;
use thiserror::Error;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{self, Instant};
use tracing::warn;

use crate::auth::Auth;
use crate::coord::Coordinator;
use crate::metrics::Metrics;
use crate::oidc::Oidc;

pub(super) const JSON_LIMIT: usize = 64 * 1024;

#[derive(Debug)]
pub(crate) struct App {
    pub(crate) auth: Auth,
    pub(crate) oidc: Option<Oidc>,
    pub(crate) store: CacheStore,
    pub(crate) coord: Coordinator,
    pub(crate) metrics: Metrics,
    pub(crate) transfers: Arc<Semaphore>,
    pub(crate) request_timeout: Duration,
}

#[derive(Debug, Error)]
pub(crate) enum HttpError {
    #[error("invalid or missing credentials")]
    Unauthorized,
    #[error("operation forbidden")]
    Forbidden,
    #[error("{0}")]
    BadRequest(&'static str),
    #[error("object not found")]
    NotFound,
    #[error("conflicting action or generation")]
    Conflict,
    #[error("Content-Length is required")]
    MissingLength,
    #[error("request timed out")]
    Timeout,
    #[error("service temporarily unavailable")]
    Unavailable,
    #[error("internal server error")]
    Internal,
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        let status = match self {
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::Forbidden | Self::Store(StoreError::Forbidden) => StatusCode::FORBIDDEN,
            Self::BadRequest(_) | Self::Store(StoreError::InvalidInput(_)) => {
                StatusCode::BAD_REQUEST
            }
            Self::NotFound | Self::Store(StoreError::NotFound) => StatusCode::NOT_FOUND,
            Self::Conflict | Self::Store(StoreError::AlreadyExists) => StatusCode::CONFLICT,
            Self::MissingLength => StatusCode::LENGTH_REQUIRED,
            Self::Timeout => StatusCode::REQUEST_TIMEOUT,
            Self::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            Self::Store(
                StoreError::TooLarge | StoreError::DiskFull | StoreError::QuotaExceeded,
            ) => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Internal | Self::Store(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let mut response = if status == StatusCode::INTERNAL_SERVER_ERROR {
            warn!(error = %self, "cache request failed");
            (status, "internal server error").into_response()
        } else {
            (status, self.to_string()).into_response()
        };
        if status == StatusCode::UNAUTHORIZED {
            response
                .headers_mut()
                .insert(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        response
    }
}

#[derive(Clone, Copy)]
struct ResponseTier(TrustTier);

impl IntoResponseParts for ResponseTier {
    type Error = Infallible;

    fn into_response_parts(
        self,
        mut response: ResponseParts,
    ) -> Result<ResponseParts, Self::Error> {
        response.extensions_mut().insert(self);
        Ok(response)
    }
}

#[derive(Clone, Copy)]
enum BlobDownload {
    InMemory(usize),
    Streamed,
}

#[derive(Clone, Copy)]
pub(crate) struct Deadline(pub(crate) Instant);

struct Transfer {
    _permit: OwnedSemaphorePermit,
    app: Arc<App>,
}

impl Drop for Transfer {
    fn drop(&mut self) {
        self.app.metrics.transfers.decrement(1.0);
    }
}

pub(crate) fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/healthz", get(health))
        .route("/metrics", get(metrics))
        .merge(blobs::router())
        .merge(turbo::router())
        .merge(api::router())
        .layer(DefaultBodyLimit::max(JSON_LIMIT))
        .layer(middleware::from_fn_with_state(Arc::clone(&app), limits))
        .with_state(app)
}

fn protocol(path: &str) -> Option<CacheProtocol> {
    match path.split('/').nth(1)? {
        "gradle" => Some(CacheProtocol::Gradle),
        "sccache" => Some(CacheProtocol::Sccache),
        "v8" => Some(CacheProtocol::Turbo),
        "bazel" if path.starts_with("/bazel/ac/") => Some(CacheProtocol::BazelAc),
        "bazel" => Some(CacheProtocol::BazelCas),
        "api" => Some(CacheProtocol::Action),
        _ => None,
    }
}

async fn limits(State(app): State<Arc<App>>, mut request: Request, next: Next) -> Response {
    let Some(protocol) = protocol(request.uri().path()) else {
        return next.run(request).await;
    };
    let start = Instant::now();
    let deadline = start + app.request_timeout;
    request.extensions_mut().insert(Deadline(deadline));
    let permit = match time::timeout_at(deadline, Arc::clone(&app.transfers).acquire_owned()).await
    {
        Ok(Ok(permit)) => permit,
        Ok(Err(_)) => return HttpError::Unavailable.into_response(),
        Err(_) => {
            app.metrics
                .request(protocol, None, StatusCode::REQUEST_TIMEOUT, start.elapsed());
            return HttpError::Timeout.into_response();
        }
    };
    app.metrics.transfers.increment(1.0);
    let transfer = Transfer {
        _permit: permit,
        app,
    };
    let response = time::timeout_at(deadline, next.run(request))
        .await
        .unwrap_or_else(|_| HttpError::Timeout.into_response());
    let tier = response
        .extensions()
        .get::<ResponseTier>()
        .map(|extension| extension.0);
    let download = response.extensions().get::<BlobDownload>().copied();
    transfer
        .app
        .metrics
        .request(protocol, tier, response.status(), start.elapsed());
    let (mut parts, body) = response.into_parts();
    match download {
        Some(BlobDownload::Streamed) => {
            parts.extensions.insert(Deadline(deadline));
            let body = stream::try_unfold(
                (body.into_data_stream(), transfer),
                move |(mut body, transfer)| async move {
                    if Instant::now() >= deadline {
                        return Err(response_timeout());
                    }
                    match time::timeout_at(deadline, body.next()).await {
                        Ok(Some(Ok(bytes))) => {
                            transfer.app.metrics.read(protocol, bytes.len());
                            Ok(Some((bytes, (body, transfer))))
                        }
                        Ok(Some(Err(error))) => Err(io::Error::other(error)),
                        Ok(None) => Ok(None),
                        Err(_) => Err(response_timeout()),
                    }
                },
            );
            Response::from_parts(parts, Body::from_stream(body))
        }
        Some(BlobDownload::InMemory(bytes)) => {
            transfer.app.metrics.read(protocol, bytes);
            parts.extensions.insert(Deadline(deadline));
            Response::from_parts(parts, body)
        }
        None => Response::from_parts(parts, body),
    }
}

fn response_timeout() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "response timed out")
}

async fn health() -> impl IntoResponse {
    Json(json!({ "status": "ok", "version": env!("CARGO_PKG_VERSION") }))
}

async fn metrics(State(app): State<Arc<App>>) -> impl IntoResponse {
    (
        [(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        app.metrics.render(&app.store),
    )
}
