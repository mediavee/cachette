use std::collections::BTreeMap;
use std::sync::Arc;

use axum::extract::{Path, Request, State};
use axum::response::Response;
use axum::routing::{any, get, post};
use axum::{Json, Router};
use cachette_core::key::{CacheKey, CacheProtocol};
use cachette_store::StoreError;
use http::{HeaderMap, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::routes::{App, HttpError, blobs};

const MAX_BATCH: usize = 512;

#[derive(Deserialize)]
struct Batch {
    hashes: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Artifact {
    size: u64,
    task_duration_ms: Option<u64>,
    tag: Option<String>,
}

#[derive(Deserialize)]
struct Event {
    event: EventKind,
}

#[derive(Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum EventKind {
    Hit,
    Miss,
}

pub(super) fn router() -> Router<Arc<App>> {
    Router::new()
        .route("/v8/artifacts/status", get(status))
        .route("/v8/artifacts/events", post(events))
        .route("/v8/artifacts", post(batch))
        .route("/v8/artifacts/{hash}", any(artifact))
}

async fn status(State(app): State<Arc<App>>, headers: HeaderMap) -> Result<Json<Value>, HttpError> {
    app.auth.authenticate(&headers)?;
    Ok(Json(json!({ "status": "enabled" })))
}

async fn artifact(
    State(app): State<Arc<App>>,
    Path(hash): Path<String>,
    request: Request,
) -> Result<Response, HttpError> {
    blobs::blob(app, CacheProtocol::Turbo, &hash, request).await
}

async fn batch(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Json(batch): Json<Batch>,
) -> Result<Json<BTreeMap<String, Artifact>>, HttpError> {
    let identity = app.auth.authenticate(&headers)?;
    if batch.hashes.len() > MAX_BATCH {
        return Err(HttpError::BadRequest("too many artifact hashes"));
    }
    let mut artifacts = BTreeMap::new();
    for hash in batch.hashes {
        let key =
            CacheKey::new(&hash).map_err(|_| HttpError::BadRequest("invalid artifact key"))?;
        match app
            .store
            .head(&identity.tenant, identity.role, CacheProtocol::Turbo, &key)
            .await
        {
            Ok((meta, _)) => {
                artifacts.insert(
                    hash,
                    Artifact {
                        size: meta.size,
                        task_duration_ms: meta.object.artifact_duration_ms,
                        tag: meta.object.artifact_tag,
                    },
                );
            }
            Err(StoreError::NotFound) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(Json(artifacts))
}

async fn events(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Json(events): Json<Vec<Event>>,
) -> Result<StatusCode, HttpError> {
    app.auth.authenticate(&headers)?;
    for event in events {
        match event.event {
            EventKind::Hit => app.metrics.turbo_hits.increment(1),
            EventKind::Miss => app.metrics.turbo_misses.increment(1),
        }
    }
    Ok(StatusCode::OK)
}
