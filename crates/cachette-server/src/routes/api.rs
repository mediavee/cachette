use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query, Request, State};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use cachette_core::action::ActionVerdict;
use cachette_core::auth::TrustTier;
use cachette_core::key::{CacheKey, CacheProtocol, ContentHash};
use cachette_core::protocol::{
    AdminPurgeRequest, AdminPurgeResponse, CompleteRequest, FlakeEvent, OidcExchangeRequest,
    OidcExchangeResponse, SupersedeApiRequest,
};
use cachette_store::{EntryMeta, FlakeRecord, GetStream, ObjectMeta, PutRequest, StoreError};
use futures_util::stream;
use http::{HeaderMap, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::task;

use crate::auth::Identity;
use crate::coord::{ClaimAnswer, ClaimBody, SupersedeAnswer, WriteKind, WriteLease};
use crate::routes::{App, HttpError, JSON_LIMIT, ResponseTier, blobs};

const ACTION: CacheProtocol = CacheProtocol::Action;
const ATTEMPT_HEADER: &str = "x-cachette-attempt-id";
const LEASE_TOKEN_HEADER: &str = "x-cachette-lease-token";

#[derive(Serialize, Deserialize)]
struct StoredVerdict {
    verdict: ActionVerdict,
    output_attempt: Option<u64>,
}

pub(super) fn router() -> Router<Arc<App>> {
    Router::new()
        .route("/api/v1/auth/oidc", post(exchange))
        .route(
            "/api/v1/actions/{key}/verdict",
            get(get_verdict).put(put_verdict),
        )
        .route(
            "/api/v1/actions/{key}/outputs",
            get(get_outputs).put(put_outputs),
        )
        .route("/api/v1/exec/claim", post(claim))
        .route("/api/v1/exec/complete", post(complete))
        .route("/api/v1/exec/supersede", post(supersede))
        .route("/api/v1/flakes", get(get_flakes).post(post_flake))
        .route("/api/v1/admin/purge", post(purge))
}

async fn exchange(
    State(app): State<Arc<App>>,
    Json(request): Json<OidcExchangeRequest>,
) -> Result<Json<OidcExchangeResponse>, HttpError> {
    let oidc = app.oidc.as_ref().ok_or(HttpError::NotFound)?;
    Ok(Json(oidc.exchange(&request.id_token, &app.auth).await?))
}

async fn claim(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Json(body): Json<ClaimBody>,
) -> Result<Response, HttpError> {
    let identity = app.auth.authenticate(&headers)?;
    let tier = identity.role.write_tier().ok_or(HttpError::Forbidden)?;
    app.metrics.claims.increment(1);
    let response = match available_verdict(&app, &identity, body.request.action_key).await {
        Ok((record, tier)) => (
            ResponseTier(tier),
            Json(ClaimAnswer::cached(record.verdict)),
        )
            .into_response(),
        Err(HttpError::NotFound) => (
            ResponseTier(tier),
            Json(app.coord.claim_action(&identity, body)?),
        )
            .into_response(),
        Err(error) => return Err(error),
    };
    Ok(response)
}

async fn complete(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Json(request): Json<CompleteRequest>,
) -> Result<Response, HttpError> {
    let identity = app.auth.authenticate(&headers)?;
    if request.verdict.action_key != request.action_key {
        return Err(HttpError::BadRequest("verdict action key mismatch"));
    }
    let lease = WriteLease {
        attempt_id: request.attempt_id,
        token: &request.lease_token,
    };
    write_verdict(app, identity, request.verdict, Some(lease)).await
}

async fn supersede(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Json(request): Json<SupersedeApiRequest>,
) -> Result<Json<SupersedeAnswer>, HttpError> {
    let identity = app.auth.authenticate(&headers)?;
    let answer = app.coord.supersede(&identity, &request)?;
    app.metrics.supersedes.increment(1);
    Ok(Json(answer))
}

async fn get_verdict(
    State(app): State<Arc<App>>,
    Path(key): Path<ContentHash>,
    headers: HeaderMap,
) -> Result<Response, HttpError> {
    let identity = app.auth.authenticate(&headers)?;
    let (record, tier) = available_verdict(&app, &identity, key).await?;
    Ok((ResponseTier(tier), Json(record.verdict)).into_response())
}

async fn put_verdict(
    State(app): State<Arc<App>>,
    Path(key): Path<ContentHash>,
    headers: HeaderMap,
    Json(verdict): Json<ActionVerdict>,
) -> Result<Response, HttpError> {
    let identity = app.auth.authenticate(&headers)?;
    if verdict.action_key != key {
        return Err(HttpError::BadRequest("verdict action key mismatch"));
    }
    write_verdict(app, identity, verdict, write_lease(&headers)?).await
}

async fn write_verdict(
    app: Arc<App>,
    identity: Identity,
    verdict: ActionVerdict,
    lease: Option<WriteLease<'_>>,
) -> Result<Response, HttpError> {
    let tier = identity.role.write_tier().ok_or(HttpError::Forbidden)?;
    let attempt = lease.as_ref().map(|lease| lease.attempt_id);
    let guard = app.coord.begin_write(
        &identity,
        verdict.action_key,
        lease,
        Some(&verdict.produced_by_host),
        WriteKind::Verdict,
    )?;
    task::spawn(async move {
        if verdict.is_success() && !verdict.is_flaky {
            let hash = verdict.action_key;
            let stored = StoredVerdict {
                verdict,
                output_attempt: attempt,
            };
            check_outputs(&app, &identity, &stored, tier)
                .await
                .map_err(|error| {
                    if matches!(error, HttpError::NotFound) {
                        HttpError::Conflict
                    } else {
                        error
                    }
                })?;
            let payload = serde_json::to_vec(&stored).map_err(|_| HttpError::Internal)?;
            if payload.len() > JSON_LIMIT {
                return Err(HttpError::Store(StoreError::TooLarge));
            }
            let key = verdict_key(hash)?;
            let length = u64::try_from(payload.len()).map_err(|_| HttpError::Internal)?;
            let request = PutRequest {
                tenant: &identity.tenant,
                role: identity.role,
                author: &identity.author,
                protocol: ACTION,
                key: &key,
                content_length: length,
            };
            if tier == TrustTier::Swarm {
                remove_orphaned_verdict(&app, &identity, hash, &key).await?;
            }
            app.store
                .put_stream(
                    request,
                    ObjectMeta::default(),
                    stream::once(async move { Ok::<_, StoreError>(Bytes::from(payload)) }),
                )
                .await?;
            app.metrics.written(ACTION, length);
        } else if attempt.is_none() {
            return Err(HttpError::BadRequest(
                "only successful non-flaky verdicts are cached",
            ));
        }
        guard.completed()?;
        let response = if attempt.is_some() {
            (ResponseTier(tier), Json(json!({"status": "completed"}))).into_response()
        } else {
            (ResponseTier(tier), StatusCode::NO_CONTENT).into_response()
        };
        Ok(response)
    })
    .await
    .map_err(|_| HttpError::Internal)?
}

async fn get_outputs(
    State(app): State<Arc<App>>,
    Path(action): Path<ContentHash>,
    headers: HeaderMap,
) -> Result<Response, HttpError> {
    let identity = app.auth.authenticate(&headers)?;
    match read_verdict(&app, &identity, action).await {
        Ok((record, _, tier)) => {
            let expected = record.verdict.outputs_hash.ok_or(HttpError::NotFound)?;
            let key = outputs_key(action, record.output_attempt)?;
            let (stream, meta, output_tier) = app
                .store
                .open_get(&identity.tenant, identity.role, ACTION, &key)
                .await?;
            if output_tier != tier || meta.content_blake3 != expected {
                return Err(HttpError::NotFound);
            }
            blobs::respond_download(stream, &meta, tier, ACTION)
        }
        Err(HttpError::NotFound) => {
            blobs::download(&app, &identity, ACTION, &outputs_key(action, None)?).await
        }
        Err(error) => Err(error),
    }
}

async fn put_outputs(
    State(app): State<Arc<App>>,
    Path(action): Path<ContentHash>,
    request: Request,
) -> Result<Response, HttpError> {
    let identity = app.auth.authenticate(request.headers())?;
    let lease = write_lease(request.headers())?.ok_or(HttpError::Conflict)?;
    let attempt = lease.attempt_id;
    let guard = app
        .coord
        .begin_write(&identity, action, Some(lease), None, WriteKind::Output)?;
    task::spawn(async move {
        let _guard = guard;
        let key = outputs_key(action, Some(attempt))?;
        let result = blobs::upload(&app, &identity, ACTION, &key, request).await?;
        Ok((ResponseTier(result.tier), StatusCode::CREATED).into_response())
    })
    .await
    .map_err(|_| HttpError::Internal)?
}

async fn read_verdict(
    app: &App,
    identity: &Identity,
    action: ContentHash,
) -> Result<(StoredVerdict, EntryMeta, TrustTier), HttpError> {
    let key = verdict_key(action)?;
    let (stream, meta, tier) = match app
        .store
        .open_get(&identity.tenant, identity.role, ACTION, &key)
        .await
    {
        Ok(found) => found,
        Err(StoreError::NotFound) => return Err(HttpError::NotFound),
        Err(error) => return Err(error.into()),
    };
    let GetStream::Bytes(bytes) = stream else {
        return Err(HttpError::Internal);
    };
    let record =
        serde_json::from_slice::<StoredVerdict>(&bytes).map_err(|_| HttpError::Internal)?;
    if record.verdict.action_key != action {
        return Err(HttpError::Internal);
    }
    Ok((record, meta, tier))
}

async fn remove_orphaned_verdict(
    app: &App,
    identity: &Identity,
    action: ContentHash,
    key: &CacheKey,
) -> Result<(), HttpError> {
    match read_verdict(app, identity, action).await {
        Ok((record, meta, TrustTier::Swarm)) => {
            if let Some(expected) = record.verdict.outputs_hash {
                let outputs = outputs_key(action, record.output_attempt)?;
                app.store
                    .remove_orphaned_verdict(
                        &identity.tenant,
                        key,
                        meta.content_blake3,
                        &outputs,
                        expected,
                    )
                    .await?;
            }
        }
        Ok(_) | Err(HttpError::NotFound) => {}
        Err(error) => return Err(error),
    }
    Ok(())
}

async fn available_verdict(
    app: &App,
    identity: &Identity,
    action: ContentHash,
) -> Result<(StoredVerdict, TrustTier), HttpError> {
    let (record, _, tier) = read_verdict(app, identity, action).await?;
    check_outputs(app, identity, &record, tier).await?;
    Ok((record, tier))
}

async fn check_outputs(
    app: &App,
    identity: &Identity,
    record: &StoredVerdict,
    tier: TrustTier,
) -> Result<(), HttpError> {
    if let Some(expected) = record.verdict.outputs_hash {
        let key = outputs_key(record.verdict.action_key, record.output_attempt)?;
        let (meta, output_tier) = match app
            .store
            .head(&identity.tenant, identity.role, ACTION, &key)
            .await
        {
            Ok(found) => found,
            Err(StoreError::NotFound) => return Err(HttpError::NotFound),
            Err(error) => return Err(error.into()),
        };
        if meta.content_blake3 != expected || output_tier != tier {
            return Err(HttpError::NotFound);
        }
    }
    Ok(())
}

fn verdict_key(action: ContentHash) -> Result<CacheKey, HttpError> {
    CacheKey::new(&format!("verdict/{action}")).map_err(|_| HttpError::Internal)
}

fn outputs_key(action: ContentHash, attempt: Option<u64>) -> Result<CacheKey, HttpError> {
    let key = match attempt {
        Some(id) => format!("outputs/{action}/{id}"),
        None => format!("outputs/{action}"),
    };
    CacheKey::new(&key).map_err(|_| HttpError::Internal)
}

fn write_lease(headers: &HeaderMap) -> Result<Option<WriteLease<'_>>, HttpError> {
    match (headers.get(ATTEMPT_HEADER), headers.get(LEASE_TOKEN_HEADER)) {
        (None, None) => Ok(None),
        (Some(attempt), Some(token)) => {
            let attempt_id = attempt
                .to_str()
                .ok()
                .and_then(|value| value.parse().ok())
                .ok_or(HttpError::BadRequest("invalid attempt id"))?;
            let token = token
                .to_str()
                .map_err(|_| HttpError::BadRequest("invalid lease token"))?;
            Ok(Some(WriteLease { attempt_id, token }))
        }
        _ => Err(HttpError::Conflict),
    }
}

#[derive(Deserialize)]
#[serde(default)]
struct FlakePage {
    limit: u32,
    offset: u64,
}

impl Default for FlakePage {
    fn default() -> Self {
        Self {
            limit: 100,
            offset: 0,
        }
    }
}

async fn get_flakes(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Query(page): Query<FlakePage>,
) -> Result<Json<Vec<FlakeRecord>>, HttpError> {
    let identity = app.auth.authenticate(&headers)?;
    Ok(Json(
        app.store
            .flakes(&identity.tenant, identity.role, page.limit, page.offset)
            .await?,
    ))
}

async fn post_flake(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Json(event): Json<FlakeEvent>,
) -> Result<(StatusCode, Json<Value>), HttpError> {
    let identity = app.auth.authenticate(&headers)?;
    app.store
        .record_flake(&identity.tenant, identity.role, event)
        .await?;
    app.metrics.flakes.increment(1);
    Ok((StatusCode::ACCEPTED, Json(json!({"status": "recorded"}))))
}

async fn purge(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Json(request): Json<AdminPurgeRequest>,
) -> Result<Json<AdminPurgeResponse>, HttpError> {
    let identity = app.auth.authenticate(&headers)?;
    if !identity.role.can_admin() {
        return Err(HttpError::Forbidden);
    }
    let age = Duration::from_secs(request.older_than_secs.unwrap_or_default());
    Ok(Json(
        app.store
            .purge_author_older_than(&identity.tenant, &request.author, age)
            .await?,
    ))
}
