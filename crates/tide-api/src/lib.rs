//! tide-api — REST management plane (axum) + embedded static web dashboard.
//!
//! Every action available in the CLI/UI is also available as REST. The API
//! binds loopback by default; if bound elsewhere a bearer token is required
//! (enforced by `NodeConfig::validate` and the auth middleware below).

use std::net::SocketAddr;

use axum::extract::{Path as AxPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use tide_core::error::TideError;
use tide_node::Node;

const INDEX_HTML: &str = include_str!("../web/index.html");

#[derive(Clone)]
pub struct AppState {
    pub node: Node,
    pub api_token: Option<String>,
}

pub struct ApiServer {
    pub addr: SocketAddr,
    pub task: tokio::task::JoinHandle<()>,
    pub node: Node,
}

pub struct ApiError(TideError);

impl From<TideError> for ApiError {
    fn from(e: TideError) -> Self {
        ApiError(e)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            TideError::NotFound(_) => StatusCode::NOT_FOUND,
            TideError::PermissionDenied(_)
            | TideError::InviteRevoked
            | TideError::InviteUsed
            | TideError::InviteExpired => StatusCode::FORBIDDEN,
            TideError::InvalidInput(_)
            | TideError::InvalidPath(_)
            | TideError::Invite(_)
            | TideError::Config(_)
            | TideError::Protocol(_) => StatusCode::BAD_REQUEST,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (
            status,
            Json(json!({ "error": { "kind": self.0.kind(), "message": self.0.to_string() } })),
        )
            .into_response()
    }
}

type ApiResult<T> = std::result::Result<T, ApiError>;

async fn auth_mw(
    State(state): State<AppState>,
    headers: HeaderMap,
    req: axum::extract::Request,
    next: Next,
) -> Response {
    let Some(expected) = state.api_token.as_deref().filter(|t| !t.is_empty()) else {
        return next.run(req).await;
    };
    let bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(|s| s.to_string());
    let query_token = req.uri().query().and_then(|q| {
        q.split('&')
            .filter_map(|kv| kv.split_once('='))
            .find(|(k, _)| *k == "token")
            .map(|(_, v)| v.to_string())
    });
    let ok = bearer.as_deref() == Some(expected) || query_token.as_deref() == Some(expected);
    if ok {
        next.run(req).await
    } else {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": { "kind": "unauthorized", "message": "missing or invalid API token" } })),
        )
            .into_response()
    }
}

pub fn router(node: Node, api_token: Option<String>) -> Router {
    let state = AppState { node, api_token };
    let api = Router::new()
        .route("/status", get(status))
        .route("/identity", get(identity))
        .route("/folders", get(list_folders).post(add_folder))
        .route("/folders/:id", get(get_folder).delete(remove_folder))
        .route("/folders/:id/files", get(list_files))
        .route("/folders/:id/rescan", post(rescan_folder))
        .route("/folders/:id/gc", post(collect_garbage))
        .route("/folders/:id/integrity", post(check_integrity))
        .route("/folders/:id/confirm-deletes", post(confirm_mass_delete))
        .route("/folders/:id/options", put(set_options))
        .route("/folders/:id/history", get(list_history))
        .route("/folders/:id/restore", post(restore_version))
        .route("/folders/:id/invite", post(create_invite))
        .route("/folders/:id/invites", get(list_invites))
        .route("/folders/:id/requests", get(list_requests))
        .route(
            "/folders/:id/requests/:req_id/approve",
            post(approve_request),
        )
        .route("/folders/:id/requests/:req_id/reject", post(reject_request))
        .route("/invites/:id", delete(revoke_invite))
        .route("/invites/accept", post(accept_invite))
        .route("/peers", get(list_peers).post(add_peer))
        .route("/peers/:device_id", delete(remove_peer))
        .route("/events", get(list_events))
        .route("/trash", get(list_trash))
        .route("/trash/:id/restore", post(restore_trash))
        .route("/requests", get(list_requests_all))
        .route("/discovery", get(discovery))
        .route("/partials/:id", get(list_partials))
        .layer(middleware::from_fn_with_state(state.clone(), auth_mw))
        .with_state(state);

    Router::new().route("/", get(index)).nest("/api", api)
}

async fn index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn status(State(s): State<AppState>) -> Json<Value> {
    Json(serde_json::to_value(s.node.status()).unwrap_or(Value::Null))
}

async fn identity(State(s): State<AppState>) -> Json<Value> {
    Json(json!({
        "device_id": s.node.device_id(),
        "device_name": s.node.device_name(),
        "listen_addr": s.node.listen_addr().map(|a| a.to_string()),
        "advertise_addr": s.node.advertise_addr(),
        "data_dir": s.node.config().data_dir.to_string_lossy(),
    }))
}

async fn list_folders(State(s): State<AppState>) -> Json<Value> {
    let st = s.node.status();
    Json(json!({ "folders": st.folders }))
}

#[derive(Deserialize)]
struct AddFolderReq {
    path: String,
    #[serde(default)]
    name: Option<String>,
}

async fn add_folder(
    State(s): State<AppState>,
    Json(req): Json<AddFolderReq>,
) -> ApiResult<Json<Value>> {
    let f = s
        .node
        .add_folder(std::path::Path::new(&req.path), req.name.as_deref())
        .await?;
    Ok(Json(json!({
        "id": f.id, "name": f.name, "path": f.path, "role": f.role, "read_only": f.read_only
    })))
}

async fn get_folder(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
) -> ApiResult<Json<Value>> {
    let st = s.node.status();
    let f = st
        .folders
        .into_iter()
        .find(|f| f.id == id)
        .ok_or_else(|| ApiError(TideError::NotFound(format!("folder {id}"))))?;
    let files = s.node.list_files(&id)?;
    let partials = s.node.list_partials(&id)?;
    Ok(Json(
        json!({ "folder": f, "files": files, "partials": partials }),
    ))
}

async fn remove_folder(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
) -> ApiResult<Json<Value>> {
    s.node.remove_folder(&id).await?;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct FilesQuery {
    limit: Option<usize>,
    #[serde(default)]
    after: String,
    deleted: Option<bool>,
}

#[derive(serde::Serialize)]
struct FilePage {
    files: Vec<tide_core::db::Entry>,
    tombstones: Vec<tide_core::db::Entry>,
    next_after: Option<String>,
}

async fn list_files(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
    Query(q): Query<FilesQuery>,
) -> ApiResult<Json<FilePage>> {
    // Keep the no-query v1 format. A single ordered DB query covers both
    // arrays, and serialization does not allocate a duplicate JSON tree.
    let (entries, next_after) = s.node.file_page(&id, &q.after, q.limit, q.deleted)?;
    let (tombstones, files) = entries.into_iter().partition(|e| e.deleted);
    Ok(Json(FilePage {
        files,
        tombstones,
        next_after,
    }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GcRequest {
    #[serde(default)]
    apply: bool,
}

async fn collect_garbage(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
    Json(request): Json<GcRequest>,
) -> ApiResult<Json<tide_node::GcReport>> {
    Ok(Json(s.node.collect_garbage(&id, request.apply).await?))
}

async fn check_integrity(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
) -> ApiResult<Json<tide_node::IntegrityReport>> {
    Ok(Json(s.node.check_integrity(&id).await?))
}

async fn rescan_folder(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
    body: Option<Json<RescanReq>>,
) -> ApiResult<Json<Value>> {
    let allow_mass_delete = body.map(|b| b.0.allow_mass_delete).unwrap_or(false);
    let stats = s.node.rescan_folder_with(&id, allow_mass_delete).await?;
    Ok(Json(json!({
        "added": stats.added, "changed": stats.changed, "removed": stats.removed,
        "unchanged": stats.unchanged, "skipped": stats.skipped,
        "held_deletions": stats.held_deletions
    })))
}

#[derive(Deserialize, Default)]
struct RescanReq {
    #[serde(default)]
    allow_mass_delete: bool,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct ConfirmReq {
    revision: Option<String>,
}

async fn confirm_mass_delete(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    // Older clients send an empty POST. A malformed nonempty body must
    // never be interpreted as an approval of the latest preview.
    let req = if body.is_empty() {
        ConfirmReq::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| TideError::input(format!("잘못된 삭제 승인 요청: {e}")))?
    };
    let stats = s.node.confirm_mass_delete_at(&id, req.revision).await?;
    Ok(Json(json!({
        "ok": true,
        "removed": stats.removed, "held_deletions": stats.held_deletions
    })))
}

#[derive(Deserialize)]
struct OptionsReq {
    #[serde(default)]
    selected_subpaths: Option<Vec<String>>,
    #[serde(default)]
    excludes: Option<Vec<String>>,
}

async fn set_options(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
    Json(req): Json<OptionsReq>,
) -> ApiResult<Json<Value>> {
    let f = s
        .node
        .set_folder_options(&id, req.selected_subpaths, req.excludes)?;
    let stats = s.node.rescan_folder(&id).await?;
    Ok(Json(json!({
        "selected_subpaths": f.selected_subpaths, "excludes": f.excludes,
        "rescanned": stats.added + stats.changed + stats.removed
    })))
}

#[derive(Deserialize)]
struct HistoryQuery {
    path: Option<String>,
}

async fn list_history(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
    Query(q): Query<HistoryQuery>,
) -> ApiResult<Json<Value>> {
    let _ = s.node.require_folder(&id)?;
    let path = q.path.unwrap_or_default();
    let versions = if path.is_empty() {
        Vec::new()
    } else {
        s.node.list_history(&id, &path)?
    };
    Ok(Json(json!({ "path": path, "versions": versions })))
}

#[derive(Deserialize)]
struct RestoreReq {
    path: String,
    version_id: i64,
}

async fn restore_version(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
    Json(req): Json<RestoreReq>,
) -> ApiResult<Json<Value>> {
    let e = s
        .node
        .restore_version(&id, &req.path, req.version_id)
        .await?;
    Ok(Json(json!({ "ok": true, "entry": e })))
}

#[derive(Deserialize, Default)]
struct InviteReq {
    #[serde(default)]
    read_only: bool,
    #[serde(default)]
    expires_in_secs: Option<i64>,
    #[serde(default = "default_true")]
    one_time: bool,
}

fn default_true() -> bool {
    true
}

async fn create_invite(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
    Json(req): Json<InviteReq>,
) -> ApiResult<Json<Value>> {
    let info = s
        .node
        .create_invite(&id, req.read_only, req.expires_in_secs, req.one_time)?;
    Ok(Json(serde_json::to_value(info).unwrap_or(Value::Null)))
}

async fn list_invites(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
) -> ApiResult<Json<Value>> {
    let _ = s.node.require_folder(&id)?;
    let invites = s.node.list_invites(&id)?;
    Ok(Json(json!({ "invites": invites })))
}

async fn revoke_invite(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
) -> ApiResult<Json<Value>> {
    let ok = s.node.revoke_invite(&id)?;
    Ok(Json(json!({ "ok": ok })))
}

#[derive(Deserialize)]
struct AcceptReq {
    link: String,
    path: String,
    #[serde(default)]
    name: Option<String>,
    /// A1: join a non-empty local folder by preserving its files as conflict copies.
    #[serde(default)]
    preserve_existing: bool,
}

async fn accept_invite(
    State(s): State<AppState>,
    Json(req): Json<AcceptReq>,
) -> ApiResult<Json<Value>> {
    let f = s
        .node
        .join_folder_with_options(
            &req.link,
            std::path::Path::new(&req.path),
            req.name.as_deref(),
            req.preserve_existing,
        )
        .await?;
    Ok(Json(json!({
        "id": f.id, "name": f.name, "path": f.path, "role": f.role,
        "read_only": f.read_only, "pending_join": s.node.join_pending(&f.id)?
    })))
}

async fn list_peers(State(s): State<AppState>) -> Json<Value> {
    let st = s.node.status();
    Json(json!({ "peers": st.peers, "discovery": st.discovery }))
}

#[derive(Deserialize)]
struct AddPeerReq {
    address: String,
}

async fn add_peer(
    State(s): State<AppState>,
    Json(req): Json<AddPeerReq>,
) -> ApiResult<Json<Value>> {
    s.node.add_manual_peer(&req.address)?;
    Ok(Json(json!({ "ok": true })))
}

async fn remove_peer(
    State(s): State<AppState>,
    AxPath(device_id): AxPath<String>,
) -> ApiResult<Json<Value>> {
    s.node.remove_peer(&device_id)?;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct EventsQuery {
    #[serde(default)]
    since: i64,
    #[serde(default = "default_limit")]
    limit: usize,
}

fn default_limit() -> usize {
    200
}

async fn list_events(
    State(s): State<AppState>,
    Query(q): Query<EventsQuery>,
) -> ApiResult<Json<Value>> {
    let events = s.node.list_events(q.since, q.limit.clamp(1, 1000))?;
    let max_id = events.iter().map(|e| e.id).max().unwrap_or(q.since);
    Ok(Json(json!({ "events": events, "max_id": max_id })))
}

async fn list_trash(State(s): State<AppState>) -> ApiResult<Json<Value>> {
    Ok(Json(json!({ "trash": s.node.list_trash()? })))
}

async fn restore_trash(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
) -> ApiResult<Json<Value>> {
    let tid: i64 = id
        .parse()
        .map_err(|_| ApiError(TideError::InvalidInput("trash id must be a number".into())))?;
    let e = s.node.restore_trash(tid).await?;
    Ok(Json(json!({ "ok": true, "entry": e })))
}

#[derive(Deserialize)]
struct RequestsQuery {
    #[serde(default)]
    folder: Option<String>,
    #[serde(default)]
    state: Option<String>,
}

async fn list_requests(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
) -> ApiResult<Json<Value>> {
    let _ = s.node.require_folder(&id)?;
    let reqs = s.node.list_write_requests(Some(&id), None)?;
    Ok(Json(json!({ "requests": reqs })))
}

async fn list_requests_all(
    State(s): State<AppState>,
    Query(q): Query<RequestsQuery>,
) -> ApiResult<Json<Value>> {
    let reqs = s
        .node
        .list_write_requests(q.folder.as_deref(), q.state.as_deref())?;
    Ok(Json(json!({ "requests": reqs })))
}

async fn approve_request(
    State(s): State<AppState>,
    AxPath((id, req_id)): AxPath<(String, String)>,
) -> ApiResult<Json<Value>> {
    let r = s.node.decide_write_request(&id, &req_id, true)?;
    Ok(Json(json!({ "ok": true, "request": r })))
}

async fn reject_request(
    State(s): State<AppState>,
    AxPath((id, req_id)): AxPath<(String, String)>,
) -> ApiResult<Json<Value>> {
    let r = s.node.decide_write_request(&id, &req_id, false)?;
    Ok(Json(json!({ "ok": true, "request": r })))
}

async fn discovery(State(s): State<AppState>) -> Json<Value> {
    let st = s.node.status();
    Json(json!({ "discovery": st.discovery, "tailscale_peers": st.tailscale_peers }))
}

async fn list_partials(
    State(s): State<AppState>,
    AxPath(id): AxPath<String>,
) -> ApiResult<Json<Value>> {
    let _ = s.node.require_folder(&id)?;
    let partials = s.node.list_partials(&id)?;
    Ok(Json(json!({ "partials": partials })))
}

/// Bind and serve the REST API + web dashboard. Returns the bound address and task.
pub async fn serve(
    node: Node,
    listen: &str,
    api_token: Option<String>,
) -> std::io::Result<ApiServer> {
    let listener = tokio::net::TcpListener::bind(listen).await?;
    let addr = listener.local_addr()?;
    node.set_api_addr(addr);
    let app = router(node.clone(), api_token);
    let node_for_task = node.clone();
    let task = tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, app).await {
            tracing::warn!("api server stopped: {e}");
        }
        let _ = node_for_task;
    });
    Ok(ApiServer { addr, task, node })
}

/// Helper used by tests: simple JSON GET over HTTP/1.1 on localhost.
pub fn http_json(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: Option<&str>,
    token: Option<&str>,
) -> std::io::Result<(u16, String)> {
    use std::io::{Read, Write};
    let mut stream = std::net::TcpStream::connect(addr)?;
    stream.set_read_timeout(Some(std::time::Duration::from_secs(10)))?;
    let body_bytes = body.unwrap_or("").as_bytes();
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body_bytes.len()
    );
    if let Some(t) = token {
        req.push_str(&format!("Authorization: Bearer {t}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes())?;
    stream.write_all(body_bytes)?;
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf)?;
    let text = String::from_utf8_lossy(&buf).to_string();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let code = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    Ok((code, body.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_invite_requires_one_time() {
        let r: InviteReq = serde_json::from_str("{}").unwrap();
        assert!(r.one_time);
        assert!(!r.read_only);
        assert!(r.expires_in_secs.is_none());
    }
}
