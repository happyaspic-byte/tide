//! REST API smoke test: two nodes managed entirely through the API.

use std::path::Path;
use std::time::{Duration, Instant};

use tide_core::config::NodeConfig;
use tide_node::Node;

fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

fn cfg(data_dir: &Path, name: &str, port: u16) -> NodeConfig {
    let addr = format!("127.0.0.1:{port}");
    NodeConfig {
        data_dir: data_dir.to_path_buf(),
        listen: addr.clone(),
        api_listen: None,
        advertise_addr: Some(addr),
        device_name: Some(name.to_string()),
        chunk_size: 16 * 1024,
        sync_tick_ms: 40,
        dial_interval_ms: 60,
        tailscale_discovery: false,
        watch: true,
        connect_timeout_ms: 1500,
        ..Default::default()
    }
}

async fn wait_until<F: FnMut() -> bool>(timeout_ms: u64, mut cond: F) -> bool {
    let start = Instant::now();
    loop {
        if cond() {
            return true;
        }
        if start.elapsed() >= Duration::from_millis(timeout_ms) {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rest_api_end_to_end() {
    let tmp = tempfile::tempdir().unwrap();
    let a_dir = tmp.path().join("a-files");
    let b_dir = tmp.path().join("b-files");

    let a = Node::start(cfg(&tmp.path().join("node-a"), "api-a", free_port()))
        .await
        .unwrap();
    let b = Node::start(cfg(&tmp.path().join("node-b"), "api-b", free_port()))
        .await
        .unwrap();

    // API with a bearer token on node A, without on node B.
    let srv_a = tide_api::serve(a.node.clone(), "127.0.0.1:0", Some("s3cret".into()))
        .await
        .unwrap();
    let srv_b = tide_api::serve(b.node.clone(), "127.0.0.1:0", None)
        .await
        .unwrap();
    let aa = srv_a.addr;
    let ab = srv_b.addr;

    // Auth: missing token → 401, correct token → 200.
    let (code, _) = tide_api::http_json(aa, "GET", "/api/status", None, None).unwrap();
    assert_eq!(code, 401);
    let (code, body) = tide_api::http_json(aa, "GET", "/api/status", None, Some("s3cret")).unwrap();
    assert_eq!(code, 200);
    let st: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(st["device_name"], "api-a");

    // Web dashboard is served.
    let (code, html) = tide_api::http_json(aa, "GET", "/", None, None).unwrap();
    assert_eq!(code, 200);
    assert!(html.contains("tide"));

    // Add folder on A with a file, via API.
    std::fs::create_dir_all(&a_dir).unwrap();
    std::fs::write(a_dir.join("rest.txt"), b"via rest api").unwrap();
    let req = serde_json::json!({"path": a_dir.to_string_lossy(), "name": "RestDocs"}).to_string();
    let (code, body) =
        tide_api::http_json(aa, "POST", "/api/folders", Some(&req), Some("s3cret")).unwrap();
    assert_eq!(code, 200, "add folder body: {body}");
    let folder: serde_json::Value = serde_json::from_str(&body).unwrap();
    let fid = folder["id"].as_str().unwrap().to_string();

    // Files list reflects the scanned file.
    let (code, body) = tide_api::http_json(
        aa,
        "GET",
        &format!("/api/folders/{fid}/files"),
        None,
        Some("s3cret"),
    )
    .unwrap();
    assert_eq!(code, 200);
    let files: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(files["files"].as_array().unwrap().len(), 1);
    assert_eq!(files["files"][0]["path"], "rest.txt");

    // Rescan via API: no body (dashboard-style), an explicit flag body, and the
    // confirm-deletes route are all accepted.
    let (code, body) = tide_api::http_json(
        aa,
        "POST",
        &format!("/api/folders/{fid}/rescan"),
        None,
        Some("s3cret"),
    )
    .unwrap();
    assert_eq!(code, 200, "rescan without body: {body}");
    let rescan: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(rescan["held_deletions"], 0);
    let (code, body) = tide_api::http_json(
        aa,
        "POST",
        &format!("/api/folders/{fid}/rescan"),
        Some("{\"allow_mass_delete\":true}"),
        Some("s3cret"),
    )
    .unwrap();
    assert_eq!(code, 200, "rescan with allow_mass_delete: {body}");
    let (code, body) = tide_api::http_json(
        aa,
        "POST",
        &format!("/api/folders/{fid}/confirm-deletes"),
        Some("{}"),
        Some("s3cret"),
    )
    .unwrap();
    assert_eq!(code, 200, "confirm-deletes: {body}");
    let confirmed: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(confirmed["ok"], true);

    // Create an invite link via API (defaults: one-time, 24h).
    let inv_req = serde_json::json!({}).to_string();
    let (code, body) = tide_api::http_json(
        aa,
        "POST",
        &format!("/api/folders/{fid}/invite"),
        Some(&inv_req),
        Some("s3cret"),
    )
    .unwrap();
    assert_eq!(code, 200, "invite body: {body}");
    let inv: serde_json::Value = serde_json::from_str(&body).unwrap();
    let link = inv["link"].as_str().unwrap().to_string();
    assert!(link.starts_with("tide://invite/"));
    assert_eq!(inv["one_time"], true);
    assert!(inv["expires_at"].as_i64().is_some());

    // Node B joins through its API.
    let join_req = serde_json::json!({"link": link, "path": b_dir.to_string_lossy()}).to_string();
    let (code, body) =
        tide_api::http_json(ab, "POST", "/api/invites/accept", Some(&join_req), None).unwrap();
    assert_eq!(code, 200, "join body: {body}");

    // File arrives on B.
    assert!(
        wait_until(8000, || {
            std::fs::read(b_dir.join("rest.txt")).ok().as_deref()
                == Some(b"via rest api".as_slice())
        })
        .await,
        "file should sync to B via API-joined folder"
    );

    // Status on B shows the shared folder and a connected peer.
    let (_, body) = tide_api::http_json(ab, "GET", "/api/status", None, None).unwrap();
    let st_b: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(st_b["folders"].as_array().unwrap().len(), 1);
    assert_eq!(st_b["folders"][0]["role"], "member");
    assert!(
        wait_until(3000, || {
            let (_, b) = tide_api::http_json(ab, "GET", "/api/status", None, None)
                .unwrap_or((0, String::new()));
            serde_json::from_str::<serde_json::Value>(&b)
                .map(|v| {
                    v["peers"]
                        .as_array()
                        .map(|p| p.iter().any(|x| x["connected"] == true))
                        .unwrap_or(false)
                })
                .unwrap_or(false)
        })
        .await
    );

    // Events endpoint.
    let (code, body) = tide_api::http_json(
        aa,
        "GET",
        "/api/events?since=0&limit=50",
        None,
        Some("s3cret"),
    )
    .unwrap();
    assert_eq!(code, 200);
    let ev: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(!ev["events"].as_array().unwrap().is_empty());

    // Invite list + revoke via API.
    let (code, body) = tide_api::http_json(
        aa,
        "GET",
        &format!("/api/folders/{fid}/invites"),
        None,
        Some("s3cret"),
    )
    .unwrap();
    assert_eq!(code, 200);
    let invites: serde_json::Value = serde_json::from_str(&body).unwrap();
    // Invite listing never exposes the token hash or the link/folder key.
    assert!(invites["invites"][0].get("token_hash").is_none());
    assert!(!body.contains("tide://invite/"));
    let inv_id = invites["invites"][0]["id"].as_str().unwrap().to_string();
    let (code, _) = tide_api::http_json(
        aa,
        "DELETE",
        &format!("/api/invites/{inv_id}"),
        None,
        Some("s3cret"),
    )
    .unwrap();
    assert_eq!(code, 200);

    // Unknown folder → 404 JSON error.
    let (code, body) =
        tide_api::http_json(aa, "GET", "/api/folders/nope", None, Some("s3cret")).unwrap();
    assert_eq!(code, 404);
    let err: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(err["error"]["kind"], "not_found");

    srv_a.task.abort();
    srv_b.task.abort();
    a.stop().await;
    b.stop().await;
}
