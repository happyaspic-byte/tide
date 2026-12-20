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

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn gc_is_preview_first_and_only_reclaims_unreferenced_chunks() {
    use tide_core::{chunker, db::Db};
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    let files = tmp.path().join("docs");
    let mut config = cfg(&data, "gc", free_port());
    config.watch = false;
    config.history_limit = 1;
    let handle = Node::start(config).await.unwrap();
    let node = &handle.node;
    let folder = node.add_folder(&files, None).await.unwrap();
    let id = &folder.id;
    for bytes in ["discarded", "history", "current"] {
        std::fs::write(files.join("note"), bytes).unwrap();
        node.rescan_folder(id).await.unwrap();
    }
    let manifest = |s: &str| chunker::manifest_from_bytes(s.as_bytes(), 16 * 1024);
    let store = node.chunk_store(id);
    let db = Db::open(&data.join("tide.db")).unwrap();
    let trash = manifest("trash");
    db.put_manifest(&trash).unwrap();
    db.add_trash(id, "deleted", "trash.blob", 5, &trash.file_hash, "test")
        .unwrap();
    db.put_partial(
        id,
        "part",
        &serde_json::to_string(&manifest("partial")).unwrap(),
    )
    .unwrap();
    for s in ["trash", "partial", "recent"] {
        store
            .put_plaintext(&manifest(s).chunks[0], s.as_bytes(), &folder.folder_key)
            .unwrap();
    }
    let blob = |s: &str| {
        let hash = manifest(s).chunks.remove(0);
        store.root().join(&hash[..2]).join(hash)
    };
    for name in ["discarded", "history", "current", "trash", "partial"] {
        std::fs::File::options()
            .write(true)
            .open(blob(name))
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(86400))
            .unwrap();
    }
    let unknown = blob("discarded").with_extension("notes");
    std::fs::write(&unknown, b"untouched").unwrap();
    let server = tide_api::serve(node.clone(), "127.0.0.1:0", None)
        .await
        .unwrap();
    let collect = |body: &str| {
        tide_api::http_json(
            server.addr,
            "POST",
            &format!("/api/folders/{id}/gc"),
            Some(body),
            None,
        )
        .unwrap()
    };
    let (code, body) = collect("{}");
    assert_eq!(code, 200);
    let preview: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(preview["dry_run"], true);
    assert_eq!(preview["eligible_chunks"], 1);
    assert_eq!(
        preview["eligible_bytes"],
        blob("discarded").metadata().unwrap().len()
    );
    assert_eq!(preview["removed_chunks"], 0);
    assert!(blob("discarded").exists());
    let apply = r#"{"apply":true}"#;
    db.put_partial(id, "broken", "bad json").unwrap();
    assert_ne!(
        collect(apply).0,
        200,
        "incomplete mark set must abort the operation"
    );
    assert!(blob("discarded").exists());
    db.delete_partial(id, "broken").unwrap();
    db.conn()
        .execute(
            "DELETE FROM manifests WHERE file_hash=?1",
            [&trash.file_hash],
        )
        .unwrap();
    assert_ne!(collect(apply).0, 200);
    assert!(blob("discarded").exists());
    db.put_manifest(&trash).unwrap();
    let (code, body) = collect(apply);
    assert_eq!(code, 200);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap()["removed_chunks"],
        1
    );
    assert!(!blob("discarded").exists());
    assert!(unknown.exists());
    for name in ["history", "current", "trash", "partial", "recent"] {
        assert!(blob(name).is_file(), "{name} must remain");
    }
    let version = node.list_history(id, "note").unwrap()[0].id;
    node.restore_version(id, "note", version).await.unwrap();
    assert_eq!(std::fs::read(files.join("note")).unwrap(), b"history");
    server.task.abort();
    handle.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_confirmation_rejects_invalid_payloads_and_stale_previews() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("docs");
    let mut config = cfg(&tmp.path().join("node"), "api", free_port());
    config.watch = false;
    let h = Node::start(config).await.unwrap();
    let server = tide_api::serve(h.node.clone(), "127.0.0.1:0", None)
        .await
        .unwrap();
    std::fs::create_dir_all(&dir).unwrap();
    for i in 0..4 {
        std::fs::write(dir.join(i.to_string()), i.to_string()).unwrap();
    }
    let f = h.node.add_folder(&dir, None).await.unwrap();
    let endpoint = format!("/api/folders/{}/confirm-deletes", f.id);
    let post = |body: &str| {
        tide_api::http_json(server.addr, "POST", &endpoint, Some(body), None)
            .unwrap()
            .0
    };
    for i in 0..3 {
        std::fs::remove_file(dir.join(i.to_string())).unwrap();
    }
    let preview = || {
        let pending = h
            .node
            .status()
            .folders
            .remove(0)
            .pending_mass_delete
            .unwrap();
        serde_json::json!({"revision":pending.revision}).to_string()
    };
    assert_eq!(h.node.rescan_folder(&f.id).await.unwrap().held_deletions, 3);
    let original = preview();
    for body in [r#"{"revision":42}"#, r#"{"revison":"typo"}"#, "invalid"] {
        assert_eq!(post(body), 400, "accepted {body}");
        assert!(h.node.list_tombstones(&f.id).unwrap().is_empty());
    }
    for i in 0..2 {
        std::fs::write(dir.join(i.to_string()), i.to_string()).unwrap();
    }
    // A partially remounted folder must not silently confirm the remainder.
    assert_eq!(h.node.rescan_folder(&f.id).await.unwrap().held_deletions, 1);
    assert_eq!(post(&original), 400);
    assert!(h.node.list_tombstones(&f.id).unwrap().is_empty());
    let current = preview();
    assert_eq!(post(&current), 200);
    assert_eq!(h.node.list_tombstones(&f.id).unwrap().len(), 1);
    assert_eq!(post(&current), 400);
    server.task.abort();
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_pages_continue_after_a_removed_cursor_without_skips() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("docs");
    let mut config = cfg(&tmp.path().join("node"), "page", free_port());
    config.watch = false;
    let h = Node::start(config).await.unwrap();
    let server = tide_api::serve(h.node.clone(), "127.0.0.1:0", None)
        .await
        .unwrap();
    std::fs::create_dir_all(&dir).unwrap();
    for name in ["a", "b", "c", "d", "한글"] {
        std::fs::write(dir.join(name), name).unwrap();
    }
    let f = h.node.add_folder(&dir, None).await.unwrap();
    let get = |query: &str| {
        let (code, body) = tide_api::http_json(
            server.addr,
            "GET",
            &format!("/api/folders/{}/files{query}", f.id),
            None,
            None,
        )
        .unwrap();
        (
            code,
            serde_json::from_str::<serde_json::Value>(&body).unwrap(),
        )
    };
    let (_, first) = get("?limit=2&deleted=false");
    assert_eq!(first["files"].as_array().unwrap().len(), 2);
    assert_eq!(first["next_after"], "b");
    std::fs::remove_file(dir.join("b")).unwrap();
    std::fs::write(dir.join("aa"), b"before cursor").unwrap();
    h.node.rescan_folder(&f.id).await.unwrap();
    let (_, second) = get("?limit=2&after=b&deleted=false");
    assert_eq!(second["files"][0]["path"], "c");
    assert_eq!(second["next_after"], "d");
    let (_, last) = get("?limit=2&after=d&deleted=false");
    assert_eq!(last["files"][0]["path"], "한글");
    assert!(last["next_after"].is_null());
    let (_, deleted) = get("?limit=3&deleted=true");
    assert_eq!(deleted["tombstones"][0]["path"], "b");
    assert!(deleted["files"].as_array().unwrap().is_empty());
    assert_eq!(get("?limit=0").0, 400);
    assert_eq!(get("?limit=1001").0, 400);
    let (_, legacy) = get("");
    assert_eq!(legacy["files"].as_array().unwrap().len(), 5);
    assert_eq!(legacy["tombstones"].as_array().unwrap().len(), 1);
    server.task.abort();
    h.stop().await;
}
