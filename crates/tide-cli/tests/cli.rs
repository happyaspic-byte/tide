//! Exercise both real command entry points against a disposable REST node.
use std::process::Command;

use serde_json::Value;
use tide_core::config::NodeConfig;
use tide_node::Node;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_commands_return_structured_api_results() {
    let tmp = tempfile::tempdir().unwrap();
    let handle = Node::start(NodeConfig {
        data_dir: tmp.path().join("state"),
        listen: "127.0.0.1:0".into(),
        api_listen: None,
        watch: false,
        tailscale_discovery: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let server = tide_api::serve(handle.node.clone(), "127.0.0.1:0", None)
        .await
        .unwrap();
    let endpoint = format!("http://{}", server.addr);
    let run = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_tidectl"))
            .args(["--api", &endpoint, "--json"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let value: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert!(value.is_object(), "{args:?} returned a formatted string");
        value
    };
    assert_eq!(run(&["status"])["stats"]["index_entries_sent"], 0);
    let docs = tmp.path().join("docs");
    let add = run(&["folder", "add", docs.to_str().unwrap(), "--name", "Docs"]);
    assert_eq!(run(&["folder", "list"])["folders"][0]["id"], add["id"]);
    let short = &add["id"].as_str().unwrap()[..12];
    assert_eq!(run(&["folder", "rescan", short])["added"], 0);
    std::fs::write(docs.join("file.txt"), b"abc").unwrap();
    assert_eq!(run(&["folder", "rescan", "Docs"])["added"], 1);
    assert_eq!(
        run(&["folder", "files", "Docs"])["files"][0]["path"],
        "file.txt"
    );
    let store = handle.node.chunk_store(add["id"].as_str().unwrap());
    let hash = tide_core::crypto::blake3_hex(b"abc");
    let chunk = store.root().join(&hash[..2]).join(&hash);
    std::fs::write(&chunk, b"bad").unwrap();
    let report = run(&["folder", "integrity", "Docs"]);
    assert_eq!(report["repaired_chunks"], 1);
    assert_eq!(report["damaged_files"][0], "file.txt");
    assert_eq!(run(&["folder", "integrity", short])["corrupt_chunks"], 0);
    assert_eq!(run(&["folder", "gc", "Docs"])["dry_run"], true);
    assert_eq!(
        run(&["folder", "gc", "Docs", "--apply"])["removed_chunks"],
        0
    );
    assert!(run(&["events"])["events"].is_array());
    assert!(run(&["trash", "list"])["trash"].is_array());
    assert!(run(&["peer", "list"])["peers"].is_array());
    assert!(run(&["history", "Docs", "file.txt"])["versions"].is_array());
    assert!(run(&["requests", "list"])["requests"].is_array());
    assert!(run(&["discovery"])["discovery"].is_object());
    std::fs::write(docs.join("second"), b"2").unwrap();
    std::fs::write(docs.join("1 문서+&?"), b"3").unwrap();
    run(&["folder", "rescan", "Docs"]);
    let first = run(&["folder", "files", "Docs", "--limit", "1"]);
    let cursor = first["next_after"].as_str().unwrap();
    assert_eq!(cursor, "1 문서+&?");
    let second = run(&["folder", "files", "Docs", "--limit", "1", "--after", cursor]);
    assert_eq!(second["files"][0]["path"], "file.txt");
    std::fs::remove_file(docs.join("second")).unwrap();
    std::fs::remove_file(docs.join("file.txt")).unwrap();
    assert_eq!(run(&["folder", "rescan", "Docs"])["held_deletions"], 2);
    let status = run(&["status"]);
    let revision = status["folders"][0]["pending_mass_delete"]["revision"]
        .as_str()
        .unwrap();
    assert_eq!(
        run(&["folder", "confirm-deletes", "Docs", "--revision", revision])["removed"],
        2
    );
    let other = tmp.path().join("other");
    let second = run(&["folder", "add", other.to_str().unwrap(), "--name", "Docs"]);
    let ambiguous = Command::new(env!("CARGO_BIN_EXE_tidectl"))
        .args(["--api", &endpoint, "folder", "rm", "Docs"])
        .output()
        .unwrap();
    assert!(!ambiguous.status.success(), "ambiguous folder removed");
    assert_eq!(
        run(&["folder", "list"])["folders"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        run(&["folder", "rm", second["id"].as_str().unwrap()])["ok"],
        true
    );
    assert_eq!(run(&["folder", "rm", "Docs"])["ok"], true);
    let plain = Command::new(env!("CARGO_BIN_EXE_tide"))
        .args(["--api", &endpoint, "status"])
        .output()
        .unwrap();
    assert!(plain.status.success());
    assert!(String::from_utf8(plain.stdout).unwrap().contains("기기:"));
    server.task.abort();
    handle.stop().await;
}

#[cfg(unix)]
#[test]
fn serve_shuts_down_cleanly_on_sigterm() {
    use std::time::{Duration, Instant};
    let tmp = tempfile::tempdir().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_tide"))
        .args([
            "serve",
            "--data-dir",
            tmp.path().to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--api-listen",
            "none",
            "--no-tailscale",
            "--no-watch",
        ])
        .env_remove("TIDE_API_TOKEN")
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(8);
    while !tmp.path().join("config.json").exists() {
        if child.try_wait().unwrap().is_some() || Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("daemon did not start");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap()
        .success());
    while child.try_wait().unwrap().is_none() {
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("daemon did not stop");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let result = child.wait_with_output().unwrap();
    assert!(
        result.status.success(),
        "unclean process exit {:?}",
        result.status
    );
    assert!(String::from_utf8_lossy(&result.stdout).contains("tide 종료됨"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_join_is_reported_as_pending_in_api_and_cli() {
    let tmp = tempfile::tempdir().unwrap();
    let config = |name: &str| NodeConfig {
        data_dir: tmp.path().join(name),
        listen: "127.0.0.1:0".into(),
        api_listen: None,
        watch: false,
        tailscale_discovery: false,
        ..Default::default()
    };
    let owner = Node::start(config("owner")).await.unwrap();
    let folder = owner
        .node
        .add_folder(&tmp.path().join("docs"), None)
        .await
        .unwrap();
    let link = owner
        .node
        .create_invite(&folder.id, false, None, true)
        .unwrap()
        .link;
    owner.stop().await;
    let client = Node::start(config("client")).await.unwrap();
    let server = tide_api::serve(client.node.clone(), "127.0.0.1:0", None)
        .await
        .unwrap();
    let endpoint = format!("http://{}", server.addr);
    let run = |args: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_tide"))
            .args(["--api", &endpoint])
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = String::from_utf8(out.stdout).unwrap();
        assert!(!text.contains(&link));
        text
    };
    let dest = tmp.path().join("dest");
    let joined: Value =
        serde_json::from_str(&run(&["join", &link, dest.to_str().unwrap(), "--json"])).unwrap();
    assert_eq!(joined["pending_join"], true);
    assert!(run(&["status"]).contains("합류 대기"));
    assert!(run(&["folder", "list"]).contains("합류 대기"));
    server.task.abort();
    client.stop().await;
}
