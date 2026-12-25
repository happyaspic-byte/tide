use std::fs;
use std::path::{Path, PathBuf};

use tide_core::config::NodeConfig;
use tide_core::crypto::blake3_hex;
use tide_node::{Node, NodeHandle};

async fn start(root: &Path) -> NodeHandle {
    Node::start(NodeConfig {
        data_dir: root.join("state"),
        listen: "127.0.0.1:0".into(),
        api_listen: None,
        watch: false,
        tailscale_discovery: false,
        ..Default::default()
    })
    .await
    .unwrap()
}

fn blob(root: &Path, bytes: &[u8]) -> PathBuf {
    let hash = blake3_hex(bytes);
    root.join(&hash[..2]).join(hash)
}

#[tokio::test]
async fn repairs_shared_missing_and_corrupt_chunks_once_without_indexing_edits() {
    let tmp = tempfile::tempdir().unwrap();
    let handle = start(tmp.path()).await;
    let node = &handle.node;
    let dir = tmp.path().join("docs");
    let folder = node.add_folder(&dir, None).await.unwrap();
    let first = vec![42; folder.chunk_size as usize];
    let mut data = first.clone();
    data.extend_from_slice(b"end");
    fs::write(dir.join("a"), &data).unwrap();
    fs::write(dir.join("b"), &data).unwrap();
    node.rescan_folder(&folder.id).await.unwrap();
    let before = node.list_files(&folder.id).unwrap();
    let store = node.chunk_store(&folder.id);
    fs::remove_file(blob(store.root(), &first)).unwrap();
    fs::write(blob(store.root(), b"end"), b"damaged").unwrap();
    data[0] ^= 1;
    fs::write(dir.join("a"), &data).unwrap();

    let report = node.check_integrity(&folder.id).await.unwrap();
    assert_eq!(report.checked_files, 2);
    assert_eq!(report.checked_chunks, 2);
    assert_eq!(report.missing_chunks, 1);
    assert_eq!(report.corrupt_chunks, 1);
    assert_eq!(report.repaired_chunks, 2);
    assert!(report.unrecoverable_files.is_empty());
    assert_eq!(report.changed_files, ["a"]);
    for bytes in [first.as_slice(), b"end"] {
        assert_eq!(
            store
                .get_plaintext(&blake3_hex(bytes), &folder.folder_key)
                .unwrap(),
            bytes
        );
    }
    assert_eq!(fs::read(dir.join("a")).unwrap(), data);
    assert_eq!(node.list_files(&folder.id).unwrap(), before);
    let again = node.check_integrity(&folder.id).await.unwrap();
    assert_eq!(again.repaired_chunks, 0);
    assert!(again.damaged_files.is_empty());
    handle.stop().await;
}

#[tokio::test]
async fn refuses_changed_and_missing_sources_even_if_one_chunk_still_matches() {
    let tmp = tempfile::tempdir().unwrap();
    let handle = start(tmp.path()).await;
    let node = &handle.node;
    let dir = tmp.path().join("docs");
    let folder = node.add_folder(&dir, None).await.unwrap();
    let mut data = vec![1; folder.chunk_size as usize + 1];
    fs::write(dir.join("a"), &data).unwrap();
    fs::write(dir.join("b"), &data).unwrap();
    node.rescan_folder(&folder.id).await.unwrap();
    let store = node.chunk_store(&folder.id);
    let chunk = blob(store.root(), &[1]);
    fs::remove_file(&chunk).unwrap();
    data[0] ^= 1;
    fs::write(dir.join("a"), &data).unwrap();
    fs::remove_file(dir.join("b")).unwrap();
    let report = node.check_integrity(&folder.id).await.unwrap();
    assert_eq!(report.unrecoverable_files, ["a", "b"]);
    assert_eq!(report.changed_files, ["a"]);
    assert_eq!(report.unavailable_files, ["b"]);
    assert!(!chunk.exists());
    assert!(!dir.join("b").exists());
    assert_eq!(fs::read(dir.join("a")).unwrap(), data);
    handle.stop().await;
}

#[tokio::test]
async fn bad_manifest_does_not_hide_unrecoverable_history_or_block_other_repairs() {
    let tmp = tempfile::tempdir().unwrap();
    let handle = start(tmp.path()).await;
    let node = &handle.node;
    let dir = tmp.path().join("docs");
    let folder = node.add_folder(&dir, None).await.unwrap();
    fs::write(dir.join("a"), b"old").unwrap();
    node.rescan_folder(&folder.id).await.unwrap();
    fs::write(dir.join("a"), b"new").unwrap();
    fs::write(dir.join("b"), b"good").unwrap();
    node.rescan_folder(&folder.id).await.unwrap();
    let store = node.chunk_store(&folder.id);
    fs::remove_file(blob(store.root(), b"old")).unwrap();
    fs::remove_file(blob(store.root(), b"good")).unwrap();
    let db = tide_core::db::Db::open(&tmp.path().join("state/tide.db")).unwrap();
    db.conn().execute_batch(
        "UPDATE manifests SET json='{' WHERE file_hash IN (SELECT file_hash FROM files WHERE path='a')",
    ).unwrap();
    let report = node.check_integrity(&folder.id).await.unwrap();
    assert_eq!(report.invalid_manifests, ["a"]);
    assert_eq!(report.repaired_chunks, 1);
    assert_eq!(report.unrecoverable_chunks, 1);
    let version = node.list_history(&folder.id, "a").unwrap().remove(0);
    assert!(report
        .unrecoverable_files
        .contains(&format!("version:{}:a", version.id)));
    assert_eq!(fs::read(dir.join("a")).unwrap(), b"new");
    handle.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn never_follows_replaced_parent_into_matching_external_source() {
    let tmp = tempfile::tempdir().unwrap();
    let handle = start(tmp.path()).await;
    let node = &handle.node;
    let dir = tmp.path().join("docs");
    let sub = dir.join("sub");
    fs::create_dir_all(&sub).unwrap();
    fs::write(sub.join("file"), b"bytes").unwrap();
    let folder = node.add_folder(&dir, None).await.unwrap();
    let outside = tmp.path().join("other");
    fs::rename(&sub, &outside).unwrap();
    std::os::unix::fs::symlink(&outside, &sub).unwrap();
    let chunk = blob(node.chunk_store(&folder.id).root(), b"bytes");
    fs::remove_file(&chunk).unwrap();
    let report = node.check_integrity(&folder.id).await.unwrap();
    assert_eq!(report.unrecoverable_files, ["sub/file"]);
    assert!(!chunk.exists());
    handle.stop().await;
}
