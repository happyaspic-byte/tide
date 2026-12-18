//! Filesystem watcher → debounced rescan of a folder.

use std::path::Path;
use std::time::Duration;

use notify::{RecursiveMode, Watcher};
use tide_core::db::Folder;
use tide_core::error::{Result, TideError};

use crate::node::Node;

pub fn spawn_folder_watcher(node: &Node, folder: &Folder) -> Result<()> {
    let path = Path::new(&folder.path);
    if !path.is_dir() {
        return Err(TideError::input(format!(
            "folder path is not a directory: {}",
            path.display()
        )));
    }
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<notify::Result<notify::Event>>();
    let mut watcher = notify::recommended_watcher(move |res| {
        let _ = tx.send(res);
    })
    .map_err(|e| TideError::input(format!("notify watcher: {e}")))?;
    watcher
        .watch(path, RecursiveMode::Recursive)
        .map_err(|e| TideError::input(format!("notify watch: {e}")))?;

    let task_node = node.clone();
    let folder_id = folder.id.clone();
    let debounce = Duration::from_millis(200);
    node.spawn_tracked(async move {
        let _watcher = watcher; // keep alive for the lifetime of the task
        let mut shutdown = task_node.shutdown_receiver();
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() { break; }
                }
                ev = rx.recv() => {
                    if ev.is_none() { break; }
                    // Debounce: wait until events go quiet for `debounce`.
                    let deadline = tokio::time::Instant::now() + debounce;
                    while let Ok(Some(_)) = tokio::time::timeout_at(deadline, rx.recv()).await {}
                    if task_node.is_shutting_down() { break; }
                    if let Err(e) = task_node.rescan_folder(&folder_id).await {
                        tracing::warn!("watcher rescan {folder_id}: {e}");
                    }
                }
            }
        }
    });
    Ok(())
}
