//! Coalesce bursts without accumulating an unbounded queue of OS events.
//! An ambiguous or overflowing batch always falls back to a full scan.
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use notify::event::{AccessKind, AccessMode};
use notify::{Event, EventKind, RecursiveMode, Watcher};
use tide_core::db::Folder;
use tide_core::error::{Result, TideError};
use tokio::sync::{oneshot, Notify};

use crate::node::Node;

const MAX_PATHS: usize = 2048;

#[derive(Default)]
struct Batch {
    paths: HashSet<PathBuf>,
    full: bool,
}

impl Batch {
    fn push(&mut self, event: notify::Result<Event>) {
        if self.full {
            return;
        }
        match event {
            Ok(ev) if !ev.need_rescan() && !ev.paths.is_empty() => {
                match ev.kind {
                    EventKind::Access(AccessKind::Close(AccessMode::Write)) => {}
                    EventKind::Access(_) => return,
                    _ => {}
                }
                for path in ev.paths {
                    self.paths.insert(path);
                    if self.paths.len() > MAX_PATHS {
                        self.full = true;
                        break;
                    }
                }
            }
            _ => self.full = true,
        }
    }
}

fn register(
    path: &Path,
    pending: &Arc<Mutex<Batch>>,
    signal: &Arc<Notify>,
) -> Result<notify::RecommendedWatcher> {
    let mut watcher = notify::recommended_watcher({
        let pending = pending.clone();
        let signal = signal.clone();
        move |res| {
            let mut batch = pending.lock().unwrap();
            batch.push(res);
            if batch.full || !batch.paths.is_empty() {
                signal.notify_one();
            }
        }
    })
    .map_err(|e| TideError::input(format!("notify watcher: {e}")))?;
    watcher
        .watch(path, RecursiveMode::Recursive)
        .map_err(|e| TideError::input(format!("notify watch: {e}")))?;

    Ok(watcher)
}

pub fn spawn_folder_watcher(node: &Node, folder: &Folder) -> oneshot::Sender<()> {
    let path = PathBuf::from(&folder.path);
    let pending = Arc::new(Mutex::new(Batch::default()));
    let signal = Arc::new(Notify::new());
    let initial = register(&path, &pending, &signal);
    let task_node = node.clone();
    let folder_id = folder.id.clone();
    let (stop, mut stopped) = oneshot::channel();
    let mut shutdown = task_node.shutdown_receiver();
    node.spawn_tracked(async move {
        let mut watcher = match initial {
            Ok(w) => Some(w),
            Err(e) => {
                task_node.add_event(
                    Some(&folder_id),
                    "error",
                    &format!("파일 감시 시작 실패, 다시 시도합니다: {e}"),
                );
                None
            }
        };
        let mut retry = watcher.is_none();
        let mut delay = 2;
        while !task_node.is_shutting_down() {
            tokio::select! {
                _ = shutdown.changed() => break,
                _ = &mut stopped => break,
                _ = signal.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(delay)), if retry => {}
            }
            // Use a finite window so a continuous stream of writes cannot
            // postpone scans forever. Events during a scan form a new batch.
            tokio::time::sleep(Duration::from_millis(200)).await;
            if task_node.is_shutting_down()
                || stopped
                    .try_recv()
                    .is_err_and(|e| e == oneshot::error::TryRecvError::Closed)
            {
                break;
            }
            let batch = std::mem::take(&mut *pending.lock().unwrap());
            if !batch.full && !retry && batch.paths.is_empty() {
                continue;
            }

            // A watch follows the old directory inode after a rename or
            // unmount. Reattach to the new root, then reconcile every path.
            let reattach = watcher.is_none() || batch.paths.contains(&path);
            if reattach {
                watcher = register(&path, &pending, &signal).ok();
            }
            let paths = (!retry && !batch.full && !reattach).then_some(batch.paths);
            match task_node
                .scan(&folder_id, crate::scan::DeletePolicy::Guard, paths)
                .await
            {
                Ok(_) => {
                    if retry && watcher.is_some() {
                        task_node.add_event(
                            Some(&folder_id),
                            "watch_resumed",
                            "파일 감시와 색인 갱신을 재개했습니다",
                        );
                    }
                    // A filesystem without native notifications falls back to
                    // periodic scans until registration succeeds.
                    retry = watcher.is_none();
                }
                Err(TideError::NotFound(_)) => break,
                Err(e) => {
                    if !retry {
                        task_node.add_event(
                            Some(&folder_id),
                            "error",
                            &format!("파일 스캔 실패, 다시 시도합니다: {e}"),
                        );
                    }
                    if !path.is_dir() {
                        watcher = None;
                    }
                    tracing::warn!("watcher rescan {folder_id}: {e}");
                    retry = true;
                }
            }
            delay = if retry { (delay * 2).min(60) } else { 2 };
        }
    });
    stop
}
