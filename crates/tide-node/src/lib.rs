//! tide-node — sync engine: folder index & journal, filesystem watcher, peer
//! sessions, conflict handling, history/trash, read-only write approvals.

mod bandwidth;
mod gc;
pub use gc::GcReport;
mod integrity;
pub mod node;
mod recovery;
pub use integrity::IntegrityReport;
mod restore;
pub(crate) mod runtime;
pub(crate) mod scan;
pub(crate) mod session;
pub(crate) mod swarm;
pub(crate) mod sync;
pub(crate) mod util;
pub(crate) mod watcher;

pub use node::{
    DiscoverySnapshot, FolderStatus, InviteInfo, Node, NodeHandle, PeerStatus, PendingMassDelete,
    ScanStats, StatsSnapshot, StatusSnapshot, TransferInfo,
};
