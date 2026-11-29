//! The sync engine: revisions, journals, conflicts and replicas on top of the S3 client.

pub mod chunker;
mod hlc;
mod ids;
mod path;
mod record;

pub use chunker::ChunkParams;
pub use hlc::{Hlc, MAX_FUTURE_MS, MAX_LOGICAL};
pub use ids::{ClientId, RevId};
pub use path::{LogicalPath, MAX_PATH_BYTES, RESERVED_ROOT};
pub use record::{Commit, Kind, MAX_REVISIONS_PER_COMMIT, MAX_SEQ, RECORD_FORMAT, Revision};
pub mod conflict;
pub mod fold;
#[cfg(test)]
#[path = "testkit_test.rs"]
mod testkit;

pub use conflict::{Policy, Resolution, conflict_copy_name};
pub use fold::{Conflict, State};
pub mod batch;
mod call;
pub mod changes;
pub mod clients;
pub mod import;
pub mod namespace;
mod persist;
pub mod replica;
pub mod resolver;
pub mod state;

pub use batch::Batch;
pub use changes::{Change, ChangeKind, Cursor, Origin};
pub use clients::{ClientInfo, ClientRecord};
pub use import::{ImportContent, ImportEntry, ImportOutcome, ImportReport, ImportStatus};
pub use namespace::namespaces;
pub use replica::{Choice, Entry, PutOptions, Replica, ReplicaOptions, SyncReport};
pub use resolver::{ConflictContext, ConflictResolver, Decision, ExtraWrite, Resolvers, Settled};
#[cfg(not(target_arch = "wasm32"))]
pub use state::FileStateStore;
pub use state::{MemoryStateStore, StateStore};
pub mod envelope;
pub mod lease;
pub mod maintenance;
pub mod oplog;
pub mod snapshot;

pub use envelope::EncryptionKey;
pub use lease::Lease;
pub use maintenance::{CompactOptions, CompactReport, GcReport};
pub use snapshot::{Retention, Snapshot};
pub mod reconcile;

pub use reconcile::{BaseEntry, BaseIndex, ContentHasher, LocalEntry, PlanConflict, SyncPlan};
