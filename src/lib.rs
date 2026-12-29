//! Cross-platform filesystem watcher for Native Shell (`nsh-file-watcher`).
//!
//! Wraps [`notify`] with event debouncing/coalescing, `.gitignore` / `.ignore` / glob
//! filtering, and NSH `capabilities.fs.read` sandbox + symlink containment enforcement.

#![deny(missing_docs)]

pub mod auth;
pub mod debounce;
pub mod error;
pub mod filter;
pub mod watcher;

pub use auth::{
    AuthorizedWatchTarget, authorize_watch_path, is_contained_in_root, is_event_path_contained,
    resolve_lexical_watch_path, resolve_watch_path, resolve_without_following_leaf,
};
pub use debounce::{EventCoalescer, FileEvent, WatchEventKind, encode_native_path_bytes, map_notify_kind};
pub use error::WatcherError;
pub use filter::WatchFilter;
pub use watcher::{
    FileWatcher, FileWatcherModule, ResolvedWatchOptions, WatchCallbackBatch, WatchEngine, WatchOptions,
    WatchStream,
};

/// Native Shell (`nshm`) entry point exporting `FileWatcher` and `watch` under `"nsh-file-watcher"`.
#[nsh_core::prelude::native_module("nsh-file-watcher")]
fn native(registry: &mut nsh_core::prelude::Registry) {
    registry.class::<FileWatcher>().module::<FileWatcherModule>();
}
