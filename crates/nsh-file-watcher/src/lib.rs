//! Cross-platform filesystem watcher for Native Shell (`nsh-file-watcher`), backed by [`libfswatch`].
//!
//! Wraps [`libfswatch`] with NSH `capabilities.fs.read` sandbox enforcement, path placeholder
//! resolution, symlink containment, and `FileWatcher` / `watch` JS/TSX module bindings.

#![deny(missing_docs)]
#![forbid(unsafe_code)]

pub mod auth;
pub use libfswatch::{debounce, error, filter, policy};
pub mod watcher;

pub use auth::{
    AuthorizedWatchTarget, NshPathPolicy, authorize_filter, authorize_watch_path, is_contained_in_root,
    is_event_path_contained, resolve_lexical_watch_path, resolve_watch_path, resolve_without_following_leaf,
};
pub use libfswatch::{
    AllowAllPolicy, AllowedRootsPolicy, ERR_ACCESS_DENIED, EventCoalescer, FileEvent, PathPolicy,
    WatchEventKind, WatchFilter, WatchTarget, WatcherError, encode_native_path_bytes, io_error_code,
    is_contained_in_root_with_policy, is_event_path_contained_with_policy, is_path_contained_in_root,
    map_notify_kind,
};
pub use watcher::{
    FileWatcher, FileWatcherModule, ResolvedWatchOptions, WatchCallbackBatch, WatchEngine, WatchOptions,
    WatchStream,
};

/// Native Shell (`nshm`) entry point exporting `FileWatcher` and `watch` under `"nsh-file-watcher"`.
#[nsh_core::prelude::native_module("nsh-file-watcher")]
fn native(registry: &mut nsh_core::prelude::Registry) {
    registry.class::<FileWatcher>().module::<FileWatcherModule>();
}
