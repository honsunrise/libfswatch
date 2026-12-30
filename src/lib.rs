//! Cross-platform pure-Rust filesystem watcher (`libfswatch`).
//!
//! Wraps [`notify`] with event debouncing/coalescing, `.gitignore` / `.ignore` / glob
//! filtering, and symlink-safe root containment with pluggable [`PathPolicy`] hooks.

#![deny(missing_docs)]
#![forbid(unsafe_code)]

pub mod debounce;
pub mod error;
pub mod filter;
pub mod policy;
pub mod watcher;

pub use debounce::{EventCoalescer, FileEvent, WatchEventKind, encode_native_path_bytes, map_notify_kind};
pub use error::{ERR_ACCESS_DENIED, WatcherError, io_error_code};
pub use filter::WatchFilter;
pub use policy::{
    AllowAllPolicy, AllowedRootsPolicy, AncestorCheck, MAX_SYMLINK_DEPTH, PathPolicy, WatchTarget,
    apply_symlink_target, canonicalize_nearest_ancestor, is_contained_in_root_with_policy,
    is_event_path_contained_with_policy, is_path_contained_in_root, normalize_lexical,
    verify_canonical_ancestors_are_real_dirs,
};
pub use watcher::{
    BatchSink, CancelSignal, JS_DELIVERY_QUEUE_CAPACITY, ResolvedWatchOptions, WatchEngine, WatchOptions,
    WatchStream, WeakCancelSignal,
};
