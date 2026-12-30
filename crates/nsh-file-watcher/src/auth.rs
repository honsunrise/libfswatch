//! NSH capability checks and symlink boundary enforcement for watched paths.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

#[cfg(unix)]
use libfswatch::policy::has_unix_trailing_dir_probe;
use libfswatch::policy::{
    MAX_SYMLINK_DEPTH, PathPolicy, WatchTarget, apply_symlink_target, canonicalize_nearest_ancestor,
    is_contained_in_root_with_policy, is_event_path_contained_with_policy, normalize_lexical,
};
use libfswatch::{WatchFilter, WatcherError};
use notify::event::EventKind;
use nsh_core::access::{Access, FileRefusal, TrustedPaths};
use nsh_core::element::System;

/// Canonicalized watch target paired with its authorized root boundary.
pub type AuthorizedWatchTarget = WatchTarget;

/// [`PathPolicy`] backed by NSH `capabilities.fs.read` authorization (`Access` + `TrustedPaths`).
#[derive(Clone)]
pub struct NshPathPolicy {
    paths: TrustedPaths,
    data_dir: PathBuf,
    access: Arc<Access>,
}

impl NshPathPolicy {
    /// Creates an NSH read-authorization policy from explicit capability components.
    pub fn new(paths: TrustedPaths, data_dir: PathBuf, access: Arc<Access>) -> Self {
        Self {
            paths,
            data_dir,
            access,
        }
    }

    /// Creates an NSH read-authorization policy from a [`System`] handle.
    pub fn from_system(sys: &System) -> Self {
        Self {
            paths: sys.paths.clone(),
            data_dir: sys.data_dir.clone().unwrap_or_default(),
            access: sys.access.clone(),
        }
    }
}

impl std::fmt::Debug for NshPathPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NshPathPolicy")
            .field("data_dir", &self.data_dir)
            .finish_non_exhaustive()
    }
}

impl PathPolicy for NshPathPolicy {
    fn allows_read(&self, path: &Path) -> bool {
        self.access
            .authorize_file_with_paths(path, &self.data_dir, &self.paths, false)
            .is_ok()
    }
}

/// Attaches NSH `capabilities.fs.read` authorization to a [`WatchFilter`] so `.gitignore`/`.ignore`
/// files outside granted read roots are never loaded.
#[must_use]
pub fn authorize_filter(
    filter: WatchFilter,
    paths: TrustedPaths,
    data_dir: PathBuf,
    access: Arc<Access>,
) -> WatchFilter {
    filter.with_policy(Arc::new(NshPathPolicy::new(paths, data_dir, access)))
}

/// Authorizes `path` for read-only watching under `sys.access` (`capabilities.fs.read`)
/// and ensures symlinks cannot escape granted filesystem roots.
pub fn authorize_watch_path(path: &str, sys: &System) -> Result<AuthorizedWatchTarget, WatcherError> {
    if path.trim().is_empty() {
        return Err(WatcherError::InvalidInput("watch path must not be empty".to_owned()));
    }

    let data_dir = sys.data_dir.as_deref().unwrap_or_else(|| Path::new(""));
    let authorized = sys
        .access
        .authorize_file_with_paths(Path::new(path), data_dir, &sys.paths, false)
        .map_err(|refusal| match refusal {
            FileRefusal::Invalid(message) => classify_invalid_refusal(path, message, sys),
            other => map_refusal(path, other),
        })?;
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut kernel_check_path = expand_placeholder(path, sys).unwrap_or_else(|| authorized.clone());
    #[cfg(unix)]
    if has_unix_trailing_dir_probe(Path::new(path)) && !has_unix_trailing_dir_probe(&kernel_check_path) {
        kernel_check_path.push(".");
    }
    let lexical_path = resolve_lexical_watch_path(path, sys).unwrap_or_else(|| authorized.clone());
    let expanded_path = resolve_without_following_leaf(path, sys).unwrap_or_else(|| authorized.clone());

    // Verify the requested path is actually resolvable by the OS kernel before trusting
    // `canonicalize` (glibc `realpath` can pop `..` across an unsearchable directory in
    // user space, and lexical normalization strips trailing `/.` and `/`).
    if let Err(err) = std::fs::metadata(&kernel_check_path) {
        return Err(classify_invalid_refusal(path, err.to_string(), sys));
    }

    let metadata = std::fs::symlink_metadata(&authorized).map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            WatcherError::NotFound {
                message: format!("watch path `{path}` does not exist"),
                path: path.to_owned(),
            }
        } else {
            WatcherError::from(err)
        }
    })?;

    let canonical_path = std::fs::canonicalize(&authorized).map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            WatcherError::NotFound {
                message: format!("watch path `{path}` does not exist"),
                path: path.to_owned(),
            }
        } else {
            WatcherError::from(err)
        }
    })?;

    // Re-verify the canonicalized path against `authorize_file_with_paths` so that
    // any symlink pointing outside granted `capabilities.fs.read` roots is rejected.
    sys.access
        .authorize_file_with_paths(&canonical_path, data_dir, &sys.paths, false)
        .map_err(|refusal| map_refusal(path, refusal))?;

    let canonical_root = if metadata.is_dir() || canonical_path.is_dir() {
        canonical_path.clone()
    } else {
        canonical_path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| canonical_path.clone())
    };

    Ok(AuthorizedWatchTarget {
        requested: path.to_owned(),
        lexical_path,
        expanded_path,
        canonical_path,
        canonical_root,
    })
}

/// Checks whether an event path stays within `canonical_root` without escaping via symlink
/// or parent traversal (`..`), and remains authorized under NSH `capabilities.fs.read`.
pub fn is_contained_in_root(
    event_path: &Path,
    canonical_root: &Path,
    paths: &TrustedPaths,
    data_dir: &Path,
    access: &Arc<Access>,
) -> bool {
    let policy = NshPathPolicy::new(paths.clone(), data_dir.to_path_buf(), Arc::clone(access));
    is_contained_in_root_with_policy(event_path, canonical_root, &policy)
}

/// Checks whether an event path is authorized for delivery under the watched target.
///
/// Child paths must stay within `canonical_root`. When the watched target itself is
/// removed or moved away (`DELETE_SELF` / `MOVE_SELF`), exact-match removal and rename
/// events are allowed if the path no longer exists and remains authorized.
pub fn is_event_path_contained(
    event_path: &Path,
    event_kind: EventKind,
    canonical_path: &Path,
    canonical_root: &Path,
    paths: &TrustedPaths,
    data_dir: &Path,
    access: &Arc<Access>,
) -> bool {
    let policy = NshPathPolicy::new(paths.clone(), data_dir.to_path_buf(), Arc::clone(access));
    is_event_path_contained_with_policy(event_path, event_kind, canonical_path, canonical_root, &policy)
}

/// Resolves a user-supplied watch path (including NSH placeholders such as `${dataDir}`)
/// into its canonical path, falling back to canonicalizing the nearest existing ancestor
/// when the target itself was already deleted.
pub fn resolve_watch_path(path: &str, sys: &System) -> Option<PathBuf> {
    let expanded = expand_placeholder(path, sys)?;

    if let Ok(canonical) = std::fs::canonicalize(&expanded) {
        return Some(canonical);
    }

    canonicalize_nearest_ancestor(&expanded)
}

/// Resolves a user-supplied watch path (including NSH placeholders) into its absolute path
/// with canonical ancestors without dereferencing a trailing symlink.
pub fn resolve_without_following_leaf(path: &str, sys: &System) -> Option<PathBuf> {
    let expanded = expand_placeholder(path, sys)?;
    if expanded.components().any(|c| matches!(c, Component::ParentDir)) {
        return None;
    }
    if let (Some(parent), Some(name)) = (expanded.parent(), expanded.file_name())
        && let Some(canon_parent) = canonicalize_nearest_ancestor(parent)
    {
        return Some(canon_parent.join(name));
    }
    canonicalize_nearest_ancestor(&expanded)
}

/// Expands NSH placeholders (such as `${dataDir}`) and normalizes `.` segments lexically
/// without dereferencing any intermediate or trailing symlinks.
pub fn resolve_lexical_watch_path(path: &str, sys: &System) -> Option<PathBuf> {
    let expanded = expand_placeholder(path, sys)?;
    normalize_lexical(&expanded)
}

fn expand_placeholder(path: &str, sys: &System) -> Option<PathBuf> {
    if path.trim().is_empty() {
        return None;
    }
    let data_dir = sys.data_dir.as_deref().unwrap_or_else(|| Path::new(""));
    if path.starts_with("${") {
        sys.paths.resolve_root(path, data_dir).ok()
    } else {
        Some(PathBuf::from(path))
    }
}

fn classify_invalid_refusal(path: &str, message: String, sys: &System) -> WatcherError {
    let data_dir = sys.data_dir.as_deref().unwrap_or_else(|| Path::new(""));
    let expanded = if path.starts_with("${") {
        match sys.paths.resolve_root(path, data_dir) {
            Ok(p) => p,
            Err(_) => return WatcherError::InvalidInput(message),
        }
    } else {
        PathBuf::from(path)
    };

    if !expanded.is_absolute() || expanded.components().any(|c| matches!(c, Component::ParentDir)) {
        return WatcherError::InvalidInput(message);
    }

    // Resolve the full requested path component-by-component, following symlinks with a strict
    // hop cap so an unresolvable symlink pointing outside granted roots can never leak external
    // `ENOENT` vs `EACCES` errors by falling back to its authorized lexical parent.
    let mut current = PathBuf::new();
    let mut pending: VecDeque<OsString> = VecDeque::new();
    for comp in expanded.components() {
        match comp {
            Component::Prefix(p) => current.push(p.as_os_str()),
            Component::RootDir => current.push(comp.as_os_str()),
            Component::CurDir => {},
            Component::ParentDir => return WatcherError::InvalidInput(message),
            Component::Normal(seg) => pending.push_back(seg.to_os_string()),
        }
    }
    #[cfg(unix)]
    if has_unix_trailing_dir_probe(&expanded) || has_unix_trailing_dir_probe(Path::new(path)) {
        pending.push_back(OsString::from("."));
    }

    let mut symlink_hops = 0usize;
    let denied = || WatcherError::AccessDenied {
        message: "filesystem read is not granted by capabilities.fs".to_owned(),
        path: path.to_owned(),
    };

    while let Some(segment) = pending.pop_front() {
        if segment == "." {
            #[cfg(unix)]
            if let Err(io_err) = std::fs::symlink_metadata(current.join(".")) {
                return authorize_resolved_ancestor_or_deny(path, &current, io_err, data_dir, sys);
            }
            continue;
        }
        if segment == ".." {
            #[cfg(unix)]
            if let Err(io_err) = std::fs::symlink_metadata(current.join("..")) {
                return authorize_resolved_ancestor_or_deny(path, &current, io_err, data_dir, sys);
            }
            current.pop();
            continue;
        }

        let next = current.join(&segment);
        match std::fs::symlink_metadata(&next) {
            Ok(meta) if meta.file_type().is_symlink() => {
                symlink_hops += 1;
                if symlink_hops > MAX_SYMLINK_DEPTH {
                    return denied();
                }
                let link_target = match std::fs::read_link(&next) {
                    Ok(target) => target,
                    Err(err) => {
                        return authorize_resolved_ancestor_or_deny(path, &current, err, data_dir, sys);
                    },
                };
                if !apply_symlink_target(&mut current, &mut pending, &link_target) {
                    return denied();
                }
            },
            Ok(meta) => {
                if !pending.is_empty() && !meta.file_type().is_dir() {
                    return authorize_resolved_ancestor_or_deny(
                        path,
                        &current,
                        std::io::Error::from(std::io::ErrorKind::NotADirectory),
                        data_dir,
                        sys,
                    );
                }
                current = next;
            },
            Err(io_err) => {
                if io_err.kind() == std::io::ErrorKind::NotFound {
                    if pending.iter().any(|seg| seg == "..") {
                        return denied();
                    }
                    if let Ok(canon_current) = std::fs::canonicalize(&current) {
                        let mut full_target = canon_current.join(&segment);
                        for rem in &pending {
                            if rem != "." {
                                full_target.push(rem);
                            }
                        }
                        if sys
                            .access
                            .authorize_file_with_paths(&full_target, data_dir, &sys.paths, false)
                            .is_ok()
                        {
                            return WatcherError::NotFound {
                                message: format!("watch path `{path}` does not exist"),
                                path: path.to_owned(),
                            };
                        }
                    }
                    return denied();
                }
                return authorize_resolved_ancestor_or_deny(path, &current, io_err, data_dir, sys);
            },
        }
    }

    match std::fs::canonicalize(&current) {
        Ok(resolved) => match sys
            .access
            .authorize_file_with_paths(&resolved, data_dir, &sys.paths, false)
        {
            Ok(_) => WatcherError::InvalidInput(message),
            Err(refusal) => map_refusal(path, refusal),
        },
        Err(io_err) => {
            let parent = current.parent().unwrap_or(current.as_path());
            authorize_resolved_ancestor_or_deny(path, parent, io_err, data_dir, sys)
        },
    }
}

fn authorize_resolved_ancestor_or_deny(
    requested: &str,
    resolved_ancestor: &Path,
    io_err: std::io::Error,
    data_dir: &Path,
    sys: &System,
) -> WatcherError {
    let denied = || WatcherError::AccessDenied {
        message: "filesystem read is not granted by capabilities.fs".to_owned(),
        path: requested.to_owned(),
    };
    let Ok(canon_ancestor) = std::fs::canonicalize(resolved_ancestor) else {
        return denied();
    };
    if let Err(refusal) = sys
        .access
        .authorize_file_with_paths(&canon_ancestor, data_dir, &sys.paths, false)
    {
        return map_refusal(requested, refusal);
    }
    match io_err.kind() {
        std::io::ErrorKind::NotFound => WatcherError::NotFound {
            message: format!("watch path `{requested}` does not exist"),
            path: requested.to_owned(),
        },
        _ => WatcherError::from(io_err),
    }
}

fn map_refusal(path: &str, refusal: FileRefusal) -> WatcherError {
    match refusal {
        FileRefusal::NotGranted(message) => WatcherError::AccessDenied {
            message,
            path: path.to_owned(),
        },
        FileRefusal::Invalid(message) => WatcherError::InvalidInput(message),
        other => WatcherError::AccessDenied {
            message: other.to_string(),
            path: path.to_owned(),
        },
    }
}
