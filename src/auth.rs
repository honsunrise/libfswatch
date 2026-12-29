//! Capability checks and symlink boundary enforcement for watched paths.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use notify::event::{EventKind, ModifyKind};
use nsh_core::access::{Access, FileRefusal, TrustedPaths};
use nsh_core::element::System;

use crate::error::WatcherError;

/// Canonicalized watch target paired with its authorized root boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedWatchTarget {
    /// Original input path string.
    pub requested: String,
    /// Placeholder-expanded lexical absolute path preserving symlink components.
    pub lexical_path: PathBuf,
    /// Placeholder-expanded absolute path recorded before following a trailing symlink.
    pub expanded_path: PathBuf,
    /// Canonical filesystem path to pass to `notify`.
    pub canonical_path: PathBuf,
    /// Canonical directory root for containment checks on emitted event paths.
    pub canonical_root: PathBuf,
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
/// or parent traversal (`..`).
pub fn is_contained_in_root(
    event_path: &Path,
    canonical_root: &Path,
    paths: &TrustedPaths,
    data_dir: &Path,
    access: &Arc<Access>,
) -> bool {
    if event_path.components().any(|c| matches!(c, Component::ParentDir)) {
        return false;
    }

    if std::fs::metadata(event_path).is_ok()
        && let Ok(resolved) = std::fs::canonicalize(event_path)
    {
        return resolved.starts_with(canonical_root)
            && access
                .authorize_file_with_paths(&resolved, data_dir, paths, false)
                .is_ok();
    }

    let normalized = normalize_lexical(event_path);
    // If `event_path` itself exists as a symlink whose target cannot be resolved by the OS
    // (e.g. a dangling symlink or one traversing an unsearchable directory), trace the symlink
    // chain hop-by-hop rather than falling back to its lexical parent directory. If `lstat`
    // itself fails with a non-NotFound error (such as `EACCES` or `ENOTDIR`), fail closed.
    match std::fs::symlink_metadata(event_path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return is_symlink_contained_in_root(event_path, canonical_root, paths, data_dir, access);
        },
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => return false,
        Err(_) => {
            // Trailing `/` or `/.` forces `lstat` to follow a leaf symlink, returning `NotFound`
            // for a dangling symlink. Re-check the stripped leaf so escaping dangling symlinks
            // never bypass symlink containment by falling through to `event_path.parent()`.
            if let Some(leaf) = normalized.as_deref()
                && leaf.as_os_str() != event_path.as_os_str()
            {
                match std::fs::symlink_metadata(leaf) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        return is_symlink_contained_in_root(
                            event_path,
                            canonical_root,
                            paths,
                            data_dir,
                            access,
                        );
                    },
                    Err(err) if err.kind() != std::io::ErrorKind::NotFound => return false,
                    _ => {},
                }
            }
        },
        Ok(_) => {},
    }

    // Removed files (or paths with missing intermediate directories) cannot be canonicalized
    // directly; walk upward to the nearest existing ancestor and verify its canonical path.
    let mut cursor = normalized.as_deref().unwrap_or(event_path).parent();
    while let Some(ancestor) = cursor {
        match std::fs::symlink_metadata(ancestor) {
            Ok(_) => {
                if std::fs::metadata(ancestor).is_err() {
                    return false;
                }
                let Ok(resolved_ancestor) = std::fs::canonicalize(ancestor) else {
                    return false;
                };
                return resolved_ancestor.starts_with(canonical_root)
                    && access
                        .authorize_file_with_paths(&resolved_ancestor, data_dir, paths, false)
                        .is_ok();
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                cursor = ancestor.parent();
            },
            Err(_) => return false,
        }
    }

    false
}

fn is_symlink_contained_in_root(
    event_path: &Path,
    canonical_root: &Path,
    paths: &TrustedPaths,
    data_dir: &Path,
    access: &Arc<Access>,
) -> bool {
    let mut current = PathBuf::new();
    let mut pending: VecDeque<OsString> = VecDeque::new();
    for comp in event_path.components() {
        match comp {
            Component::Prefix(p) => current.push(p.as_os_str()),
            Component::RootDir => current.push(comp.as_os_str()),
            Component::CurDir => {},
            Component::ParentDir => return false,
            Component::Normal(seg) => pending.push_back(seg.to_os_string()),
        }
    }
    #[cfg(unix)]
    if has_unix_trailing_dir_probe(event_path) {
        pending.push_back(OsString::from("."));
    }

    let mut symlink_hops = 0usize;
    while let Some(segment) = pending.pop_front() {
        if segment == "." {
            #[cfg(unix)]
            if std::fs::symlink_metadata(current.join(".")).is_err() {
                return false;
            }
            continue;
        }
        if segment == ".." {
            #[cfg(unix)]
            if std::fs::symlink_metadata(current.join("..")).is_err() {
                return false;
            }
            if !current.pop() {
                return false;
            }
            continue;
        }

        let next = current.join(&segment);
        match std::fs::symlink_metadata(&next) {
            Ok(meta) if meta.file_type().is_symlink() => {
                symlink_hops += 1;
                if symlink_hops > MAX_SYMLINK_DEPTH {
                    return false;
                }
                let Ok(link_target) = std::fs::read_link(&next) else {
                    return false;
                };
                if !apply_symlink_target(&mut current, &mut pending, &link_target) {
                    return false;
                }
            },
            Ok(meta) => {
                if !pending.is_empty() && !meta.file_type().is_dir() {
                    return false;
                }
                current = next;
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if pending.iter().any(|seg| seg == "..") {
                    return false;
                }
                let Ok(resolved_ancestor) = std::fs::canonicalize(&current) else {
                    return false;
                };
                let mut full_target = resolved_ancestor.join(&segment);
                for rem in &pending {
                    if rem != "." {
                        full_target.push(rem);
                    }
                }
                return resolved_ancestor.starts_with(canonical_root)
                    && full_target.starts_with(canonical_root)
                    && access
                        .authorize_file_with_paths(&full_target, data_dir, paths, false)
                        .is_ok();
            },
            Err(_) => return false,
        }
    }

    let Ok(resolved) = std::fs::canonicalize(&current) else {
        return false;
    };
    resolved.starts_with(canonical_root)
        && access
            .authorize_file_with_paths(&resolved, data_dir, paths, false)
            .is_ok()
}

/// Outcome of verifying every ancestor directory above a canonical watch path.
pub(crate) enum AncestorCheck {
    /// Every ancestor directory above `path` exists as a real directory (no symlinks).
    AllRealDirs,
    /// An ancestor directory above `path` does not exist (`NotFound`), with no symlinks traversed.
    Missing,
    /// An ancestor component is a symlink, a non-directory, or invalid (`ParentDir` / `ENOTDIR`).
    NotRealDir,
    /// Probing an ancestor directory failed with an unexpected I/O error (e.g. `EACCES`).
    IoError(std::io::Error),
}

/// Walks every component of `path.parent()` top-down using `symlink_metadata` so that
/// replaced ancestor symlinks above `canonical_path` are rejected before touching their targets.
pub(crate) fn verify_canonical_ancestors_are_real_dirs(path: &Path) -> AncestorCheck {
    let Some(parent) = path.parent() else {
        return AncestorCheck::AllRealDirs;
    };
    let mut cursor = PathBuf::new();
    for comp in parent.components() {
        match comp {
            Component::Prefix(prefix) => cursor.push(prefix.as_os_str()),
            Component::RootDir => cursor.push(Component::RootDir.as_os_str()),
            Component::CurDir => {},
            Component::ParentDir => return AncestorCheck::NotRealDir,
            Component::Normal(seg) => {
                cursor.push(seg);
                match std::fs::symlink_metadata(&cursor) {
                    Ok(meta) if meta.file_type().is_dir() => {},
                    Ok(_) => return AncestorCheck::NotRealDir,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        return AncestorCheck::Missing;
                    },
                    Err(err) if err.kind() == std::io::ErrorKind::NotADirectory => {
                        return AncestorCheck::NotRealDir;
                    },
                    Err(err) => return AncestorCheck::IoError(err),
                }
            },
        }
    }
    AncestorCheck::AllRealDirs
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
    if is_contained_in_root(event_path, canonical_root, paths, data_dir, access) {
        return true;
    }

    let is_target_removal_or_rename =
        matches!(event_kind, EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(_)));
    if is_target_removal_or_rename
        && event_path == canonical_path
        && !event_path.components().any(|c| matches!(c, Component::ParentDir))
    {
        let leaf_missing_without_symlinks = match verify_canonical_ancestors_are_real_dirs(canonical_path) {
            AncestorCheck::AllRealDirs => matches!(
                std::fs::symlink_metadata(event_path),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound
            ),
            AncestorCheck::Missing => true,
            AncestorCheck::NotRealDir | AncestorCheck::IoError(_) => false,
        };
        if leaf_missing_without_symlinks {
            return access
                .authorize_file_with_paths(canonical_path, data_dir, paths, false)
                .is_ok();
        }
    }

    false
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

fn normalize_lexical(path: &Path) -> Option<PathBuf> {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::ParentDir => return None,
            Component::CurDir => {},
            other => normalized.push(other.as_os_str()),
        }
    }
    if normalized.as_os_str().is_empty() {
        None
    } else {
        Some(normalized)
    }
}

fn canonicalize_nearest_ancestor(path: &Path) -> Option<PathBuf> {
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return None;
    }

    let mut cursor = path;
    let mut missing_tail = Vec::new();
    loop {
        match std::fs::symlink_metadata(cursor) {
            Ok(_) => {
                let mut resolved = std::fs::canonicalize(cursor).ok()?;
                for part in missing_tail.into_iter().rev() {
                    resolved.push(part);
                }
                return Some(resolved);
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                missing_tail.push(cursor.file_name()?.to_os_string());
                cursor = cursor.parent()?;
            },
            Err(_) => return None,
        }
    }
}

const MAX_SYMLINK_DEPTH: usize = 40;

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

#[cfg(unix)]
fn has_unix_trailing_dir_probe(path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let raw = path.as_os_str().as_bytes();
    raw == b"." || raw.ends_with(b"/.") || (raw.ends_with(b"/") && raw.iter().any(|&b| b != b'/'))
}

/// Applies `link_target` onto the component-by-component symlink walker `(current, pending)`,
/// returning `false` (fail-closed) for ambiguous Windows drive-relative or prefixless root-relative
/// targets instead of dropping `Prefix`/`RootDir` components.
fn apply_symlink_target(current: &mut PathBuf, pending: &mut VecDeque<OsString>, link_target: &Path) -> bool {
    if link_target.is_absolute() {
        current.clear();
        let mut segs: Vec<OsString> = Vec::new();
        for comp in link_target.components() {
            match comp {
                Component::Prefix(p) => current.push(p.as_os_str()),
                Component::RootDir => current.push(comp.as_os_str()),
                Component::CurDir => {},
                Component::ParentDir => segs.push(OsString::from("..")),
                Component::Normal(seg) => segs.push(seg.to_os_string()),
            }
        }
        #[cfg(unix)]
        if has_unix_trailing_dir_probe(link_target) {
            segs.push(OsString::from("."));
        }
        for seg in segs.into_iter().rev() {
            pending.push_front(seg);
        }
        return true;
    }

    let mut has_prefix = false;
    let mut has_root_dir = false;
    let mut segs: Vec<OsString> = Vec::new();
    for comp in link_target.components() {
        match comp {
            Component::Prefix(_) => has_prefix = true,
            Component::RootDir => has_root_dir = true,
            Component::CurDir => {},
            Component::ParentDir => segs.push(OsString::from("..")),
            Component::Normal(seg) => segs.push(seg.to_os_string()),
        }
    }
    #[cfg(unix)]
    if has_unix_trailing_dir_probe(link_target) {
        segs.push(OsString::from("."));
    }

    if has_prefix {
        return false;
    }

    if has_root_dir {
        let Some(Component::Prefix(prefix)) = current.components().next() else {
            return false;
        };
        let mut rebased = PathBuf::from(prefix.as_os_str());
        rebased.push(Component::RootDir.as_os_str());
        *current = rebased;
    }

    for seg in segs.into_iter().rev() {
        pending.push_front(seg);
    }
    true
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
