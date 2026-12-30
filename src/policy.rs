//! Pure-Rust watch target resolution, symlink containment checks, and read-authorization policy hooks.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};

use notify::event::{EventKind, ModifyKind};

use crate::error::WatcherError;

/// Maximum number of symlink hops followed while verifying containment.
pub const MAX_SYMLINK_DEPTH: usize = 40;

/// Policy hook deciding whether a canonical filesystem path or ignore file may be read.
pub trait PathPolicy: Send + Sync {
    /// Returns `true` if `path` is authorized for read access.
    fn allows_read(&self, path: &Path) -> bool;
}

/// Default pure-Rust policy permitting all paths contained within the watched root.
#[derive(Debug, Default, Clone, Copy)]
pub struct AllowAllPolicy;

impl PathPolicy for AllowAllPolicy {
    fn allows_read(&self, _path: &Path) -> bool {
        true
    }
}

/// Pure-Rust policy restricting read access to one or more canonicalized root directories or files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllowedRootsPolicy {
    roots: Vec<PathBuf>,
}

impl AllowedRootsPolicy {
    /// Creates a policy allowing read access only to paths starting with any entry in `roots`.
    pub fn new(roots: Vec<PathBuf>) -> Self {
        Self { roots }
    }

    /// Returns the allowed root prefixes configured on this policy.
    pub fn roots(&self) -> &[PathBuf] {
        &self.roots
    }
}

impl PathPolicy for AllowedRootsPolicy {
    fn allows_read(&self, path: &Path) -> bool {
        self.roots.iter().any(|root| path.starts_with(root))
    }
}

/// Canonicalized watch target paired with its containment root boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchTarget {
    /// Original input path string.
    pub requested: String,
    /// Lexical absolute path preserving symlink components.
    pub lexical_path: PathBuf,
    /// Absolute path recorded with canonical ancestors before following a trailing symlink.
    pub expanded_path: PathBuf,
    /// Canonical filesystem path passed to `notify`.
    pub canonical_path: PathBuf,
    /// Canonical directory root for containment checks on emitted event paths.
    pub canonical_root: PathBuf,
}

impl WatchTarget {
    /// Resolves and canonicalizes a local filesystem path into a [`WatchTarget`].
    pub fn resolve(path: impl AsRef<Path>) -> Result<Self, WatcherError> {
        let raw_path = path.as_ref();
        let requested = raw_path.to_string_lossy().into_owned();
        if requested.trim().is_empty() {
            return Err(WatcherError::InvalidInput("watch path must not be empty".to_owned()));
        }

        let absolute = if raw_path.is_absolute() {
            raw_path.to_path_buf()
        } else {
            std::env::current_dir()?.join(raw_path)
        };

        let metadata = std::fs::metadata(&absolute).map_err(|err| {
            if err.kind() == std::io::ErrorKind::NotFound {
                WatcherError::NotFound {
                    message: format!("watch path `{requested}` does not exist"),
                    path: requested.clone(),
                }
            } else {
                WatcherError::from(err)
            }
        })?;

        let canonical_path = std::fs::canonicalize(&absolute).map_err(|err| {
            if err.kind() == std::io::ErrorKind::NotFound {
                WatcherError::NotFound {
                    message: format!("watch path `{requested}` does not exist"),
                    path: requested.clone(),
                }
            } else {
                WatcherError::from(err)
            }
        })?;

        let lexical_path = normalize_lexical(&absolute).unwrap_or_else(|| canonical_path.clone());
        let expanded_path = if let (Some(parent), Some(name)) = (absolute.parent(), absolute.file_name())
            && !absolute.components().any(|c| matches!(c, Component::ParentDir))
            && let Some(canon_parent) = canonicalize_nearest_ancestor(parent)
        {
            canon_parent.join(name)
        } else {
            canonical_path.clone()
        };

        let canonical_root = if metadata.is_dir() || canonical_path.is_dir() {
            canonical_path.clone()
        } else {
            canonical_path
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_else(|| canonical_path.clone())
        };

        Ok(Self {
            requested,
            lexical_path,
            expanded_path,
            canonical_path,
            canonical_root,
        })
    }
}

/// Checks whether `event_path` stays within `canonical_root` without escaping via symlink
/// or parent traversal (`..`), permitting all in-root paths.
pub fn is_path_contained_in_root(event_path: &Path, canonical_root: &Path) -> bool {
    is_contained_in_root_with_policy(event_path, canonical_root, &AllowAllPolicy)
}

/// Checks whether an event path stays within `canonical_root` without escaping via symlink
/// or parent traversal (`..`) and satisfies `policy`.
pub fn is_contained_in_root_with_policy(
    event_path: &Path,
    canonical_root: &Path,
    policy: &dyn PathPolicy,
) -> bool {
    if event_path.components().any(|c| matches!(c, Component::ParentDir)) {
        return false;
    }

    if std::fs::metadata(event_path).is_ok()
        && let Ok(resolved) = std::fs::canonicalize(event_path)
    {
        return resolved.starts_with(canonical_root) && policy.allows_read(&resolved);
    }

    let normalized = normalize_lexical(event_path);
    // If `event_path` itself exists as a symlink whose target cannot be resolved by the OS
    // (e.g. a dangling symlink or one traversing an unsearchable directory), trace the symlink
    // chain hop-by-hop rather than falling back to its lexical parent directory. If `lstat`
    // itself fails with a non-NotFound error (such as `EACCES` or `ENOTDIR`), fail closed.
    match std::fs::symlink_metadata(event_path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return is_symlink_contained_in_root(event_path, canonical_root, policy);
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
                        return is_symlink_contained_in_root(event_path, canonical_root, policy);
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
                    && policy.allows_read(&resolved_ancestor);
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                cursor = ancestor.parent();
            },
            Err(_) => return false,
        }
    }

    false
}

fn is_symlink_contained_in_root(event_path: &Path, canonical_root: &Path, policy: &dyn PathPolicy) -> bool {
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
                    && policy.allows_read(&full_target);
            },
            Err(_) => return false,
        }
    }

    let Ok(resolved) = std::fs::canonicalize(&current) else {
        return false;
    };
    resolved.starts_with(canonical_root) && policy.allows_read(&resolved)
}

/// Outcome of verifying every ancestor directory above a canonical watch path.
pub enum AncestorCheck {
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
pub fn verify_canonical_ancestors_are_real_dirs(path: &Path) -> AncestorCheck {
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
/// events are allowed if the path no longer exists and remains authorized by `policy`.
pub fn is_event_path_contained_with_policy(
    event_path: &Path,
    event_kind: EventKind,
    canonical_path: &Path,
    canonical_root: &Path,
    policy: &dyn PathPolicy,
) -> bool {
    if is_contained_in_root_with_policy(event_path, canonical_root, policy) {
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
            return policy.allows_read(canonical_path);
        }
    }

    false
}

/// Normalizes `.` segments lexically without dereferencing any symlinks, rejecting `..` components.
pub fn normalize_lexical(path: &Path) -> Option<PathBuf> {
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

/// Canonicalizes the nearest existing ancestor of `path` and appends any missing trailing segments.
pub fn canonicalize_nearest_ancestor(path: &Path) -> Option<PathBuf> {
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

/// Returns `true` if `path` ends with a Unix directory-probing suffix (`.` or `/.` or `/`).
#[cfg(unix)]
pub fn has_unix_trailing_dir_probe(path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let raw = path.as_os_str().as_bytes();
    raw == b"." || raw.ends_with(b"/.") || (raw.ends_with(b"/") && raw.iter().any(|&b| b != b'/'))
}

/// Applies `link_target` onto the component-by-component symlink walker `(current, pending)`,
/// returning `false` (fail-closed) for ambiguous Windows drive-relative or prefixless root-relative
/// targets instead of dropping `Prefix`/`RootDir` components.
pub fn apply_symlink_target(
    current: &mut PathBuf,
    pending: &mut VecDeque<OsString>,
    link_target: &Path,
) -> bool {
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
