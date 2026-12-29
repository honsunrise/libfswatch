//! `.gitignore`, `.ignore`, and glob pattern filtering for filesystem events.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use ignore::gitignore::{Gitignore, GitignoreBuilder};
use nsh_core::access::{Access, TrustedPaths};

use crate::error::WatcherError;

#[derive(Clone)]
struct IgnoreFileAuth {
    paths: TrustedPaths,
    data_dir: PathBuf,
    access: Arc<Access>,
}

impl std::fmt::Debug for IgnoreFileAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IgnoreFileAuth")
            .field("data_dir", &self.data_dir)
            .finish_non_exhaustive()
    }
}

/// Compiled path filter supporting `.gitignore`/`.ignore` rules and glob sets.
#[derive(Debug, Clone)]
pub struct WatchFilter {
    root: PathBuf,
    canonical_root: Option<PathBuf>,
    respect_gitignore: bool,
    ignore_globs: Option<GlobSet>,
    include_globs: Option<GlobSet>,
    auth: Option<IgnoreFileAuth>,
}

impl WatchFilter {
    /// Builds a filter with explicit parameters supplied by the caller.
    pub fn new(
        root: PathBuf,
        respect_gitignore: bool,
        ignore_patterns: &[String],
        include_patterns: &[String],
    ) -> Result<Self, WatcherError> {
        let ignore_globs = compile_globset(ignore_patterns)?;
        let include_globs = compile_globset(include_patterns)?;
        let canonical_root = std::fs::canonicalize(&root).ok();
        Ok(Self {
            root,
            canonical_root,
            respect_gitignore,
            ignore_globs,
            include_globs,
            auth: None,
        })
    }

    /// Attaches NSH filesystem read authorization context so `.gitignore`/`.ignore` files
    /// outside granted read roots (for example sibling files in a single-file watch) are not loaded.
    #[must_use]
    pub fn with_access(mut self, paths: TrustedPaths, data_dir: PathBuf, access: Arc<Access>) -> Self {
        self.auth = Some(IgnoreFileAuth {
            paths,
            data_dir,
            access,
        });
        self
    }

    /// Returns `true` if `path` passes all filter rules and should emit an event.
    pub fn should_emit(&self, path: &Path) -> bool {
        self.should_emit_with_hint(path, None)
    }

    /// Returns `true` if `path` passes all filter rules, using `is_dir_hint` when the
    /// filesystem backend explicitly reported whether the affected entry is a file or directory.
    pub fn should_emit_with_hint(&self, path: &Path, is_dir_hint: Option<bool>) -> bool {
        let rel = path.strip_prefix(&self.root).unwrap_or(path);
        if rel.as_os_str().is_empty() {
            let root_name = self
                .root
                .file_name()
                .map(Path::new)
                .unwrap_or(self.root.as_path());
            if let Some(ignore_globs) = &self.ignore_globs
                && matches_globset(ignore_globs, root_name)
            {
                return false;
            }
            if let Some(include_globs) = &self.include_globs {
                return matches_globset(include_globs, root_name);
            }
            return true;
        }

        // Ignore `.git` internal metadata files when respecting gitignore conventions.
        if self.respect_gitignore
            && rel
                .components()
                .any(|c| c.as_os_str() == std::ffi::OsStr::new(".git"))
        {
            return false;
        }

        if let Some(ignore_globs) = &self.ignore_globs
            && matches_globset(ignore_globs, rel)
        {
            return false;
        }

        if self.respect_gitignore
            && is_ignored_by_ignore_files(
                &self.root,
                self.canonical_root.as_deref(),
                path,
                is_dir_hint,
                self.auth.as_ref(),
            )
        {
            return false;
        }

        if let Some(include_globs) = &self.include_globs {
            return matches_globset(include_globs, rel);
        }

        true
    }

    /// Returns `true` if whether `path` is treated as a file vs directory changes the ignore outcome
    /// (for example a trailing-slash directory rule such as `build/`).
    pub fn is_dir_rule_sensitive(&self, path: &Path) -> bool {
        if !self.respect_gitignore {
            return false;
        }
        let rel = path.strip_prefix(&self.root).unwrap_or(path);
        if rel.as_os_str().is_empty() {
            return false;
        }
        self.should_emit_with_hint(path, Some(false)) != self.should_emit_with_hint(path, Some(true))
    }
}

fn compile_globset(patterns: &[String]) -> Result<Option<GlobSet>, WatcherError> {
    if patterns.is_empty() {
        return Ok(None);
    }
    let mut builder = GlobSetBuilder::new();
    for pattern in patterns {
        if pattern.is_empty() || pattern.chars().all(char::is_whitespace) {
            return Err(WatcherError::InvalidInput("glob pattern must not be empty".to_owned()));
        }
        let glob = GlobBuilder::new(pattern)
            .literal_separator(false)
            .build()
            .map_err(|err| WatcherError::InvalidInput(format!("invalid glob pattern `{pattern}`: {err}")))?;
        builder.add(glob);
    }
    let set = builder
        .build()
        .map_err(|err| WatcherError::InvalidInput(format!("failed to compile glob set: {err}")))?;
    Ok(Some(set))
}

fn matches_globset(set: &GlobSet, rel: &Path) -> bool {
    if set.is_match(rel) {
        return true;
    }
    if let Some(name) = rel.file_name()
        && set.is_match(name)
    {
        return true;
    }
    false
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LayerMatch {
    None,
    Ignore,
    Whitelist,
}

fn load_ignore_matcher(dir: &Path, filename: &str, auth: Option<&IgnoreFileAuth>) -> Option<Gitignore> {
    let ignore_file = dir.join(filename);
    // Match Git semantics and prevent symlink escapes: never load symlink ignore files.
    let Ok(meta) = std::fs::symlink_metadata(&ignore_file) else {
        return None;
    };
    if !meta.file_type().is_file() {
        return None;
    }
    if let Some(auth) = auth
        && auth
            .access
            .authorize_file_with_paths(&ignore_file, &auth.data_dir, &auth.paths, false)
            .is_err()
    {
        return None;
    }
    let mut builder = GitignoreBuilder::new(dir);
    // `GitignoreBuilder::add` keeps all valid globs even when some lines return parse errors.
    let _ = builder.add(&ignore_file);
    match builder.build() {
        Ok(matcher) if !matcher.is_empty() => Some(matcher),
        _ => None,
    }
}

fn evaluate_layer(matchers: &[Gitignore], target: &Path, is_dir: bool) -> LayerMatch {
    for matcher in matchers.iter().rev() {
        match matcher.matched(target, is_dir) {
            ignore::Match::Ignore(_) => return LayerMatch::Ignore,
            ignore::Match::Whitelist(_) => return LayerMatch::Whitelist,
            ignore::Match::None => {},
        }
    }
    LayerMatch::None
}

fn is_ignored_by_layers(
    ignore_matchers: &[Gitignore],
    gitignore_matchers: &[Gitignore],
    target: &Path,
    is_dir: bool,
) -> bool {
    match evaluate_layer(ignore_matchers, target, is_dir) {
        LayerMatch::Ignore => true,
        LayerMatch::Whitelist => false,
        LayerMatch::None => matches!(evaluate_layer(gitignore_matchers, target, is_dir), LayerMatch::Ignore),
    }
}

fn is_ignored_by_ignore_files(
    root: &Path,
    canonical_root: Option<&Path>,
    target: &Path,
    is_dir_hint: Option<bool>,
    auth: Option<&IgnoreFileAuth>,
) -> bool {
    let Ok(rel) = target.strip_prefix(root) else {
        return false;
    };
    let mut normal_segments = Vec::new();
    for comp in rel.components() {
        match comp {
            std::path::Component::CurDir => {},
            std::path::Component::Normal(seg) => normal_segments.push(seg),
            std::path::Component::ParentDir
            | std::path::Component::RootDir
            | std::path::Component::Prefix(_) => return false,
        }
    }
    if normal_segments.is_empty() {
        return false;
    }

    let clean_root: PathBuf = root.components().collect();
    let mut dirs = Vec::with_capacity(normal_segments.len());
    let mut cursor = clean_root.clone();
    dirs.push(cursor.clone());
    for seg in &normal_segments[..normal_segments.len() - 1] {
        cursor.push(seg);
        dirs.push(cursor.clone());
    }
    cursor.push(normal_segments[normal_segments.len() - 1]);
    let clean_target = cursor;

    let mut ignore_matchers = Vec::new();
    let mut gitignore_matchers = Vec::new();
    let mut ancestors_real = true;
    let mut ancestor_missing = false;
    for dir in &dirs {
        // Once an ancestor directory is ignored, nothing inside it can be re-included
        // by nested ignore files.
        if dir != &clean_root && is_ignored_by_layers(&ignore_matchers, &gitignore_matchers, dir, true) {
            return true;
        }
        if ancestors_real {
            if dir == &clean_root
                && let Some(expected) = canonical_root
            {
                let parent_ok = match clean_root.parent() {
                    None => true,
                    Some(p) if p.as_os_str().is_empty() => {
                        clean_root.file_name().is_none()
                            || expected
                                .parent()
                                .is_some_and(|exp_p| std::fs::canonicalize(".").is_ok_and(|c| c == exp_p))
                    },
                    Some(p) => expected
                        .parent()
                        .is_some_and(|exp_p| std::fs::canonicalize(p).is_ok_and(|c| c == exp_p)),
                };
                if !parent_ok {
                    ancestors_real = false;
                    continue;
                }
            }
            match std::fs::symlink_metadata(dir) {
                Ok(meta) if meta.file_type().is_dir() => {
                    if dir == &clean_root
                        && let Some(expected) = canonical_root
                        && !std::fs::canonicalize(&clean_root).is_ok_and(|c| c == expected)
                    {
                        ancestors_real = false;
                        continue;
                    }
                    if let Some(matcher) = load_ignore_matcher(dir, ".ignore", auth) {
                        ignore_matchers.push(matcher);
                    }
                    if let Some(matcher) = load_ignore_matcher(dir, ".gitignore", auth) {
                        gitignore_matchers.push(matcher);
                    }
                },
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    ancestors_real = false;
                    ancestor_missing = true;
                },
                _ => {
                    ancestors_real = false;
                },
            }
        }
    }

    let (is_dir, target_missing) = match is_dir_hint {
        Some(hint) => (hint, false),
        None if ancestors_real => match std::fs::symlink_metadata(&clean_target) {
            Ok(meta) => (meta.file_type().is_dir(), false),
            Err(err) => (false, err.kind() == std::io::ErrorKind::NotFound),
        },
        None => (false, ancestor_missing),
    };
    if is_ignored_by_layers(&ignore_matchers, &gitignore_matchers, &clean_target, is_dir) {
        return true;
    }

    // Only fall back to directory matching for removed paths whose entry type is unknown.
    // Known regular files (`is_dir_hint == Some(false)`) and existing symlinks must not match
    // directory-only rules.
    if is_dir_hint.is_none()
        && !is_dir
        && target_missing
        && is_ignored_by_layers(&ignore_matchers, &gitignore_matchers, &clean_target, true)
    {
        return true;
    }

    false
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn ignore_files_do_not_traverse_intermediate_symlink_directories() {
        let tmp = tempfile::tempdir().expect("tempdir filter");
        let root = std::fs::canonicalize(tmp.path()).expect("canon root");
        let outside_tmp = tempfile::tempdir().expect("tempdir outside");
        let outside = std::fs::canonicalize(outside_tmp.path()).expect("canon outside");

        // 1. In-root symlink `root/sub -> root/other` must not load `root/other/.gitignore` (`!build/\n`).
        std::fs::write(root.join(".gitignore"), "build/\n*.log\n").expect("write root .gitignore");
        let other = root.join("other");
        std::fs::create_dir(&other).expect("mkdir other");
        std::fs::write(other.join(".gitignore"), "!build/\n").expect("write other .gitignore");
        std::fs::create_dir(other.join("build")).expect("mkdir other/build");
        let sub = root.join("sub");
        std::os::unix::fs::symlink(&other, &sub).expect("symlink sub -> other");

        let filter = WatchFilter::new(root.clone(), true, &[], &[]).expect("filter");
        let sub_build = sub.join("build");
        assert!(
            filter.is_dir_rule_sensitive(&sub_build),
            "symlink intermediate must not load !build/ and clear dir-rule sensitivity"
        );
        assert!(
            !filter.should_emit_with_hint(&sub_build, Some(true)),
            "Create/Remove(Folder) on root/sub/build must remain filtered out"
        );

        // 2. Escaping symlink `root/escape -> /outside/secret_dir` must not load outside `.gitignore`
        //    or probe `/outside/secret_dir/secret.txt`.
        let secret_dir = outside.join("secret_dir");
        std::fs::create_dir(&secret_dir).expect("mkdir secret_dir");
        std::fs::write(secret_dir.join(".gitignore"), "secret.txt\n").expect("write outside .gitignore");
        let escape = root.join("escape");
        std::os::unix::fs::symlink(&secret_dir, &escape).expect("symlink escape -> secret_dir");
        let escape_secret = escape.join("secret.txt");

        let emit_when_absent = filter.should_emit(&escape_secret);
        assert!(emit_when_absent, "escaping symlink must not load outside .gitignore");
        std::fs::write(secret_dir.join("secret.txt"), b"top-secret").expect("write outside secret.txt");
        let emit_when_file = filter.should_emit(&escape_secret);
        std::fs::remove_file(secret_dir.join("secret.txt")).expect("rm outside secret.txt");
        std::fs::create_dir(secret_dir.join("secret.txt")).expect("mkdir outside secret.txt");
        let emit_when_dir = filter.should_emit(&escape_secret);
        assert_eq!(emit_when_absent, emit_when_file);
        assert_eq!(emit_when_absent, emit_when_dir);

        // 3. Controls: real nested `root/real_sub/.gitignore` (`!important.log`) applies,
        //    and deleted subtree `root/deleted_sub/build` stays ignored under `build/\n`.
        let real_sub = root.join("real_sub");
        std::fs::create_dir(&real_sub).expect("mkdir real_sub");
        std::fs::write(real_sub.join(".gitignore"), "!important.log\n").expect("write real_sub .gitignore");
        let important_log = real_sub.join("important.log");
        std::fs::write(&important_log, b"keep").expect("write important.log");
        assert!(
            filter.should_emit(&important_log),
            "real nested .gitignore whitelist must apply"
        );
        assert!(
            !filter.should_emit(&root.join("deleted_sub").join("build")),
            "deleted subtree matching root build/ rule must stay ignored"
        );
    }

    #[test]
    fn ignore_files_do_not_traverse_replaced_ancestor_symlink_above_root() {
        let base_tmp = tempfile::tempdir().expect("tempdir filter ancestor");
        let base = std::fs::canonicalize(base_tmp.path()).expect("canon base");
        let parent = base.join("parent");
        let parent_moved = base.join("parent_moved");
        let watched = parent.join("watched");
        let watched_foo = watched.join("foo");
        let watched_sub = watched.join("sub");
        std::fs::create_dir_all(&watched_sub).expect("mkdir parent/watched/sub");
        std::fs::write(watched.join(".gitignore"), "foo/\n").expect("write watched .gitignore");
        std::fs::write(watched_sub.join(".gitignore"), "!keep.log\n").expect("write sub .gitignore");
        std::fs::write(&watched_foo, b"plain").expect("write watched/foo");
        let keep_log = watched_sub.join("keep.log");
        std::fs::write(&keep_log, b"keep").expect("write sub/keep.log");

        let mut caps = nsh_engine::Capabilities::default();
        caps.fs.read.push(watched.to_string_lossy().into_owned());
        let access = Arc::new(Access {
            declared: caps,
            granted: None,
        });
        let filter = WatchFilter::new(watched.clone(), true, &[], &[])
            .expect("filter")
            .with_access(TrustedPaths::default(), PathBuf::new(), access);

        // Control: unchanged canonical `parent/watched` sees `foo/` sensitivity and nested `.gitignore`.
        assert!(filter.is_dir_rule_sensitive(&watched_foo));
        assert!(filter.should_emit(&keep_log));

        // Reset watched `.gitignore` to empty and construct a fresh filter before replacing `parent`.
        std::fs::write(watched.join(".gitignore"), "").expect("clear watched .gitignore");
        let mut caps2 = nsh_engine::Capabilities::default();
        caps2.fs.read.push(watched.to_string_lossy().into_owned());
        let access2 = Arc::new(Access {
            declared: caps2,
            granted: None,
        });
        let filter_replaced = WatchFilter::new(watched.clone(), true, &[], &[])
            .expect("filter2")
            .with_access(TrustedPaths::default(), PathBuf::new(), access2);

        let outside = base.join("outside");
        let outside_watched = outside.join("watched");
        let outside_foo = outside_watched.join("foo");
        std::fs::create_dir_all(&outside_watched).expect("mkdir outside/watched");

        std::fs::rename(&parent, &parent_moved).expect("rename parent -> parent_moved");
        std::os::unix::fs::symlink(&outside, &parent).expect("symlink parent -> outside");

        let mut observed = Vec::new();
        for gitignore_content in [Some("foo/\n"), Some("foo\n"), None] {
            let outside_gi = outside_watched.join(".gitignore");
            match gitignore_content {
                Some(content) => std::fs::write(&outside_gi, content).expect("write outside .gitignore"),
                None => {
                    let _ = std::fs::remove_file(&outside_gi);
                },
            }
            for target_state in ["file", "dir", "absent"] {
                let _ = std::fs::remove_file(&outside_foo);
                let _ = std::fs::remove_dir_all(&outside_foo);
                match target_state {
                    "file" => std::fs::write(&outside_foo, b"secret").expect("write outside foo"),
                    "dir" => std::fs::create_dir(&outside_foo).expect("mkdir outside foo"),
                    _ => {},
                }
                observed.push((
                    filter_replaced.should_emit(&watched_foo),
                    filter_replaced.is_dir_rule_sensitive(&watched_foo),
                ));
            }
        }
        assert!(
            observed.iter().all(|pair| *pair == (true, false)),
            "replaced ancestor symlink must produce uniform filter output regardless of outside state: {observed:?}"
        );
    }

    #[test]
    fn ignore_files_reject_parent_dir_traversal_in_target_while_preserving_dotdot_filenames() {
        let base_tmp = tempfile::tempdir().expect("tempdir parent_dir");
        let base = std::fs::canonicalize(base_tmp.path()).expect("canon base");
        let root = base.join("root");
        let outside = base.join("outside");
        std::fs::create_dir(&root).expect("mkdir root");
        std::fs::create_dir(&outside).expect("mkdir outside");
        std::fs::write(root.join(".gitignore"), "secret/\nfoo..bar\n").expect("write root .gitignore");
        std::fs::write(outside.join(".gitignore"), "other.txt\n").expect("write outside .gitignore");

        let mut caps = nsh_engine::Capabilities::default();
        caps.fs.read.push(root.to_string_lossy().into_owned());
        let access = Arc::new(Access {
            declared: caps,
            granted: None,
        });
        let unauth_filter = WatchFilter::new(root.clone(), true, &[], &[]).expect("unauth filter");
        let auth_filter = WatchFilter::new(root.clone(), true, &[], &[])
            .expect("auth filter")
            .with_access(TrustedPaths::default(), PathBuf::new(), access);

        let escaped_secret = root.join("..").join("outside").join("secret");
        let escaped_other = root.join("..").join("outside").join("other.txt");
        let outside_secret = outside.join("secret");

        let mut unauth_results = Vec::new();
        let mut auth_results = Vec::new();
        for state in ["file", "dir", "absent"] {
            let _ = std::fs::remove_file(&outside_secret);
            let _ = std::fs::remove_dir_all(&outside_secret);
            match state {
                "file" => std::fs::write(&outside_secret, b"x").expect("write outside/secret"),
                "dir" => std::fs::create_dir(&outside_secret).expect("mkdir outside/secret"),
                _ => {},
            }
            unauth_results.push((
                unauth_filter.should_emit(&escaped_secret),
                unauth_filter.is_dir_rule_sensitive(&escaped_secret),
                unauth_filter.should_emit(&escaped_other),
            ));
            auth_results.push((
                auth_filter.should_emit(&escaped_secret),
                auth_filter.is_dir_rule_sensitive(&escaped_secret),
                auth_filter.should_emit(&escaped_other),
            ));
        }

        assert!(
            unauth_results.iter().all(|r| *r == (true, false, true)),
            "unauth filter must reject ParentDir traversal without probing outside: {unauth_results:?}"
        );
        assert!(
            auth_results.iter().all(|r| *r == (true, false, true)),
            "auth filter must reject ParentDir traversal without probing outside: {auth_results:?}"
        );

        // Control: ordinary filename containing `..` (`root/foo..bar`) is NOT a `ParentDir`
        // component and remains matched by `root/.gitignore`.
        let dotdot_file = root.join("foo..bar");
        std::fs::write(&dotdot_file, b"ignored").expect("write foo..bar");
        assert!(
            !unauth_filter.should_emit(&dotdot_file),
            "ordinary filename foo..bar must still match root .gitignore"
        );
        assert!(
            !auth_filter.should_emit(&dotdot_file),
            "ordinary filename foo..bar must still match root .gitignore with auth"
        );
    }

    #[test]
    fn ignore_files_normalize_curdir_and_trailing_slash_without_following_symlinks() {
        let base_tmp = tempfile::tempdir().expect("tempdir curdir");
        let base = std::fs::canonicalize(base_tmp.path()).expect("canon base");
        let root = base.join("root");
        let outside = base.join("outside");
        let secret_dir = outside.join("secret_dir");
        std::fs::create_dir(&root).expect("mkdir root");
        std::fs::create_dir_all(&secret_dir).expect("mkdir outside/secret_dir");

        std::fs::write(root.join(".gitignore"), "build/\nlink_dir/\n*.log\n").expect("write root .gitignore");
        let other = root.join("other");
        std::fs::create_dir_all(other.join("build")).expect("mkdir other/build");
        std::fs::write(other.join(".gitignore"), "!build/\n").expect("write other .gitignore");
        let sub = root.join("sub");
        std::os::unix::fs::symlink(&other, &sub).expect("symlink sub -> other");

        let escape = root.join("escape");
        std::os::unix::fs::symlink(&secret_dir, &escape).expect("symlink escape -> secret_dir");

        let mut caps = nsh_engine::Capabilities::default();
        caps.fs.read.push(root.to_string_lossy().into_owned());
        let access = Arc::new(Access {
            declared: caps,
            granted: None,
        });
        let unauth_filter = WatchFilter::new(root.clone(), true, &[], &[]).expect("unauth filter");
        let auth_filter = WatchFilter::new(root.clone(), true, &[], &[])
            .expect("auth filter")
            .with_access(TrustedPaths::default(), PathBuf::new(), access);

        // 1. `root/sub/./build` (`sub -> other` with `other/.gitignore = "!build/\n"`) never loads `other/.gitignore`.
        let sub_dot_build = PathBuf::from(format!("{}/sub/./build", root.display()));
        for filter in [&unauth_filter, &auth_filter] {
            assert!(
                filter.is_dir_rule_sensitive(&sub_dot_build),
                "sub/./build must not load other/.gitignore !build/ rule"
            );
            assert!(
                !filter.should_emit_with_hint(&sub_dot_build, Some(true)),
                "sub/./build directory hint must remain ignored"
            );
        }

        // 2. `root/escape/./secret.txt` produces identical results across external file/dir/absent + `.gitignore`.
        let escape_dot_secret = PathBuf::from(format!("{}/escape/./secret.txt", root.display()));
        let outside_secret = secret_dir.join("secret.txt");
        let mut observed = Vec::new();
        for gi in [Some("secret.txt\n"), Some("secret.txt/\n"), None] {
            let gi_path = secret_dir.join(".gitignore");
            match gi {
                Some(content) => std::fs::write(&gi_path, content).expect("write outside .gitignore"),
                None => {
                    let _ = std::fs::remove_file(&gi_path);
                },
            }
            for state in ["file", "dir", "absent"] {
                let _ = std::fs::remove_file(&outside_secret);
                let _ = std::fs::remove_dir_all(&outside_secret);
                match state {
                    "file" => std::fs::write(&outside_secret, b"x").expect("write secret"),
                    "dir" => std::fs::create_dir(&outside_secret).expect("mkdir secret"),
                    _ => {},
                }
                observed.push((
                    unauth_filter.should_emit(&escape_dot_secret),
                    auth_filter.should_emit(&escape_dot_secret),
                ));
            }
        }
        assert!(
            observed.iter().all(|pair| *pair == (true, true)),
            "escape/./secret.txt must not follow symlink or depend on outside state: {observed:?}"
        );

        // 3. `root/link_dir/` and `root/link_dir/.` (`link_dir` is symlink, `root/.gitignore = "link_dir/\n"`)
        //    do not follow symlink.
        let link_dir = root.join("link_dir");
        let sub_trailing_slash = PathBuf::from(format!("{}/link_dir/", root.display()));
        let sub_trailing_dot = PathBuf::from(format!("{}/link_dir/.", root.display()));
        let outside_sub_target = outside.join("sub_target");
        std::os::unix::fs::symlink(&outside_sub_target, &link_dir)
            .expect("symlink link_dir -> outside_sub_target");

        let mut trailing_results = Vec::new();
        for state in ["dir", "file", "absent"] {
            let _ = std::fs::remove_file(&outside_sub_target);
            let _ = std::fs::remove_dir_all(&outside_sub_target);
            match state {
                "dir" => std::fs::create_dir(&outside_sub_target).expect("mkdir target"),
                "file" => std::fs::write(&outside_sub_target, b"f").expect("write target"),
                _ => {},
            }
            trailing_results.push((
                unauth_filter.should_emit(&sub_trailing_slash),
                unauth_filter.should_emit(&sub_trailing_dot),
                auth_filter.should_emit(&sub_trailing_slash),
                auth_filter.should_emit(&sub_trailing_dot),
            ));
        }
        assert!(
            trailing_results.iter().all(|r| *r == (true, true, true, true)),
            "symlink root/sub/ and root/sub/. must not match dir-only sub/ rule or probe outside target: {trailing_results:?}"
        );

        // 4. Control: real dir `root/real_sub/./important.log` matches `root/real_sub/important.log`.
        let real_sub = root.join("real_sub");
        std::fs::create_dir(&real_sub).expect("mkdir real_sub");
        std::fs::write(real_sub.join(".gitignore"), "!important.log\n").expect("write real_sub .gitignore");
        let real_log = real_sub.join("important.log");
        std::fs::write(&real_log, b"keep").expect("write important.log");
        let real_dot_log = PathBuf::from(format!("{}/real_sub/./important.log", root.display()));
        assert_eq!(unauth_filter.should_emit(&real_dot_log), unauth_filter.should_emit(&real_log));
        assert!(unauth_filter.should_emit(&real_dot_log));
    }
}
