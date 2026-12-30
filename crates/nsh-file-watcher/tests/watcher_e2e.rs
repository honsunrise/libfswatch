//! Real integration and E2E tests for `nsh-file-watcher` (zero mocks).

use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use nsh_core::access::{Access, Capabilities, TrustedPaths};
use nsh_core::element::{Quotas, System, codes, declarations};
use nsh_core::prelude::*;
use nsh_engine::EngineConfig;
#[cfg(unix)]
use nsh_file_watcher::encode_native_path_bytes;
use nsh_file_watcher::{
    EventCoalescer, FileEvent, FileWatcher, ResolvedWatchOptions, WatchEngine, WatchEventKind, WatchFilter,
    WatchOptions, WatchStream, WatcherError, authorize_watch_path, is_contained_in_root,
};
use nsh_testing::{Headless, windowed_root};
use tokio::sync::mpsc;

fn make_system(read_roots: Vec<String>, data_dir: Option<std::path::PathBuf>) -> System {
    let mut caps = Capabilities::default();
    caps.fs.read = read_roots;
    System::new(
        Arc::new(Access {
            declared: caps,
            granted: None,
        }),
        data_dir,
        TrustedPaths::default(),
        Quotas::default(),
    )
}

fn collect_events_until(
    rx: &mut mpsc::UnboundedReceiver<Vec<FileEvent>>,
    timeout: Duration,
    mut pred: impl FnMut(&[FileEvent]) -> bool,
) -> Vec<FileEvent> {
    let deadline = Instant::now() + timeout;
    let mut all = Vec::new();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio current_thread runtime");

    while Instant::now() < deadline {
        if pred(&all) {
            break;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        let step = remaining.min(Duration::from_millis(50));
        let received = rt.block_on(async { tokio::time::timeout(step, rx.recv()).await });
        match received {
            Ok(Some(batch)) => all.extend(batch),
            Ok(None) => break,
            Err(_) => {},
        }
    }
    all
}

fn drain_quiet(rx: &mut mpsc::UnboundedReceiver<Vec<FileEvent>>, quiet: Duration) -> Vec<FileEvent> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio current_thread runtime");
    let mut all = Vec::new();
    let deadline = Instant::now() + quiet;
    while Instant::now() < deadline {
        let step = deadline.saturating_duration_since(Instant::now());
        match rt.block_on(async { tokio::time::timeout(step, rx.recv()).await }) {
            Ok(Some(batch)) => all.extend(batch),
            Ok(None) | Err(_) => break,
        }
    }
    all
}

fn has_event_for(events: &[FileEvent], kind: WatchEventKind, file: &Path) -> bool {
    let canon = std::fs::canonicalize(file).unwrap_or_else(|_| file.to_path_buf());
    events.iter().any(|ev| {
        ev.kind == kind
            && ev.paths.iter().any(|p| {
                let ep = Path::new(p);
                ep == file || ep == canon || ep.file_name() == file.file_name()
            })
    })
}

#[test]
fn real_filesystem_create_modify_rename_delete_events() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canonicalize tempdir");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);

    let target = authorize_watch_path(&root_str, &sys).expect("authorize root");
    let options = ResolvedWatchOptions::from_options(Some(WatchOptions {
        recursive: Some(true),
        debounce_ms: Some(40),
        respect_gitignore: Some(false),
        ignore_patterns: None,
        include_patterns: None,
    }));

    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut engine =
        WatchEngine::start(target, options, sys.paths.clone(), Path::new("").to_path_buf(), sys.access, tx)
            .expect("start WatchEngine");

    let file_a = root.join("alpha.txt");
    let file_b = root.join("beta.txt");

    // 1. Create
    std::fs::write(&file_a, b"hello").expect("write alpha");
    let created = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &file_a)
    });
    assert!(
        has_event_for(&created, WatchEventKind::Created, &file_a),
        "expected Created event for alpha.txt, got: {created:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(100));

    // 2. Modify
    std::fs::write(&file_a, b"hello world updated").expect("modify alpha");
    let modified = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Modified, &file_a)
    });
    assert!(
        has_event_for(&modified, WatchEventKind::Modified, &file_a),
        "expected Modified event for alpha.txt, got: {modified:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(100));

    // 3. Rename
    std::fs::rename(&file_a, &file_b).expect("rename alpha to beta");
    let renamed = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Renamed, &file_a)
            || has_event_for(evs, WatchEventKind::Renamed, &file_b)
    });
    assert!(
        has_event_for(&renamed, WatchEventKind::Renamed, &file_a)
            || has_event_for(&renamed, WatchEventKind::Renamed, &file_b),
        "expected Renamed event for alpha->beta, got: {renamed:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(100));

    // 4. Delete
    std::fs::remove_file(&file_b).expect("remove beta");
    let removed = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Removed, &file_b)
    });
    assert!(
        has_event_for(&removed, WatchEventKind::Removed, &file_b),
        "expected Removed event for beta.txt, got: {removed:?}"
    );

    engine.stop();
}

#[test]
fn gitignore_and_custom_globs_filter_ignored_paths() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canonicalize tempdir");
    std::fs::write(root.join(".gitignore"), "target/\n*.tmp\n").expect("write .gitignore");
    std::fs::create_dir_all(root.join("target")).expect("create target dir");
    std::fs::create_dir_all(root.join("src")).expect("create src dir");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let target = authorize_watch_path(&root_str, &sys).expect("authorize root");
    let options = ResolvedWatchOptions::from_options(Some(WatchOptions {
        recursive: Some(true),
        debounce_ms: Some(40),
        respect_gitignore: Some(true),
        ignore_patterns: Some(vec!["*.log".to_owned()]),
        include_patterns: None,
    }));

    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut engine =
        WatchEngine::start(target, options, sys.paths.clone(), Path::new("").to_path_buf(), sys.access, tx)
            .expect("start WatchEngine");

    let ignored_log = root.join("debug.log");
    let ignored_target = root.join("target").join("foo.rs");
    let ignored_tmp = root.join("scratch.tmp");
    let tracked = root.join("src").join("main.rs");

    std::fs::write(&ignored_log, b"log line").expect("write log");
    std::fs::write(&ignored_target, b"fn ignored() {}").expect("write target/foo.rs");
    std::fs::write(&ignored_tmp, b"tmp").expect("write scratch.tmp");
    std::fs::write(&tracked, b"fn main() {}").expect("write src/main.rs");

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &tracked)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(200));
    let all: Vec<FileEvent> = events.into_iter().chain(extra).collect();

    assert!(
        has_event_for(&all, WatchEventKind::Created, &tracked),
        "expected tracked src/main.rs event, got: {all:?}"
    );
    for ev in &all {
        for path in &ev.paths {
            assert!(
                !path.ends_with("debug.log") && !path.ends_with("foo.rs") && !path.ends_with("scratch.tmp"),
                "ignored path leaked into emitted events: {ev:?}"
            );
        }
    }

    engine.stop();
}

#[test]
fn capability_enforcement_and_symlink_escape_rejection() {
    let allowed_dir = tempfile::tempdir().expect("allowed tempdir");
    let outside_dir = tempfile::tempdir().expect("outside tempdir");
    let allowed_root = std::fs::canonicalize(allowed_dir.path()).expect("canon allowed");
    let outside_root = std::fs::canonicalize(outside_dir.path()).expect("canon outside");

    let sys = make_system(vec![allowed_root.to_string_lossy().into_owned()], None);

    // Granted path succeeds.
    assert!(authorize_watch_path(&allowed_root.to_string_lossy(), &sys).is_ok());

    // Ungranted path fails with ERR_ACCESS_DENIED.
    let err =
        authorize_watch_path(&outside_root.to_string_lossy(), &sys).expect_err("outside path must be denied");
    assert_eq!(err.code(), codes::ACCESS_DENIED);
    let js_err: nsh_core::element::JsError = err.into();
    assert_eq!(js_err.code(), Some(codes::ACCESS_DENIED));

    // Symlink inside granted root pointing outside fails with ERR_ACCESS_DENIED.
    #[cfg(unix)]
    {
        let escape_link = allowed_root.join("escape");
        std::os::unix::fs::symlink(&outside_root, &escape_link).expect("create symlink");
        let link_err = authorize_watch_path(&escape_link.to_string_lossy(), &sys)
            .expect_err("symlink escape must be denied");
        assert_eq!(link_err.code(), codes::ACCESS_DENIED);
    }

    // Missing path inside granted root fails with ENOENT.
    let missing = allowed_root.join("does-not-exist");
    let missing_err =
        authorize_watch_path(&missing.to_string_lossy(), &sys).expect_err("missing path must return ENOENT");
    assert_eq!(missing_err.code(), "ENOENT");

    // Watcher closed state works cleanly.
    let mut watcher = FileWatcher::new(None, sys).expect("new FileWatcher");
    assert!(!watcher.is_closed());
    assert!(watcher.watched_paths().is_empty());
    watcher.close();
    assert!(watcher.is_closed());
}

#[test]
fn typescript_declarations_include_watcher_api() {
    let reg = nsh_file_watcher::registry();
    assert_eq!(reg.specifier(), Some("nsh-file-watcher"));
    let dts = declarations(&reg, &[]);
    assert!(dts.contains("class FileWatcher"), "{dts}");
    assert!(dts.contains("watch("), "{dts}");
    assert!(dts.contains("unwatch("), "{dts}");
    assert!(dts.contains("close("), "{dts}");
    assert!(dts.contains("isClosed"), "{dts}");
    assert!(dts.contains("watchedPaths"), "{dts}");
    assert!(dts.contains("FileEvent"), "{dts}");
    assert!(dts.contains("(FileEvent)[]"), "{dts}");
    assert!(!dts.contains("WatchCallbackBatch"), "{dts}");
    assert!(dts.contains("rawPaths"), "{dts}");
    assert!(dts.contains("errorCode"), "{dts}");
    assert!(dts.contains("WatchOptions"), "{dts}");
    assert!(dts.contains("WatchEventKind"), "{dts}");
    assert!(dts.contains("rescan"), "{dts}");
    assert!(dts.contains("error"), "{dts}");
}

static HEADLESS_WATCH_DIR: OnceLock<std::path::PathBuf> = OnceLock::new();

#[component]
fn WatcherProbe() -> impl IntoElement {
    let status = signal("Watcher ready".to_owned());

    let dir = HEADLESS_WATCH_DIR
        .get()
        .expect("HEADLESS_WATCH_DIR initialized")
        .clone();
    let dir_str = dir.to_string_lossy().into_owned();
    let sys = make_system(vec![dir_str.clone()], None);
    let target = authorize_watch_path(&dir_str, &sys).expect("authorize headless watch dir");
    let options = ResolvedWatchOptions::from_options(Some(WatchOptions {
        recursive: Some(false),
        debounce_ms: Some(25),
        respect_gitignore: Some(false),
        ignore_patterns: None,
        include_patterns: None,
    }));

    let (tx, mut rx) = mpsc::unbounded_channel();
    let engine =
        WatchEngine::start(target, options, sys.paths.clone(), Path::new("").to_path_buf(), sys.access, tx)
            .expect("start headless WatchEngine");

    let status_write = status;
    spawn(async move {
        let _keep_engine = engine;
        while let Some(batch) = rx.recv().await {
            for ev in batch {
                if ev.kind == WatchEventKind::Created
                    && let Some(first) = ev.paths.first()
                {
                    let name = Path::new(first)
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("unknown");
                    status_write.set(format!("Created: {name}"));
                }
            }
        }
    });

    view().child(text(move || status.get()))
}

#[test]
fn headless_ui_updates_on_real_file_creation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let canon = std::fs::canonicalize(dir.path()).expect("canonicalize tempdir");
    HEADLESS_WATCH_DIR
        .set(canon.clone())
        .expect("set HEADLESS_WATCH_DIR once");

    let mut app =
        Headless::start(EngineConfig::new(windowed_root::<WatcherProbe>())).expect("start headless app");
    app.wait_for("Watcher ready").expect("initial UI text");

    std::fs::write(canon.join("headless_trigger.txt"), b"real file").expect("create trigger file");
    app.wait_for("Created: headless_trigger.txt")
        .expect("UI should reflect real file creation event");
}

#[test]
fn gitignore_nested_negation_inside_ignored_dir_and_deleted_dir_trailing_slash() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canonicalize tempdir");

    std::fs::write(root.join(".gitignore"), "*.log\nbuild/\ndeleted_ignored/\n")
        .expect("write root .gitignore");
    std::fs::create_dir_all(root.join("build")).expect("create build");
    std::fs::write(root.join("build").join(".gitignore"), "!artifact.bin\n").expect("write build .gitignore");
    std::fs::write(root.join("build").join("artifact.bin"), b"bin").expect("write build/artifact.bin");

    std::fs::create_dir_all(root.join("sub")).expect("create sub");
    std::fs::write(root.join("sub").join(".gitignore"), "!important.log\n").expect("write sub .gitignore");
    std::fs::write(root.join("sub").join("important.log"), b"keep").expect("write sub/important.log");

    let filter = WatchFilter::new(root.clone(), true, &[], &[]).expect("build WatchFilter");

    // FW-1: negation inside an already-ignored parent directory must stay ignored.
    assert!(
        !filter.should_emit(&root.join("build").join("artifact.bin")),
        "build/artifact.bin must stay ignored when build/ is excluded"
    );
    // Valid negation inside a non-ignored directory is still respected.
    assert!(
        filter.should_emit(&root.join("sub").join("important.log")),
        "sub/important.log should be whitelisted by sub/.gitignore"
    );

    // FW-2: deleted ignored directory with trailing slash must stay ignored.
    assert!(
        !filter.should_emit(&root.join("deleted_ignored")),
        "deleted_ignored/ must match deleted directory path"
    );
}

#[test]
fn is_contained_in_root_rejects_parent_traversal_and_missing_ancestor_escapes() {
    let allowed_dir = tempfile::tempdir().expect("allowed tempdir");
    let allowed_root = std::fs::canonicalize(allowed_dir.path()).expect("canon allowed");

    let sys = make_system(vec![allowed_root.to_string_lossy().into_owned()], None);
    let data_dir = std::path::PathBuf::new();

    // Legitimate missing file inside existing granted directory passes.
    assert!(is_contained_in_root(
        &allowed_root.join("nested").join("future.txt"),
        &allowed_root,
        &sys.paths,
        &data_dir,
        &sys.access
    ));

    // Lexical parent traversal `..` escaping root is rejected even when directories are missing.
    assert!(!is_contained_in_root(
        &allowed_root
            .join("missing")
            .join("..")
            .join("..")
            .join("outside.txt"),
        &allowed_root,
        &sys.paths,
        &data_dir,
        &sys.access
    ));

    // Missing file under an escaping symlink ancestor is rejected.
    #[cfg(unix)]
    {
        let outside_dir = tempfile::tempdir().expect("outside tempdir");
        let outside_root = std::fs::canonicalize(outside_dir.path()).expect("canon outside");
        let escape_link = allowed_root.join("link_out");
        std::os::unix::fs::symlink(&outside_root, &escape_link).expect("symlink");
        assert!(!is_contained_in_root(
            &escape_link.join("missing_sub").join("secret.txt"),
            &allowed_root,
            &sys.paths,
            &data_dir,
            &sys.access
        ));
    }
}

#[test]
fn file_watcher_include_patterns_unwatch_and_stop_drop() {
    let dir_a = tempfile::tempdir().expect("dir_a");
    let dir_b = tempfile::tempdir().expect("dir_b");
    let root_a = std::fs::canonicalize(dir_a.path()).expect("canon a");
    let root_b = std::fs::canonicalize(dir_b.path()).expect("canon b");
    let str_a = root_a.to_string_lossy().into_owned();
    let str_b = root_b.to_string_lossy().into_owned();

    let sys = make_system(vec![str_a.clone(), str_b.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(30),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: Some(vec!["*.rs".to_owned()]),
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let (mut rx_a, stop_a) = watcher.watch_channel(&str_a, &sys).expect("watch dir_a");
    let (mut rx_b, _stop_b) = watcher.watch_channel(&str_b, &sys).expect("watch dir_b");
    assert_eq!(watcher.watched_paths().len(), 2);

    // Only `.rs` matches `include_patterns`.
    let txt_a = root_a.join("ignored.txt");
    let rs_a = root_a.join("lib.rs");
    std::fs::write(&txt_a, b"ignore").expect("write txt");
    std::fs::write(&rs_a, b"pub fn ok() {}").expect("write rs");

    let events_a = collect_events_until(&mut rx_a, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &rs_a)
    });
    assert!(has_event_for(&events_a, WatchEventKind::Created, &rs_a));
    assert!(!has_event_for(&events_a, WatchEventKind::Created, &txt_a));

    // Unwatching dir_b removes it from watched_paths and closes rx_b.
    watcher.unwatch(str_b, sys.clone()).expect("unwatch dir_b");
    assert_eq!(watcher.watched_paths(), vec![str_a]);
    let after_unwatch = drain_quiet(&mut rx_b, Duration::from_millis(100));
    assert!(after_unwatch.is_empty());

    // Dropping Stop removes dir_a watch cleanly.
    drop(stop_a);
    assert!(watcher.watched_paths().is_empty());
}

fn recv_stream_until(
    stream: &mut WatchStream,
    timeout: Duration,
    mut pred: impl FnMut(&[FileEvent]) -> bool,
) -> Vec<FileEvent> {
    let deadline = Instant::now() + timeout;
    let mut all = Vec::new();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio current_thread runtime");

    while Instant::now() < deadline {
        if pred(&all) {
            break;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        let step = remaining.min(Duration::from_millis(50));
        match rt.block_on(async { tokio::time::timeout(step, stream.recv()).await }) {
            Ok(Some(batch)) => all.extend(batch),
            Ok(None) => break,
            Err(_) => {},
        }
    }
    all
}

fn has_exact_path_event(events: &[FileEvent], kind: WatchEventKind, target: &Path) -> bool {
    let target_str = target.to_string_lossy();
    events
        .iter()
        .any(|ev| ev.kind == kind && ev.paths.iter().any(|p| p == target_str.as_ref()))
}

#[test]
fn watched_root_delete_and_rename_deliver_events_while_child_deletion_works() {
    let parent = tempfile::tempdir().expect("parent tempdir");
    let parent_canon = std::fs::canonicalize(parent.path()).expect("canon parent");

    let root_delete = parent_canon.join("root_delete");
    let root_rename = parent_canon.join("root_rename");
    let root_child = parent_canon.join("root_child");
    std::fs::create_dir(&root_delete).expect("create root_delete");
    std::fs::create_dir(&root_rename).expect("create root_rename");
    std::fs::create_dir(&root_child).expect("create root_child");

    let del_str = root_delete.to_string_lossy().into_owned();
    let ren_str = root_rename.to_string_lossy().into_owned();
    let child_root_str = root_child.to_string_lossy().into_owned();

    // Grant only each watched root itself (not the parent tempdir on non-Windows) to ensure
    // root DELETE_SELF / MOVE_SELF succeeds even when parent is outside the granted root.
    #[cfg(not(windows))]
    let read_roots = vec![del_str.clone(), ren_str.clone(), child_root_str.clone()];
    #[cfg(windows)]
    let read_roots = vec![
        parent_canon.to_string_lossy().into_owned(),
        del_str.clone(),
        child_root_str.clone(),
    ];
    let sys = make_system(read_roots, None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let (mut rx_del, _stop_del) = watcher.watch_channel(&del_str, &sys).expect("watch root_delete");
    let (mut rx_child, _stop_child) = watcher
        .watch_channel(&child_root_str, &sys)
        .expect("watch root_child");

    // 1. Delete watched root directory.
    std::fs::remove_dir(&root_delete).expect("remove watched root");
    let del_events = collect_events_until(&mut rx_del, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Removed, &root_delete)
            || (cfg!(target_os = "macos") && has_exact_path_event(evs, WatchEventKind::Rescan, &root_delete))
    });
    assert!(
        has_exact_path_event(&del_events, WatchEventKind::Removed, &root_delete)
            || (cfg!(target_os = "macos")
                && has_exact_path_event(&del_events, WatchEventKind::Rescan, &root_delete)),
        "expected Removed (or Rescan on macOS FSEvents) event for deleted watched root, got: {del_events:?}"
    );

    // 2. Rename watched root directory: direct root watch on Unix, parent-dir watch on Windows
    // (ReadDirectoryChangesW only observes directory renames from the parent handle).
    let moved_dest = parent_canon.join("root_rename_moved");
    #[cfg(not(windows))]
    {
        let (mut rx_ren, _stop_ren) = watcher.watch_channel(&ren_str, &sys).expect("watch root_rename");
        std::fs::rename(&root_rename, &moved_dest).expect("rename watched root");
        let ren_events = collect_events_until(&mut rx_ren, Duration::from_secs(3), |evs| {
            has_exact_path_event(evs, WatchEventKind::Renamed, &root_rename)
                || (cfg!(target_os = "macos")
                    && has_exact_path_event(evs, WatchEventKind::Rescan, &root_rename))
        });
        assert!(
            has_exact_path_event(&ren_events, WatchEventKind::Renamed, &root_rename)
                || (cfg!(target_os = "macos")
                    && has_exact_path_event(&ren_events, WatchEventKind::Rescan, &root_rename)),
            "expected Renamed (or Rescan on macOS FSEvents) event for moved watched root, got: {ren_events:?}"
        );
    }
    #[cfg(windows)]
    {
        let _ = &ren_str;
        let parent_str = parent_canon.to_string_lossy().into_owned();
        let (mut rx_parent, _stop_parent) = watcher.watch_channel(&parent_str, &sys).expect("watch parent");
        std::fs::rename(&root_rename, &moved_dest).expect("rename watched root");
        let ren_events = collect_events_until(&mut rx_parent, Duration::from_secs(3), |evs| {
            has_event_for(evs, WatchEventKind::Renamed, &root_rename)
                || has_event_for(evs, WatchEventKind::Renamed, &moved_dest)
        });
        assert!(
            has_event_for(&ren_events, WatchEventKind::Renamed, &root_rename)
                || has_event_for(&ren_events, WatchEventKind::Renamed, &moved_dest),
            "expected Renamed event from parent directory watch on Windows, got: {ren_events:?}"
        );
    }

    // 3. Normal child file deletion continues to deliver Removed.
    let child_file = root_child.join("ephemeral.txt");
    std::fs::write(&child_file, b"temp").expect("write child file");
    let _ = collect_events_until(&mut rx_child, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &child_file)
    });
    std::fs::remove_file(&child_file).expect("remove child file");
    let child_del = collect_events_until(&mut rx_child, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Removed, &child_file)
    });
    assert!(
        has_event_for(&child_del, WatchEventKind::Removed, &child_file),
        "expected Removed event for child file, got: {child_del:?}"
    );

    watcher.close();
}

#[test]
fn stop_unwatch_and_close_suppress_already_queued_batches() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);

    let opts = Some(WatchOptions {
        recursive: Some(false),
        debounce_ms: Some(0),
        respect_gitignore: Some(false),
        ignore_patterns: None,
        include_patterns: None,
    });
    let mut watcher = FileWatcher::new(opts.clone(), sys.clone()).expect("new FileWatcher");
    let mut probe_watcher = FileWatcher::new(opts, sys.clone()).expect("new probe FileWatcher");
    let (mut probe_rx, _probe_stop) = probe_watcher
        .watch_channel(&root_str, &sys)
        .expect("start probe watch");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");

    // 1. Cancellation via Stop handle suppresses already-queued batch.
    let (mut stream_stop, stop_handle) = watcher.watch_stream(&root_str, &sys).expect("watch_stream 1");
    let file_1 = root.join("queued_before_stop.txt");
    std::fs::write(&file_1, b"batch1").expect("write file_1");
    let probed_1 = collect_events_until(&mut probe_rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &file_1)
    });
    assert!(has_event_for(&probed_1, WatchEventKind::Created, &file_1));
    std::thread::sleep(Duration::from_millis(50));
    drop(stop_handle);
    assert!(stream_stop.is_cancelled());
    let stale_after_stop = rt.block_on(stream_stop.recv());
    assert!(
        stale_after_stop.is_none(),
        "expected no stale batch after Stop, got: {stale_after_stop:?}"
    );

    // 2. Cancellation via unwatch suppresses already-queued batch; new watch still works.
    let (mut stream_unwatch, _stop_2) = watcher.watch_stream(&root_str, &sys).expect("watch_stream 2");
    let file_2 = root.join("queued_before_unwatch.txt");
    std::fs::write(&file_2, b"batch2").expect("write file_2");
    let probed_2 = collect_events_until(&mut probe_rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &file_2)
    });
    assert!(has_event_for(&probed_2, WatchEventKind::Created, &file_2));
    std::thread::sleep(Duration::from_millis(50));
    watcher
        .unwatch(root_str.clone(), sys.clone())
        .expect("unwatch root");
    assert!(stream_unwatch.is_cancelled());
    let stale_after_unwatch = rt.block_on(stream_unwatch.recv());
    assert!(
        stale_after_unwatch.is_none(),
        "expected no stale batch after unwatch, got: {stale_after_unwatch:?}"
    );

    // A newly registered watch receives subsequent writes cleanly.
    let (mut stream_fresh, _stop_3) = watcher.watch_stream(&root_str, &sys).expect("watch_stream 3");
    let file_3 = root.join("after_resubscribe.txt");
    std::fs::write(&file_3, b"fresh").expect("write file_3");
    let fresh_events = recv_stream_until(&mut stream_fresh, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &file_3)
    });
    assert!(
        has_event_for(&fresh_events, WatchEventKind::Created, &file_3),
        "new watch should receive fresh events, got: {fresh_events:?}"
    );

    // 3. Cancellation via close suppresses already-queued batch.
    let file_4 = root.join("queued_before_close.txt");
    std::fs::write(&file_4, b"batch4").expect("write file_4");
    let probed_4 = collect_events_until(&mut probe_rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &file_4)
    });
    assert!(has_event_for(&probed_4, WatchEventKind::Created, &file_4));
    std::thread::sleep(Duration::from_millis(50));
    watcher.close();
    assert!(stream_fresh.is_cancelled());
    let stale_after_close = rt.block_on(stream_fresh.recv());
    assert!(
        stale_after_close.is_none(),
        "expected no stale batch after close, got: {stale_after_close:?}"
    );

    probe_watcher.close();
}

#[test]
fn directory_only_gitignore_rule_does_not_filter_regular_file_removal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // Create and remove a regular file named `build` — both events must be emitted.
    let build_path = root.join("build");
    std::fs::write(&build_path, b"regular file").expect("create regular file build");
    let created = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &build_path)
    });
    assert!(
        has_event_for(&created, WatchEventKind::Created, &build_path),
        "regular file `build` creation should be emitted, got: {created:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    std::fs::remove_file(&build_path).expect("remove regular file build");
    let removed = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Removed, &build_path)
    });
    assert!(
        has_event_for(&removed, WatchEventKind::Removed, &build_path),
        "regular file `build` removal must not be filtered by `build/`, got: {removed:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    // Create and remove a directory named `build` — both events must remain filtered out.
    std::fs::create_dir(&build_path).expect("create dir build");
    std::fs::remove_dir(&build_path).expect("remove dir build");
    let sentinel = root.join("sentinel.txt");
    std::fs::write(&sentinel, b"done").expect("write sentinel");
    let after = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &sentinel)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(120));
    let combined: Vec<FileEvent> = after.into_iter().chain(extra).collect();
    assert!(has_event_for(&combined, WatchEventKind::Created, &sentinel));
    assert!(
        !combined
            .iter()
            .any(|ev| ev.paths.iter().any(|p| Path::new(p) == build_path)),
        "directory `build/` events must stay ignored, got: {combined:?}"
    );

    watcher.close();
}

#[cfg(unix)]
#[test]
fn root_directory_events_respect_include_and_ignore_patterns() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let parent = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let workspace = parent.join("workspace");
    std::fs::create_dir(&workspace).expect("create workspace");
    let workspace_str = workspace.to_string_lossy().into_owned();
    let sys = make_system(vec![workspace_str.clone()], None);

    // 1. includePatterns: ["*.rs"] filters out root directory chmod metadata events.
    let mut include_watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: Some(vec!["*.rs".to_owned()]),
        }),
        sys.clone(),
    )
    .expect("include watcher");
    let (mut rx_inc, _stop_inc) = include_watcher
        .watch_channel(&workspace_str, &sys)
        .expect("watch workspace include");

    std::fs::set_permissions(&workspace, std::fs::Permissions::from_mode(0o750)).expect("chmod 750");
    std::fs::set_permissions(&workspace, std::fs::Permissions::from_mode(0o755)).expect("chmod 755");
    let lib_rs = workspace.join("lib.rs");
    std::fs::write(&lib_rs, b"pub fn a() {}").expect("write lib.rs");

    let inc_events = collect_events_until(&mut rx_inc, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &lib_rs)
    });
    let inc_extra = drain_quiet(&mut rx_inc, Duration::from_millis(120));
    let inc_all: Vec<FileEvent> = inc_events.into_iter().chain(inc_extra).collect();
    assert!(has_event_for(&inc_all, WatchEventKind::Created, &lib_rs));
    assert!(
        !inc_all
            .iter()
            .any(|ev| ev.paths.iter().any(|p| Path::new(p) == workspace)),
        "root directory event leaked through includePatterns: {inc_all:?}"
    );
    include_watcher.close();

    // 2. ignorePatterns: ["workspace"] excludes root directory events while allowing children.
    let mut ignore_watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: Some(vec!["workspace".to_owned()]),
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("ignore watcher");
    let (mut rx_ign, _stop_ign) = ignore_watcher
        .watch_channel(&workspace_str, &sys)
        .expect("watch workspace ignore");

    std::fs::set_permissions(&workspace, std::fs::Permissions::from_mode(0o750)).expect("chmod 750");
    std::fs::set_permissions(&workspace, std::fs::Permissions::from_mode(0o755)).expect("chmod 755");
    let main_rs = workspace.join("main.rs");
    std::fs::write(&main_rs, b"fn main() {}").expect("write main.rs");

    let ign_events = collect_events_until(&mut rx_ign, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &main_rs)
    });
    let ign_extra = drain_quiet(&mut rx_ign, Duration::from_millis(120));
    let ign_all: Vec<FileEvent> = ign_events.into_iter().chain(ign_extra).collect();
    assert!(has_event_for(&ign_all, WatchEventKind::Created, &main_rs));
    assert!(
        !ign_all
            .iter()
            .any(|ev| ev.paths.iter().any(|p| Path::new(p) == workspace)),
        "root directory event leaked through ignorePatterns: {ign_all:?}"
    );
    ignore_watcher.close();
}

#[test]
fn partial_invalid_gitignore_and_ignore_files_keep_valid_rules() {
    for filename in [".gitignore", ".ignore"] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
        std::fs::write(root.join(filename), "*.log\n[z-a]\n*.tmp\n").expect("write ignore file");

        let root_str = root.to_string_lossy().into_owned();
        let sys = make_system(vec![root_str.clone()], None);
        let mut watcher = FileWatcher::new(
            Some(WatchOptions {
                recursive: Some(true),
                debounce_ms: Some(25),
                respect_gitignore: Some(true),
                ignore_patterns: None,
                include_patterns: None,
            }),
            sys.clone(),
        )
        .expect("new FileWatcher");
        let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

        let log_file = root.join("debug.log");
        let tmp_file = root.join("scratch.tmp");
        let rs_file = root.join("main.rs");
        std::fs::write(&log_file, b"log").expect("write debug.log");
        std::fs::write(&tmp_file, b"tmp").expect("write scratch.tmp");
        std::fs::write(&rs_file, b"fn main() {}").expect("write main.rs");

        let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
            has_event_for(evs, WatchEventKind::Created, &rs_file)
        });
        let extra = drain_quiet(&mut rx, Duration::from_millis(120));
        let all: Vec<FileEvent> = events.into_iter().chain(extra).collect();

        assert!(
            has_event_for(&all, WatchEventKind::Created, &rs_file),
            "{filename}: expected main.rs event, got: {all:?}"
        );
        for ev in &all {
            for p in &ev.paths {
                assert!(
                    !p.ends_with("debug.log") && !p.ends_with("scratch.tmp"),
                    "{filename}: valid ignore rule was dropped due to invalid sibling rule: {ev:?}"
                );
            }
        }
        watcher.close();
    }
}

#[test]
fn dot_ignore_precedence_outranks_nested_gitignore_in_both_directions() {
    // Case A: root `.ignore` excludes `*.log`; nested `sub/.gitignore` tries to whitelist `!important.log`.
    let dir_a = tempfile::tempdir().expect("dir_a");
    let root_a = std::fs::canonicalize(dir_a.path()).expect("canon dir_a");
    std::fs::write(root_a.join(".ignore"), "*.log\n").expect("write root .ignore");
    std::fs::create_dir_all(root_a.join("sub")).expect("create sub");
    std::fs::write(root_a.join("sub").join(".gitignore"), "!important.log\n").expect("write sub .gitignore");

    let root_a_str = root_a.to_string_lossy().into_owned();
    let sys_a = make_system(vec![root_a_str.clone()], None);
    let mut watcher_a = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_a.clone(),
    )
    .expect("watcher_a");
    let (mut rx_a, _stop_a) = watcher_a.watch_channel(&root_a_str, &sys_a).expect("watch_a");

    let ignored_log = root_a.join("sub").join("important.log");
    let tracked_a = root_a.join("sub").join("keep.rs");
    std::fs::write(&ignored_log, b"should stay ignored").expect("write important.log");
    std::fs::write(&tracked_a, b"fn keep() {}").expect("write keep.rs");

    let events_a = collect_events_until(&mut rx_a, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &tracked_a)
    });
    let extra_a = drain_quiet(&mut rx_a, Duration::from_millis(120));
    let all_a: Vec<FileEvent> = events_a.into_iter().chain(extra_a).collect();
    assert!(has_event_for(&all_a, WatchEventKind::Created, &tracked_a));
    assert!(
        !all_a
            .iter()
            .any(|ev| ev.paths.iter().any(|p| p.ends_with("important.log"))),
        "nested .gitignore must not override parent .ignore exclusion: {all_a:?}"
    );
    watcher_a.close();

    // Case B: root `.ignore` whitelists `!important.log`; nested `sub/.gitignore` excludes `*.log`.
    let dir_b = tempfile::tempdir().expect("dir_b");
    let root_b = std::fs::canonicalize(dir_b.path()).expect("canon dir_b");
    std::fs::write(root_b.join(".ignore"), "!important.log\n").expect("write root .ignore");
    std::fs::create_dir_all(root_b.join("sub")).expect("create sub");
    std::fs::write(root_b.join("sub").join(".gitignore"), "*.log\n").expect("write sub .gitignore");

    let root_b_str = root_b.to_string_lossy().into_owned();
    let sys_b = make_system(vec![root_b_str.clone()], None);
    let mut watcher_b = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_b.clone(),
    )
    .expect("watcher_b");
    let (mut rx_b, _stop_b) = watcher_b.watch_channel(&root_b_str, &sys_b).expect("watch_b");

    let whitelisted_log = root_b.join("sub").join("important.log");
    let excluded_log = root_b.join("sub").join("other.log");
    std::fs::write(&excluded_log, b"ignored").expect("write other.log");
    std::fs::write(&whitelisted_log, b"whitelisted").expect("write important.log");

    let events_b = collect_events_until(&mut rx_b, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &whitelisted_log)
    });
    let extra_b = drain_quiet(&mut rx_b, Duration::from_millis(120));
    let all_b: Vec<FileEvent> = events_b.into_iter().chain(extra_b).collect();
    assert!(
        has_event_for(&all_b, WatchEventKind::Created, &whitelisted_log),
        "parent .ignore whitelist must outrank nested .gitignore exclusion: {all_b:?}"
    );
    assert!(
        !all_b
            .iter()
            .any(|ev| ev.paths.iter().any(|p| p.ends_with("other.log"))),
        "sub/.gitignore should still exclude non-whitelisted other.log: {all_b:?}"
    );
    watcher_b.close();
}

#[cfg(target_os = "linux")]
#[test]
fn non_utf8_distinct_filenames_and_renames_do_not_coalesce() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);

    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(80),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    let path_80 = root.join(OsString::from_vec(b"a\x80".to_vec()));
    let path_81 = root.join(OsString::from_vec(b"a\x81".to_vec()));
    let path_fffd = root.join("a\u{FFFD}");

    let raw_80 = encode_native_path_bytes(&path_80);
    let raw_81 = encode_native_path_bytes(&path_81);
    let str_fffd = path_fffd.to_string_lossy().into_owned();

    // Create all three inside the same debounce window so coalescing runs on all three together.
    std::fs::write(&path_80, b"80").expect("write a\\x80");
    std::fs::write(&path_81, b"81").expect("write a\\x81");
    std::fs::write(&path_fffd, b"fffd").expect("write a\\u{FFFD}");

    let has_raw = |evs: &[FileEvent], kind: WatchEventKind, raw: &[u8]| {
        evs.iter().any(|ev| {
            ev.kind == kind
                && ev
                    .raw_paths
                    .as_ref()
                    .is_some_and(|r| r.iter().any(|bytes| bytes.as_slice() == raw))
        })
    };
    let has_utf8_fffd = |evs: &[FileEvent]| {
        evs.iter().any(|ev| {
            ev.kind == WatchEventKind::Created
                && ev.raw_paths.is_none()
                && ev.paths.iter().any(|p| p == &str_fffd)
        })
    };

    let created = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_raw(evs, WatchEventKind::Created, &raw_80)
            && has_raw(evs, WatchEventKind::Created, &raw_81)
            && has_utf8_fffd(evs)
    });
    assert!(
        has_raw(&created, WatchEventKind::Created, &raw_80),
        "missing Created with raw bytes for a\\x80: {created:?}"
    );
    assert!(
        has_raw(&created, WatchEventKind::Created, &raw_81),
        "missing Created with raw bytes for a\\x81: {created:?}"
    );
    assert!(
        has_utf8_fffd(&created),
        "missing Created with UTF-8 identity (raw_paths: None) for a\\u{{FFFD}}: {created:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(120));

    // Rename non-UTF-8 file `a\x80` -> `b\x82` and verify exact raw bytes on Renamed event(s).
    let path_82 = root.join(OsString::from_vec(b"b\x82".to_vec()));
    let raw_82 = encode_native_path_bytes(&path_82);
    std::fs::rename(&path_80, &path_82).expect("rename a\\x80 -> b\\x82");

    let has_rename_pair = |evs: &[FileEvent]| {
        evs.iter().any(|ev| {
            ev.kind == WatchEventKind::Renamed
                && ev.paths.len() == 2
                && ev.raw_paths.as_deref() == Some(&[raw_80.clone(), raw_82.clone()])
        })
    };
    let renamed = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_rename_pair(evs)
            || (has_raw(evs, WatchEventKind::Renamed, &raw_80)
                && has_raw(evs, WatchEventKind::Renamed, &raw_82))
    });
    assert!(
        has_raw(&renamed, WatchEventKind::Renamed, &raw_80)
            && has_raw(&renamed, WatchEventKind::Renamed, &raw_82),
        "expected Renamed event(s) carrying lossless raw bytes for both source and dest, got: {renamed:?}"
    );
    #[cfg(target_os = "linux")]
    assert!(
        has_rename_pair(&renamed),
        "expected paired multi-path Renamed event with exact raw_paths [a\\x80, b\\x82], got: {renamed:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn inotify_overflow_emits_rescan_bypassing_include_patterns_and_recovers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);

    // Configure includePatterns: ["*.rs"] to verify Rescan bypasses path globs.
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: Some(vec!["*.rs".to_owned()]),
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    let max_queued: usize = std::fs::read_to_string("/proc/sys/fs/inotify/max_queued_events")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(16_384);

    // Skip cleanly on hosts configured with huge inotify queues that exceed a bounded burst budget.
    const MAX_TESTABLE_INOTIFY_QUEUE: usize = 65_536;
    if max_queued > MAX_TESTABLE_INOTIFY_QUEUE {
        eprintln!(
            "skipping inotify overflow test: host max_queued_events={max_queued} exceeds bounded limit {MAX_TESTABLE_INOTIFY_QUEUE}"
        );
        watcher.close();
        return;
    }

    // Flood inotify with bounded parallel opens across distinct files so the Linux kernel
    // cannot coalesce consecutive identical events and emits Q_OVERFLOW (`Flag::Rescan`).
    let file_count = 32usize;
    let flood_files: Vec<std::path::PathBuf> = (0..file_count)
        .map(|i| {
            let p = root.join(format!("flood_{i}.txt"));
            std::fs::write(&p, b"x").expect("create flood file");
            p
        })
        .collect();
    let flood_files = Arc::new(flood_files);

    let threads = 16usize;
    let per_thread_opens = (max_queued / threads).saturating_mul(16).clamp(16_000, 120_000);
    let stop_flood = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut handles = Vec::with_capacity(threads);
    for t in 0..threads {
        let files = flood_files.clone();
        let stop_flag = stop_flood.clone();
        handles.push(std::thread::spawn(move || {
            for i in 0..per_thread_opens {
                if stop_flag.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
                let idx = (t + i) % files.len();
                let _ = std::fs::File::open(&files[idx]);
            }
        }));
    }

    let rescan_events = collect_events_until(&mut rx, Duration::from_secs(5), |evs| {
        has_exact_path_event(evs, WatchEventKind::Rescan, &root)
    });
    stop_flood.store(true, std::sync::atomic::Ordering::Relaxed);
    for handle in handles {
        let _ = handle.join();
    }

    assert!(
        has_exact_path_event(&rescan_events, WatchEventKind::Rescan, &root),
        "expected Rescan event targeting watched root on inotify overflow, got: {rescan_events:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(120));

    // Normal events continue to arrive after Rescan.
    let after_rs = root.join("after_rescan.rs");
    std::fs::write(&after_rs, b"pub fn recovered() {}").expect("write after_rescan.rs");
    let normal = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &after_rs)
    });
    assert!(
        has_event_for(&normal, WatchEventKind::Created, &after_rs),
        "expected normal Created event after Rescan, got: {normal:?}"
    );

    watcher.close();
}

#[cfg(unix)]
#[test]
fn partial_unreadable_subdirectory_emits_error_and_recovers_after_reregister() {
    use std::os::unix::fs::PermissionsExt;

    struct RestorePerms(std::path::PathBuf);
    impl Drop for RestorePerms {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let locked = root.join("locked");
    let healthy = root.join("healthy");
    std::fs::create_dir(&locked).expect("create locked");
    std::fs::create_dir(&healthy).expect("create healthy");
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).expect("chmod 000");
    let _restore = RestorePerms(locked.clone());

    // Skip only when running with CAP_DAC_OVERRIDE (e.g. uid 0) where chmod 000 is still readable.
    if std::fs::read_dir(&locked).is_ok() {
        return;
    }

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    #[cfg(target_os = "linux")]
    {
        let locked_str = locked.to_string_lossy().into_owned();
        let err_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
            evs.iter().any(|ev| {
                ev.kind == WatchEventKind::Error
                    && ev.error_code.as_deref() == Some("EACCES")
                    && ev.paths.iter().any(|p| p == &locked_str)
            })
        });
        assert!(
            err_events.iter().any(|ev| {
                ev.kind == WatchEventKind::Error
                    && ev.error_code.as_deref() == Some("EACCES")
                    && ev.error.as_deref().is_some_and(|m| !m.is_empty())
                    && ev.paths.iter().any(|p| p == &locked_str)
            }),
            "expected Error(EACCES) for unreadable subdir, got: {err_events:?}"
        );
    }

    // Healthy sibling subdir still delivers events.
    let healthy_file = healthy.join("ok.txt");
    std::fs::write(&healthy_file, b"ok").expect("write healthy/ok.txt");
    let healthy_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &healthy_file)
    });
    assert!(
        has_event_for(&healthy_events, WatchEventKind::Created, &healthy_file),
        "healthy subdir should still emit events, got: {healthy_events:?}"
    );

    // Restore permissions, unwatch, and re-register to verify full coverage.
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).expect("chmod 755");
    watcher
        .unwatch(root_str.clone(), sys.clone())
        .expect("unwatch root");
    let (mut rx2, _stop2) = watcher.watch_channel(&root_str, &sys).expect("re-watch root");
    let recovered = locked.join("recovered.txt");
    std::fs::write(&recovered, b"recovered").expect("write locked/recovered.txt");
    let recovered_events = collect_events_until(&mut rx2, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &recovered)
    });
    assert!(
        has_event_for(&recovered_events, WatchEventKind::Created, &recovered),
        "re-registered watch should cover restored subdir, got: {recovered_events:?}"
    );

    watcher.close();
}

#[test]
fn unwatch_resolves_nsh_data_dir_placeholder_for_existing_and_deleted_targets() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data_dir = std::fs::canonicalize(dir.path()).expect("canon data_dir");
    let work_dir = data_dir.join("work");
    std::fs::create_dir(&work_dir).expect("create work");
    let work_abs = work_dir.to_string_lossy().into_owned();

    let sys = make_system(vec!["${dataDir}".to_owned()], Some(data_dir.clone()));
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let (mut rx_abs, _stop_abs) = watcher.watch_channel(&work_abs, &sys).expect("watch abs");
    let (mut rx_ph, _stop_ph) = watcher
        .watch_channel("${dataDir}/work", &sys)
        .expect("watch placeholder");
    assert_eq!(watcher.watched_paths().len(), 2);

    watcher
        .unwatch("${dataDir}/work".to_owned(), sys.clone())
        .expect("unwatch placeholder");
    assert!(
        watcher.watched_paths().is_empty(),
        "both watches must be removed, remaining: {:?}",
        watcher.watched_paths()
    );

    // Subsequent writes produce no events on either closed receiver.
    std::fs::write(work_dir.join("after_unwatch.txt"), b"nope").expect("write after_unwatch");
    assert!(drain_quiet(&mut rx_abs, Duration::from_millis(100)).is_empty());
    assert!(drain_quiet(&mut rx_ph, Duration::from_millis(100)).is_empty());

    // Deleted target registered by absolute path can still be unwatched via `${dataDir}/...`.
    let temp_work = data_dir.join("ephemeral_work");
    std::fs::create_dir(&temp_work).expect("create ephemeral_work");
    let temp_abs = temp_work.to_string_lossy().into_owned();
    let (_rx_temp, _stop_temp) = watcher.watch_channel(&temp_abs, &sys).expect("watch temp_work");
    assert_eq!(watcher.watched_paths().len(), 1);
    std::fs::remove_dir(&temp_work).expect("remove ephemeral_work");
    watcher
        .unwatch("${dataDir}/ephemeral_work".to_owned(), sys)
        .expect("unwatch deleted placeholder");
    assert!(watcher.watched_paths().is_empty());

    watcher.close();
}

#[cfg(unix)]
#[test]
fn event_coalescer_preserves_distinct_non_utf8_os_paths_and_multi_path_renames() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    use std::path::PathBuf;

    let mut coalescer = EventCoalescer::new(Duration::from_millis(50));
    let now = Instant::now();

    let p80 = PathBuf::from(OsString::from_vec(b"/tmp/dir/a\x80".to_vec()));
    let p81 = PathBuf::from(OsString::from_vec(b"/tmp/dir/a\x81".to_vec()));
    let pfffd = PathBuf::from("/tmp/dir/a\u{FFFD}");
    let p82 = PathBuf::from(OsString::from_vec(b"/tmp/dir/b\x82".to_vec()));

    coalescer.push(WatchEventKind::Created, vec![p80.clone()], now);
    coalescer.push(WatchEventKind::Created, vec![p81.clone()], now);
    coalescer.push(WatchEventKind::Created, vec![pfffd.clone()], now);
    coalescer.push(WatchEventKind::Renamed, vec![p80.clone(), p82.clone()], now);

    let flushed = coalescer.flush();
    assert_eq!(
        flushed.len(),
        4,
        "all four distinct events must survive coalescing: {flushed:?}"
    );

    assert!(flushed.iter().any(|ev| {
        ev.kind == WatchEventKind::Created
            && ev.raw_paths.as_deref() == Some(&[encode_native_path_bytes(&p80)])
    }));
    assert!(flushed.iter().any(|ev| {
        ev.kind == WatchEventKind::Created
            && ev.raw_paths.as_deref() == Some(&[encode_native_path_bytes(&p81)])
    }));
    assert!(flushed.iter().any(|ev| {
        ev.kind == WatchEventKind::Created
            && ev.raw_paths.is_none()
            && ev.paths == vec!["/tmp/dir/a\u{FFFD}".to_owned()]
    }));
    assert!(flushed.iter().any(|ev| {
        ev.kind == WatchEventKind::Renamed
            && ev.paths.len() == 2
            && ev.raw_paths.as_deref()
                == Some(&[encode_native_path_bytes(&p80), encode_native_path_bytes(&p82)])
    }));
}

#[test]
fn unicode_and_replacement_char_filenames_emit_exact_utf8_without_raw_paths() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);

    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(30),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    let replacement = root.join("a\u{FFFD}");
    let accented = root.join("caf\u{00E9}.txt");
    std::fs::write(&replacement, b"fffd").expect("write a\\u{FFFD}");
    std::fs::write(&accented, b"cafe").expect("write cafe");

    let rep_str = replacement.to_string_lossy().into_owned();
    let acc_str = accented.to_string_lossy().into_owned();

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Created && ev.paths.iter().any(|p| p == &rep_str))
            && evs
                .iter()
                .any(|ev| ev.kind == WatchEventKind::Created && ev.paths.iter().any(|p| p == &acc_str))
    });
    assert!(events.iter().any(|ev| {
        ev.kind == WatchEventKind::Created && ev.raw_paths.is_none() && ev.paths.iter().any(|p| p == &rep_str)
    }));
    assert!(events.iter().any(|ev| {
        ev.kind == WatchEventKind::Created && ev.raw_paths.is_none() && ev.paths.iter().any(|p| p == &acc_str)
    }));

    watcher.close();
}

#[test]
fn regular_file_rename_and_preexisting_file_removal_bypass_dir_only_gitignore() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    // Pre-create regular file `build` BEFORE starting watcher so startup seeding is verified.
    let build_path = root.join("build");
    let renamed_path = root.join("renamed.txt");
    std::fs::write(&build_path, b"preexisting regular file").expect("write preexisting build");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // 1. Rename preexisting regular file `build` -> `renamed.txt`; source path must not be dropped.
    std::fs::rename(&build_path, &renamed_path).expect("rename regular file build");
    let build_str = build_path.to_string_lossy().into_owned();
    let renamed_str = renamed_path.to_string_lossy().into_owned();
    let ren_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter().any(|ev| {
            ev.kind == WatchEventKind::Renamed
                && ev.paths.iter().any(|p| p == &build_str)
                && ev.paths.iter().any(|p| p == &renamed_str)
        }) || (evs
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &build_str))
            && evs
                .iter()
                .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &renamed_str)))
    });
    assert!(
        ren_events
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &build_str)),
        "regular file `build` source path must survive rename under `build/` rule, got: {ren_events:?}"
    );
    #[cfg(target_os = "linux")]
    assert!(
        ren_events.iter().any(|ev| {
            ev.kind == WatchEventKind::Renamed && ev.paths == vec![build_str.clone(), renamed_str.clone()]
        }),
        "paired Linux rename must preserve both source `build` and dest `renamed.txt`, got: {ren_events:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    // 2. Real directory `build/` renamed away must remain filtered out on source `build`.
    let renamed_dir = root.join("renamed_dir");
    std::fs::create_dir(&build_path).expect("create dir build");
    std::fs::rename(&build_path, &renamed_dir).expect("rename dir build");
    let sentinel = root.join("after_dir_rename.txt");
    std::fs::write(&sentinel, b"ok").expect("write sentinel");
    let dir_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &sentinel)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = dir_events.into_iter().chain(extra).collect();
    assert!(has_event_for(&combined, WatchEventKind::Created, &sentinel));
    assert!(
        !combined.iter().any(|ev| ev.paths.iter().any(|p| p == &build_str)),
        "directory `build/` events must remain ignored during rename, got: {combined:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn direct_file_watch_terminates_after_move_self_without_reporting_moved_target() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let file_a = root.join("a.txt");
    let file_b = root.join("b.txt");
    std::fs::write(&file_a, b"initial").expect("write a.txt");

    let root_str = root.to_string_lossy().into_owned();
    let file_a_str = file_a.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str], None);

    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let (mut stream, _stop) = watcher.watch_stream(&file_a_str, &sys).expect("watch a.txt");
    assert_eq!(watcher.watched_paths(), vec![file_a_str.clone()]);

    // Move `a.txt` -> `b.txt`: watch must deliver `Renamed(a.txt)` and then terminate cleanly.
    std::fs::rename(&file_a, &file_b).expect("rename a.txt -> b.txt");
    let events = recv_stream_until(&mut stream, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &file_a)
    });
    assert!(
        has_exact_path_event(&events, WatchEventKind::Renamed, &file_a),
        "expected Renamed event for moved watched file a.txt, got: {events:?}"
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");
    // Stream must close cleanly after terminal MOVE_SELF and remove stale entry from watched_paths.
    let eof = rt.block_on(async { tokio::time::timeout(Duration::from_secs(2), stream.recv()).await });
    assert!(
        matches!(eof, Ok(None)),
        "watch stream should close after MOVE_SELF, got: {eof:?}"
    );
    assert!(
        watcher.watched_paths().is_empty(),
        "stale moved watch must be removed from watched_paths: {:?}",
        watcher.watched_paths()
    );

    // Recreate a brand-new `a.txt` and modify `b.txt`: old watch must stay silent.
    std::fs::write(&file_a, b"new a").expect("recreate a.txt");
    std::fs::write(&file_b, b"edited b").expect("edit b.txt");
    std::fs::write(&file_a, b"edited new a").expect("edit new a.txt");
    let after = rt.block_on(async { tokio::time::timeout(Duration::from_millis(150), stream.recv()).await });
    assert!(
        matches!(after, Ok(None)),
        "editing moved target b.txt must not emit phantom a.txt events, got: {after:?}"
    );

    watcher.close();
}

#[cfg(unix)]
#[test]
fn moved_in_ignored_symlink_does_not_hijack_real_directory_events() {
    let dir = tempfile::tempdir().expect("tempdir");
    let staging = tempfile::tempdir().expect("staging tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let staging_root = std::fs::canonicalize(staging.path()).expect("canon staging");

    let src_dir = root.join("src");
    std::fs::create_dir(&src_dir).expect("create src");
    let main_rs = src_dir.join("main.rs");
    std::fs::write(&main_rs, b"fn main() {}\n").expect("write src/main.rs");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: Some(vec!["cache/**".to_owned(), "cache".to_owned()]),
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // Prepare `cache/` containing a symlink pointing back to `src/` outside the watched tree,
    // then move `cache/` into `root/`.
    let staged_cache = staging_root.join("cache");
    std::fs::create_dir(&staged_cache).expect("create staged cache");
    std::os::unix::fs::symlink(&src_dir, staged_cache.join("link")).expect("symlink cache/link -> src");
    std::fs::write(staged_cache.join("noise.txt"), b"noise").expect("write noise.txt");

    let moved_cache = root.join("cache");
    std::fs::rename(&staged_cache, &moved_cache).expect("move cache into root");
    std::thread::sleep(Duration::from_millis(120));
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    // Write ignored file in `cache/` and modify real `src/main.rs`.
    std::fs::write(moved_cache.join("ignored.txt"), b"ignored").expect("write cache/ignored.txt");
    std::fs::write(&main_rs, b"fn main() { println!(\"updated\"); }\n").expect("modify src/main.rs");

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Modified, &main_rs)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let all: Vec<FileEvent> = events.into_iter().chain(extra).collect();

    assert!(
        has_exact_path_event(&all, WatchEventKind::Modified, &main_rs),
        "modifying src/main.rs must emit real path event even after ignored symlink moved in, got: {all:?}"
    );
    assert!(
        !all.iter()
            .any(|ev| ev.paths.iter().any(|p| p.contains("ignored.txt"))),
        "ordinary cache/ files must remain excluded by ignorePatterns: {all:?}"
    );

    watcher.close();
}

#[cfg(unix)]
#[test]
fn unwatch_matches_deleted_symlink_in_both_placeholder_and_absolute_orders() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data_dir = std::fs::canonicalize(dir.path()).expect("canon data_dir");
    let real_dir = data_dir.join("real");
    let link_dir = data_dir.join("link");
    std::fs::create_dir(&real_dir).expect("create real");
    std::os::unix::fs::symlink(&real_dir, &link_dir).expect("symlink link -> real");

    let link_abs = link_dir.to_string_lossy().into_owned();
    let sys = make_system(vec!["${dataDir}".to_owned()], Some(data_dir.clone()));
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");

    // 1. Register via absolute symlink path, remove symlink (keep `real`), unwatch via `${dataDir}/link`.
    let (mut stream_1, _stop_1) = watcher.watch_stream(&link_abs, &sys).expect("watch abs link");
    assert_eq!(watcher.watched_paths(), vec![link_abs.clone()]);
    std::fs::remove_file(&link_dir).expect("remove symlink 1");

    watcher
        .unwatch("${dataDir}/link".to_owned(), sys.clone())
        .expect("unwatch placeholder link");
    assert!(
        watcher.watched_paths().is_empty(),
        "unwatch placeholder must remove deleted-symlink watch: {:?}",
        watcher.watched_paths()
    );
    assert!(stream_1.is_cancelled());
    std::fs::write(real_dir.join("after_unwatch_1.txt"), b"nope").expect("write real 1");
    assert!(rt.block_on(stream_1.recv()).is_none());

    // 2. Reverse order: register via `${dataDir}/link`, remove symlink, unwatch via absolute path.
    std::os::unix::fs::symlink(&real_dir, &link_dir).expect("recreate symlink");
    let (mut stream_2, _stop_2) = watcher
        .watch_stream("${dataDir}/link", &sys)
        .expect("watch placeholder link");
    assert_eq!(watcher.watched_paths(), vec!["${dataDir}/link".to_owned()]);
    std::fs::remove_file(&link_dir).expect("remove symlink 2");

    watcher
        .unwatch(link_abs, sys)
        .expect("unwatch absolute deleted link");
    assert!(
        watcher.watched_paths().is_empty(),
        "unwatch absolute path must remove deleted-symlink watch: {:?}",
        watcher.watched_paths()
    );
    assert!(stream_2.is_cancelled());
    std::fs::write(real_dir.join("after_unwatch_2.txt"), b"nope").expect("write real 2");
    assert!(rt.block_on(stream_2.recv()).is_none());

    watcher.close();
}

#[test]
fn pending_callback_future_exits_immediately_on_stop_unwatch_and_close() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);

    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(0),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .expect("tokio multi_thread runtime");

    for mode in ["stop", "unwatch", "close"] {
        let (mut stream, stop_handle) = watcher.watch_stream(&root_str, &sys).expect("watch_stream");
        let trigger = root.join(format!("pending_cb_{mode}.txt"));
        std::fs::write(&trigger, b"trigger").expect("write trigger");

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let task = rt.spawn(async move {
            let Some(_batch) = stream.recv().await else {
                return false;
            };
            let _ = entered_tx.send(());
            // Simulate an unresolved JS Promise returned from a listener callback.
            stream.race_cancel(std::future::pending::<()>()).await.is_none()
        });

        rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(3), entered_rx)
                .await
                .expect("callback entered")
                .expect("oneshot ok");
        });

        let start = Instant::now();
        match mode {
            "stop" => drop(stop_handle),
            "unwatch" => watcher.unwatch(root_str.clone(), sys.clone()).expect("unwatch"),
            "close" => watcher.close(),
            _ => unreachable!(),
        }

        let exited_by_cancel = rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .expect("task must exit immediately without waiting for unresolved Promise")
                .expect("task join ok")
        });
        assert!(exited_by_cancel, "mode={mode}: race_cancel must return None on cancellation");
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "mode={mode}: cancellation took too long: {:?}",
            start.elapsed()
        );
    }
}

#[test]
fn custom_glob_patterns_preserve_leading_and_trailing_spaces() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);

    // Pure-whitespace glob pattern is still rejected as EINVAL.
    let blank_err = WatchFilter::new(root.clone(), false, &["   ".to_owned()], &[])
        .expect_err("whitespace-only glob must be rejected");
    assert_eq!(blank_err.code(), "EINVAL");

    // 1. includePatterns: [" report.txt"] matches ONLY `" report.txt"`, not `"report.txt"`.
    let mut inc_watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: Some(vec![" report.txt".to_owned()]),
        }),
        sys.clone(),
    )
    .expect("inc watcher");
    let (mut rx_inc, _stop_inc) = inc_watcher.watch_channel(&root_str, &sys).expect("watch inc");

    let leading_space = root.join(" report.txt");
    let plain = root.join("report.txt");
    std::fs::write(&plain, b"plain").expect("write report.txt");
    std::fs::write(&leading_space, b"leading").expect("write ' report.txt'");

    let inc_events = collect_events_until(&mut rx_inc, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &leading_space)
    });
    let inc_extra = drain_quiet(&mut rx_inc, Duration::from_millis(100));
    let inc_all: Vec<FileEvent> = inc_events.into_iter().chain(inc_extra).collect();
    assert!(
        has_exact_path_event(&inc_all, WatchEventKind::Created, &leading_space),
        "leading-space file must match includePatterns, got: {inc_all:?}"
    );
    assert!(
        !has_exact_path_event(&inc_all, WatchEventKind::Created, &plain),
        "plain report.txt must not match ' report.txt', got: {inc_all:?}"
    );
    inc_watcher.close();

    // 2. ignorePatterns: [" report.txt"] excludes ONLY `" report.txt"`, allowing `"report.txt"`.
    let mut ign_watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: Some(vec![" report.txt".to_owned()]),
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("ign watcher");
    let (mut rx_ign, _stop_ign) = ign_watcher.watch_channel(&root_str, &sys).expect("watch ign");

    std::fs::write(&leading_space, b"leading 2").expect("modify ' report.txt'");
    std::fs::write(&plain, b"plain 2").expect("modify report.txt");

    let ign_events = collect_events_until(&mut rx_ign, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Modified, &plain)
    });
    let ign_extra = drain_quiet(&mut rx_ign, Duration::from_millis(100));
    let ign_all: Vec<FileEvent> = ign_events.into_iter().chain(ign_extra).collect();
    assert!(
        has_exact_path_event(&ign_all, WatchEventKind::Modified, &plain),
        "plain report.txt must not be excluded by ignorePatterns [' report.txt'], got: {ign_all:?}"
    );
    assert!(
        !ign_all
            .iter()
            .any(|ev| ev.paths.iter().any(|p| Path::new(p) == leading_space)),
        "leading-space file must be excluded by ignorePatterns [' report.txt'], got: {ign_all:?}"
    );
    ign_watcher.close();

    // 3. Trailing space filenames on Unix.
    #[cfg(unix)]
    {
        let trailing_space = root.join("report.txt ");
        let filter = WatchFilter::new(root.clone(), false, &[], &["report.txt ".to_owned()])
            .expect("trailing space filter");
        assert!(filter.should_emit(&trailing_space));
        assert!(!filter.should_emit(&plain));
    }
}

#[test]
fn closed_watcher_rejects_watch_before_path_checks_or_os_registration() {
    let allowed = tempfile::tempdir().expect("allowed tempdir");
    let outside = tempfile::tempdir().expect("outside tempdir");
    let allowed_root = std::fs::canonicalize(allowed.path()).expect("canon allowed");
    let outside_root = std::fs::canonicalize(outside.path()).expect("canon outside");
    let allowed_str = allowed_root.to_string_lossy().into_owned();
    let missing_str = allowed_root.join("does_not_exist").to_string_lossy().into_owned();
    let outside_str = outside_root.to_string_lossy().into_owned();

    let sys = make_system(vec![allowed_str.clone()], None);
    let mut watcher = FileWatcher::new(None, sys.clone()).expect("new FileWatcher");
    watcher.close();
    assert!(watcher.is_closed());

    for candidate in [&allowed_str, &missing_str, &outside_str] {
        let ch_err = watcher
            .watch_channel(candidate, &sys)
            .expect_err("closed watcher watch_channel must return Closed");
        assert_eq!(ch_err, WatcherError::Closed);
        assert_eq!(ch_err.code(), "ERR_WATCHER_CLOSED");

        let st_err = watcher
            .watch_stream(candidate, &sys)
            .expect_err("closed watcher watch_stream must return Closed");
        assert_eq!(st_err, WatcherError::Closed);
        assert_eq!(st_err.code(), "ERR_WATCHER_CLOSED");
    }
    assert!(watcher.watched_paths().is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn close_and_unwatch_cancel_unread_terminal_batch_after_move_self() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str], None);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");

    let wait_until_empty = |watcher: &FileWatcher| {
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            if watcher.watched_paths().is_empty() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        watcher.watched_paths().is_empty()
    };

    // 1. Control group: without explicit cancellation, unread terminal Renamed batch is delivered before EOF.
    let ctrl_file = root.join("ctrl.txt");
    std::fs::write(&ctrl_file, b"ctrl").expect("write ctrl.txt");
    let ctrl_str = ctrl_file.to_string_lossy().into_owned();
    let mut ctrl_watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(15),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("ctrl watcher");
    let (mut ctrl_stream, _ctrl_stop) = ctrl_watcher.watch_stream(&ctrl_str, &sys).expect("watch ctrl");
    std::fs::rename(&ctrl_file, root.join("ctrl_moved.txt")).expect("rename ctrl");
    assert!(wait_until_empty(&ctrl_watcher), "watched_paths must clear after MOVE_SELF");
    let first = rt
        .block_on(ctrl_stream.recv())
        .expect("control must receive terminal Renamed batch");
    assert!(
        has_exact_path_event(&first, WatchEventKind::Renamed, &ctrl_file),
        "expected Renamed(ctrl.txt), got: {first:?}"
    );
    assert!(rt.block_on(ctrl_stream.recv()).is_none(), "expected EOF after terminal batch");
    ctrl_watcher.close();

    // 2. unwatch() after watched_paths() cleared still cancels unread terminal batch.
    let unwatch_file = root.join("unwatch_term.txt");
    std::fs::write(&unwatch_file, b"u").expect("write unwatch_term.txt");
    let unwatch_str = unwatch_file.to_string_lossy().into_owned();
    let mut unwatch_watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(15),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("unwatch watcher");
    let (mut unwatch_stream, _unwatch_stop) = unwatch_watcher
        .watch_stream(&unwatch_str, &sys)
        .expect("watch unwatch_term");
    std::fs::rename(&unwatch_file, root.join("unwatch_moved.txt")).expect("rename unwatch_term");
    assert!(wait_until_empty(&unwatch_watcher));
    unwatch_watcher
        .unwatch(unwatch_str, sys.clone())
        .expect("unwatch after MOVE_SELF");
    assert!(unwatch_stream.is_cancelled());
    assert!(
        rt.block_on(unwatch_stream.recv()).is_none(),
        "unwatch() must suppress unread terminal batch"
    );
    unwatch_watcher.close();

    // 3. close() after watched_paths() cleared still cancels unread terminal batch.
    let close_file = root.join("close_term.txt");
    std::fs::write(&close_file, b"c").expect("write close_term.txt");
    let close_str = close_file.to_string_lossy().into_owned();
    let mut close_watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(15),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("close watcher");
    let (mut close_stream, _close_stop) = close_watcher
        .watch_stream(&close_str, &sys)
        .expect("watch close_term");
    std::fs::rename(&close_file, root.join("close_moved.txt")).expect("rename close_term");
    assert!(wait_until_empty(&close_watcher));
    close_watcher.close();
    assert!(close_stream.is_cancelled());
    assert!(
        rt.block_on(close_stream.recv()).is_none(),
        "close() must suppress unread terminal batch"
    );
}

#[cfg(unix)]
#[test]
fn unwatch_matches_deleted_intermediate_symlink_across_placeholder_and_absolute() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data_dir = std::fs::canonicalize(dir.path()).expect("canon data_dir");
    let real_sub = data_dir.join("real").join("sub");
    let link_dir = data_dir.join("link");
    std::fs::create_dir_all(&real_sub).expect("create real/sub");
    std::os::unix::fs::symlink(data_dir.join("real"), &link_dir).expect("symlink link -> real");

    let link_sub_abs = link_dir.join("sub").to_string_lossy().into_owned();
    let sys = make_system(vec!["${dataDir}".to_owned()], Some(data_dir.clone()));
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");

    // 1. Register via absolute path through intermediate symlink, remove symlink, unwatch via `${dataDir}/link/sub`.
    let (mut stream_1, _stop_1) = watcher
        .watch_stream(&link_sub_abs, &sys)
        .expect("watch /data/link/sub");
    assert_eq!(watcher.watched_paths(), vec![link_sub_abs.clone()]);
    std::fs::remove_file(&link_dir).expect("remove intermediate symlink 1");

    watcher
        .unwatch("${dataDir}/link/sub".to_owned(), sys.clone())
        .expect("unwatch ${dataDir}/link/sub");
    assert!(
        watcher.watched_paths().is_empty(),
        "placeholder unwatch must match deleted intermediate symlink: {:?}",
        watcher.watched_paths()
    );
    assert!(stream_1.is_cancelled());
    std::fs::write(real_sub.join("after_1.txt"), b"nope").expect("write real/sub/after_1.txt");
    assert!(rt.block_on(stream_1.recv()).is_none());

    // 2. Reverse order: register via `${dataDir}/link/sub`, remove symlink, unwatch via absolute path.
    std::os::unix::fs::symlink(data_dir.join("real"), &link_dir).expect("recreate intermediate symlink");
    let (mut stream_2, _stop_2) = watcher
        .watch_stream("${dataDir}/link/sub", &sys)
        .expect("watch ${dataDir}/link/sub");
    assert_eq!(watcher.watched_paths(), vec!["${dataDir}/link/sub".to_owned()]);
    std::fs::remove_file(&link_dir).expect("remove intermediate symlink 2");

    watcher
        .unwatch(link_sub_abs, sys)
        .expect("unwatch /data/link/sub");
    assert!(
        watcher.watched_paths().is_empty(),
        "absolute unwatch must match deleted intermediate symlink: {:?}",
        watcher.watched_paths()
    );
    assert!(stream_2.is_cancelled());
    std::fs::write(real_sub.join("after_2.txt"), b"nope").expect("write real/sub/after_2.txt");
    assert!(rt.block_on(stream_2.recv()).is_none());

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn directory_rename_migrates_cached_child_types_for_out_of_tree_move() {
    // Place watched root and outside staging dir under the same parent tempdir so
    // `std::fs::rename` stays on the same filesystem without EXDEV.
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir(&outside).expect("create outside");

    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    // Pre-create regular file `a/build` AND real directory `c/build/` before watching.
    let dir_a = root.join("a");
    let dir_b = root.join("b");
    let dir_c = root.join("c");
    let dir_d = root.join("d");
    std::fs::create_dir(&dir_a).expect("create a");
    std::fs::write(dir_a.join("build"), b"regular file inside a").expect("write a/build");
    std::fs::create_dir_all(dir_c.join("build")).expect("create c/build/");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // 1. Rename directory `a` -> `b`, then move regular file `b/build` out of the watched tree.
    std::fs::rename(&dir_a, &dir_b).expect("rename a -> b");
    let a_str = dir_a.to_string_lossy().into_owned();
    let b_str = dir_b.to_string_lossy().into_owned();
    let dir_ren = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths == vec![a_str.clone(), b_str.clone()])
    });
    assert!(
        dir_ren
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths == vec![a_str.clone(), b_str.clone()]),
        "expected Renamed([a, b]), got: {dir_ren:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    let b_build = dir_b.join("build");
    let b_build_str = b_build.to_string_lossy().into_owned();
    std::fs::rename(&b_build, outside.join("moved_file_build")).expect("move b/build out of tree");
    let file_out = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &b_build_str))
    });
    assert!(
        file_out
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &b_build_str)),
        "regular file `b/build` moved out of tree must not be filtered by `build/`, got: {file_out:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    // 2. Rename directory `c` -> `d`, then move real directory `d/build/` out of tree: must stay filtered.
    std::fs::rename(&dir_c, &dir_d).expect("rename c -> d");
    let c_str = dir_c.to_string_lossy().into_owned();
    let d_str = dir_d.to_string_lossy().into_owned();
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths == vec![c_str.clone(), d_str.clone()])
    });
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    let d_build = dir_d.join("build");
    let d_build_str = d_build.to_string_lossy().into_owned();
    std::fs::rename(&d_build, outside.join("moved_dir_build")).expect("move d/build/ out of tree");
    let sentinel = root.join("sentinel_after_dir_move.txt");
    std::fs::write(&sentinel, b"done").expect("write sentinel");
    let after = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &sentinel)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = after.into_iter().chain(extra).collect();
    assert!(has_event_for(&combined, WatchEventKind::Created, &sentinel));
    assert!(
        !combined
            .iter()
            .any(|ev| ev.paths.iter().any(|p| p == &d_build_str)),
        "real directory `d/build/` moved out of tree must remain ignored by `build/`, got: {combined:?}"
    );

    watcher.close();
}

#[test]
fn dropping_receiver_releases_os_watch_and_clears_watched_paths() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);

    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(20),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let (rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");
    assert_eq!(watcher.watched_paths(), vec![root_str.clone()]);

    // Drop the receiver while keeping both `FileWatcher` and `Stop` alive.
    drop(rx);
    std::fs::write(root.join("trigger_disconnect.txt"), b"x").expect("write trigger");

    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline && !watcher.watched_paths().is_empty() {
        std::thread::sleep(Duration::from_millis(15));
    }
    assert!(
        watcher.watched_paths().is_empty(),
        "dropping receiver should release watch and clear watched_paths, remaining: {:?}",
        watcher.watched_paths()
    );

    // Re-registering on the same directory works cleanly.
    let (mut rx2, _stop2) = watcher.watch_channel(&root_str, &sys).expect("re-watch root");
    let fresh = root.join("after_reregister.txt");
    std::fs::write(&fresh, b"fresh").expect("write fresh");
    let events = collect_events_until(&mut rx2, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &fresh)
    });
    assert!(
        has_event_for(&events, WatchEventKind::Created, &fresh),
        "re-registered watch must receive fresh events, got: {events:?}"
    );

    watcher.close();
}

#[cfg(unix)]
#[test]
fn symlink_gitignore_is_not_followed_while_regular_gitignore_is_applied() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let rules = root.join("rules.txt");
    let gitignore = root.join(".gitignore");
    std::fs::write(&rules, "*.rs\n").expect("write rules.txt");
    std::os::unix::fs::symlink(&rules, &gitignore).expect("symlink .gitignore -> rules.txt");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // 1. Symlink `.gitignore` must NOT be followed: `main.rs` is emitted.
    let main_rs = root.join("main.rs");
    std::fs::write(&main_rs, b"fn main() {}").expect("write main.rs");
    let emitted = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &main_rs)
    });
    assert!(
        has_event_for(&emitted, WatchEventKind::Created, &main_rs),
        "symlink .gitignore must not filter main.rs, got: {emitted:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    // 2. Replace symlink with a regular `.gitignore` file: `ignored.rs` is filtered while `keep.txt` is emitted.
    std::fs::remove_file(&gitignore).expect("remove symlink .gitignore");
    std::fs::write(&gitignore, "*.rs\n").expect("write regular .gitignore");
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    let ignored_rs = root.join("ignored.rs");
    let keep_txt = root.join("keep.txt");
    std::fs::write(&ignored_rs, b"fn ignored() {}").expect("write ignored.rs");
    std::fs::write(&keep_txt, b"keep").expect("write keep.txt");

    let after = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &keep_txt)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = after.into_iter().chain(extra).collect();
    assert!(has_event_for(&combined, WatchEventKind::Created, &keep_txt));
    assert!(
        !combined
            .iter()
            .any(|ev| ev.paths.iter().any(|p| p.ends_with("ignored.rs"))),
        "regular .gitignore must filter ignored.rs, got: {combined:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn hard_link_rename_does_not_falsely_terminate_direct_file_watch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let link_a = root.join("a.txt");
    let link_b = root.join("b.txt");
    let link_c = root.join("c.txt");
    std::fs::write(&link_a, b"shared inode").expect("write a.txt");
    std::fs::hard_link(&link_a, &link_b).expect("hard_link a.txt -> b.txt");

    let root_str = root.to_string_lossy().into_owned();
    let link_a_str = link_a.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str], None);

    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let (mut stream, _stop) = watcher.watch_stream(&link_a_str, &sys).expect("watch a.txt");
    assert_eq!(watcher.watched_paths(), vec![link_a_str.clone()]);

    // Renaming sibling hard link `b.txt` -> `c.txt` fires FS_MOVE_SELF on the shared inode,
    // but `a.txt` still exists with the same (dev, ino) so watch must stay alive without Renamed(a.txt).
    std::fs::rename(&link_b, &link_c).expect("rename b.txt -> c.txt");
    let quiet = recv_stream_until(&mut stream, Duration::from_millis(150), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &link_a)
    });
    assert!(
        !has_exact_path_event(&quiet, WatchEventKind::Renamed, &link_a),
        "renaming sibling hard link must not emit spurious Renamed(a.txt): {quiet:?}"
    );
    assert_eq!(
        watcher.watched_paths(),
        vec![link_a_str.clone()],
        "watch on a.txt must remain active after sibling hard-link rename"
    );

    // Subsequent writes to `a.txt` still deliver Modified events.
    std::fs::write(&link_a, b"still watched").expect("modify a.txt");
    let modified = recv_stream_until(&mut stream, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Modified, &link_a)
    });
    assert!(
        has_exact_path_event(&modified, WatchEventKind::Modified, &link_a),
        "expected Modified(a.txt) after sibling hard-link rename, got: {modified:?}"
    );

    // Control: genuinely moving `a.txt` itself terminates the watch with Renamed(a.txt) + EOF.
    std::fs::rename(&link_a, root.join("a_moved.txt")).expect("rename a.txt -> a_moved.txt");
    let moved = recv_stream_until(&mut stream, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &link_a)
    });
    assert!(
        has_exact_path_event(&moved, WatchEventKind::Renamed, &link_a),
        "genuinely moving a.txt must emit Renamed(a.txt), got: {moved:?}"
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");
    let eof = rt.block_on(async { tokio::time::timeout(Duration::from_secs(2), stream.recv()).await });
    assert!(matches!(eof, Ok(None)), "expected EOF after real move, got: {eof:?}");
    assert!(watcher.watched_paths().is_empty());

    watcher.close();
}

#[test]
fn single_file_watch_skips_unauthorized_sibling_ignore_files_but_applies_authorized() {
    for ignore_name in [".gitignore", ".ignore"] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
        let main_rs = root.join("main.rs");
        std::fs::write(&main_rs, b"fn main() {}\n").expect("write main.rs");
        std::fs::write(root.join(ignore_name), "*.rs\n").expect("write sibling ignore file");

        let root_str = root.to_string_lossy().into_owned();
        let main_str = main_rs.to_string_lossy().into_owned();

        // 1. Grant ONLY `main.rs`: sibling `.gitignore`/`.ignore` is unauthorized and must not be loaded.
        let file_only_sys = make_system(vec![main_str.clone()], None);
        let mut file_watcher = FileWatcher::new(
            Some(WatchOptions {
                recursive: Some(false),
                debounce_ms: Some(25),
                respect_gitignore: Some(true),
                ignore_patterns: None,
                include_patterns: None,
            }),
            file_only_sys.clone(),
        )
        .expect("file_only watcher");
        let (mut rx_file, _stop_file) = file_watcher
            .watch_channel(&main_str, &file_only_sys)
            .expect("watch main.rs");

        std::fs::write(&main_rs, b"fn main() { let _ = 1; }\n").expect("modify main.rs 1");
        let emitted = collect_events_until(&mut rx_file, Duration::from_secs(3), |evs| {
            has_exact_path_event(evs, WatchEventKind::Modified, &main_rs)
        });
        assert!(
            has_exact_path_event(&emitted, WatchEventKind::Modified, &main_rs),
            "{ignore_name}: unauthorized sibling ignore file must not suppress single-file watch: {emitted:?}"
        );
        file_watcher.close();

        // 2. Grant the entire parent directory: sibling ignore file IS authorized and filters `main.rs`.
        let dir_sys = make_system(vec![root_str], None);
        let mut dir_watcher = FileWatcher::new(
            Some(WatchOptions {
                recursive: Some(false),
                debounce_ms: Some(25),
                respect_gitignore: Some(true),
                ignore_patterns: None,
                include_patterns: None,
            }),
            dir_sys.clone(),
        )
        .expect("dir watcher");
        let (mut rx_dir, _stop_dir) = dir_watcher
            .watch_channel(&main_str, &dir_sys)
            .expect("watch main.rs with dir grant");

        std::fs::write(&main_rs, b"fn main() { let _ = 2; }\n").expect("modify main.rs 2");
        let filtered = drain_quiet(&mut rx_dir, Duration::from_millis(150));
        assert!(
            !has_exact_path_event(&filtered, WatchEventKind::Modified, &main_rs),
            "{ignore_name}: authorized sibling ignore file should filter main.rs: {filtered:?}"
        );
        dir_watcher.close();
    }
}

#[cfg(unix)]
#[test]
fn moved_in_external_directory_preserves_child_file_types_on_out_of_tree_move() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    // Prepare external directories BEFORE watching: one containing plain file `build`,
    // one containing real directory `build/`.
    let ext_file_dir = outside.join("incoming_file");
    let ext_dir_dir = outside.join("incoming_dir");
    std::fs::create_dir(&ext_file_dir).expect("create incoming_file");
    std::fs::write(ext_file_dir.join("build"), b"plain file").expect("write incoming_file/build");
    std::fs::create_dir_all(ext_dir_dir.join("build")).expect("create incoming_dir/build/");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // 1. Move `incoming_file/` into watched tree, verify subwatch via sentinel, then move `build` out.
    let in_file_dir = root.join("incoming_file");
    std::fs::rename(&ext_file_dir, &in_file_dir).expect("move incoming_file into root");
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &in_file_dir)
    });
    let probe_1 = in_file_dir.join("probe.txt");
    std::fs::write(&probe_1, b"probe").expect("write probe");
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &probe_1)
    });
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    let in_build_file = in_file_dir.join("build");
    let in_build_file_str = in_build_file.to_string_lossy().into_owned();
    std::fs::rename(&in_build_file, outside.join("moved_out_file")).expect("move plain build out");
    let moved_file = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &in_build_file_str))
    });
    assert!(
        moved_file
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &in_build_file_str)),
        "plain file `incoming_file/build` moved out of tree must be delivered, got: {moved_file:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    // 2. Control: move `incoming_dir/` (containing real dir `build/`) in, then move `build/` out.
    let in_dir_dir = root.join("incoming_dir");
    std::fs::rename(&ext_dir_dir, &in_dir_dir).expect("move incoming_dir into root");
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &in_dir_dir)
    });
    let probe_2 = in_dir_dir.join("probe2.txt");
    std::fs::write(&probe_2, b"probe2").expect("write probe2");
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &probe_2)
    });
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    let in_build_dir = in_dir_dir.join("build");
    let in_build_dir_str = in_build_dir.to_string_lossy().into_owned();
    std::fs::rename(&in_build_dir, outside.join("moved_out_dir")).expect("move dir build/ out");
    let sentinel = root.join("done_moved_in.txt");
    std::fs::write(&sentinel, b"done").expect("write sentinel");
    let after = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &sentinel)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = after.into_iter().chain(extra).collect();
    assert!(has_event_for(&combined, WatchEventKind::Created, &sentinel));
    assert!(
        !combined
            .iter()
            .any(|ev| ev.paths.iter().any(|p| p == &in_build_dir_str)),
        "real dir `incoming_dir/build/` moved out of tree must remain filtered, got: {combined:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn saturated_path_type_tracker_preserves_dir_rule_sensitive_files_and_filters_dirs() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    // Pre-populate > 32,768 plain files in a subdirectory to saturate general PathTypeTracker cache.
    // Use non-recursive watch on `root`? No: recursive watch seeds subdirs; 64 subdirs x 513 files = 32,832.
    let bulk = root.join("bulk");
    std::fs::create_dir(&bulk).expect("create bulk");
    for d in 0..64u32 {
        let sub = bulk.join(format!("d{d:02}"));
        std::fs::create_dir(&sub).expect("create bulk sub");
        for f in 0..513u32 {
            std::fs::File::create(sub.join(format!("f{f:03}"))).expect("create bulk file");
        }
    }

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // 1. Create and move out plain file `build` while general cache is saturated.
    let build_path = root.join("build");
    let build_str = build_path.to_string_lossy().into_owned();
    std::fs::write(&build_path, b"plain build").expect("create plain build");
    let created = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &build_path)
    });
    assert!(has_exact_path_event(&created, WatchEventKind::Created, &build_path));
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    std::fs::rename(&build_path, outside.join("moved_build_file")).expect("move build out");
    let moved = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &build_str))
            || has_exact_path_event(evs, WatchEventKind::Rescan, &root)
    });
    assert!(
        moved
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &build_str))
            || has_exact_path_event(&moved, WatchEventKind::Rescan, &root),
        "saturated cache must preserve plain file `build` move or emit Rescan, got: {moved:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    // 2. Real directory `build/` created and moved out stays filtered.
    std::fs::create_dir(&build_path).expect("create dir build/");
    std::fs::rename(&build_path, outside.join("moved_build_dir")).expect("move dir build/ out");
    let sentinel = root.join("after_saturated.txt");
    std::fs::write(&sentinel, b"done").expect("write sentinel");
    let after = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &sentinel)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = after.into_iter().chain(extra).collect();
    assert!(has_event_for(&combined, WatchEventKind::Created, &sentinel));
    assert!(
        !combined.iter().any(|ev| ev.paths.iter().any(|p| p == &build_str)),
        "real dir `build/` must stay ignored even when cache is saturated, got: {combined:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn rapid_file_move_out_and_directory_reuse_at_same_path_preserves_pre_event_type() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(root.join(".gitignore"), "build/\nbuild2/\n").expect("write .gitignore");

    // Pre-create plain file `build` and real directory `build2/`.
    let build_file = root.join("build");
    let build2_dir = root.join("build2");
    std::fs::write(&build_file, b"plain").expect("write build");
    std::fs::create_dir(&build2_dir).expect("create build2/");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(40),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // 1. Move plain file `build` out AND immediately create directory `build/` at the same path.
    std::fs::rename(&build_file, outside.join("reused_file")).expect("move build out");
    std::fs::create_dir(&build_file).expect("immediately reuse path as dir build/");

    let build_str = build_file.to_string_lossy().into_owned();
    let events_1 = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &build_str))
    });
    assert!(
        events_1
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &build_str)),
        "plain file `build` move-out must use pre-event cache even when path is immediately reused as dir: {events_1:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    // 2. Reverse: move real dir `build2/` out AND immediately create plain file `build2` at same path.
    std::fs::rename(&build2_dir, outside.join("reused_dir")).expect("move build2/ out");
    std::fs::write(&build2_dir, b"new plain file").expect("immediately reuse path as file build2");

    let build2_str = build2_dir.to_string_lossy().into_owned();
    let events_2 = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Created && ev.paths.iter().any(|p| p == &build2_str))
    });
    let extra_2 = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined_2: Vec<FileEvent> = events_2.into_iter().chain(extra_2).collect();
    assert!(
        combined_2
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Created && ev.paths.iter().any(|p| p == &build2_str)),
        "newly created plain file `build2` should emit Created, got: {combined_2:?}"
    );
    assert!(
        !combined_2
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &build2_str)),
        "moved-out real dir `build2/` must stay filtered even when path is immediately reused as file: {combined_2:?}"
    );

    watcher.close();
}

#[test]
fn dropping_receiver_while_idle_or_only_filtered_events_clears_watched_paths() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);

    // 1. Idle directory: drop both watch_channel and watch_stream receivers without touching any files.
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(10_000),
            respect_gitignore: Some(false),
            ignore_patterns: Some(vec!["*.ignored".to_owned()]),
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let (rx, _stop_ch) = watcher.watch_channel(&root_str, &sys).expect("watch_channel");
    let (stream, _stop_st) = watcher.watch_stream(&root_str, &sys).expect("watch_stream");
    assert_eq!(watcher.watched_paths().len(), 2);

    drop(rx);
    drop(stream);

    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline && !watcher.watched_paths().is_empty() {
        std::thread::sleep(Duration::from_millis(15));
    }
    assert!(
        watcher.watched_paths().is_empty(),
        "dropping receivers on idle watch must clear watched_paths promptly, remaining: {:?}",
        watcher.watched_paths()
    );

    // 2. Only filtered events occurring while receiver is dropped and debounce window is very long.
    let (stream_2, _stop_2) = watcher.watch_stream(&root_str, &sys).expect("watch_stream 2");
    assert_eq!(watcher.watched_paths().len(), 1);
    drop(stream_2);
    for i in 0..5 {
        std::fs::write(root.join(format!("noise_{i}.ignored")), b"ignored").expect("write ignored");
    }

    let deadline_2 = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline_2 && !watcher.watched_paths().is_empty() {
        std::thread::sleep(Duration::from_millis(15));
    }
    assert!(
        watcher.watched_paths().is_empty(),
        "dropping receiver with only filtered events must still clear watched_paths, remaining: {:?}",
        watcher.watched_paths()
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn unlinking_hard_linked_watched_file_emits_removed_and_terminates_while_sibling_unlink_keeps_watching() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str], None);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");

    // 1. Unlink watched hard link `a.txt` while sibling `b.txt` remains:
    //    must emit `Removed(a.txt)`, terminate with EOF, clear `watched_paths()`, and ignore edits to `b.txt`.
    let link_a = root.join("unlink_a.txt");
    let link_b = root.join("unlink_b.txt");
    std::fs::write(&link_a, b"shared").expect("write unlink_a.txt");
    std::fs::hard_link(&link_a, &link_b).expect("hard_link unlink_a -> unlink_b");

    let link_a_str = link_a.to_string_lossy().into_owned();
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let (mut stream, _stop) = watcher.watch_stream(&link_a_str, &sys).expect("watch unlink_a");
    std::fs::remove_file(&link_a).expect("unlink watched hard link a.txt");

    let removed = recv_stream_until(&mut stream, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Removed, &link_a)
    });
    assert!(
        has_exact_path_event(&removed, WatchEventKind::Removed, &link_a),
        "expected Removed(unlink_a.txt) after unlinking hard-linked watched file, got: {removed:?}"
    );
    let eof = rt.block_on(async { tokio::time::timeout(Duration::from_secs(2), stream.recv()).await });
    assert!(matches!(eof, Ok(None)), "expected EOF after unlink, got: {eof:?}");
    assert!(watcher.watched_paths().is_empty());

    // Editing remaining hard link `b.txt` or recreating `a.txt` must not emit on old watch.
    std::fs::write(&link_b, b"edited b").expect("edit b.txt");
    std::fs::write(&link_a, b"recreated a").expect("recreate a.txt");
    assert!(rt.block_on(stream.recv()).is_none());

    // 2. Control: unlink non-watched sibling `y.txt` while watching `x.txt` -> watch stays active.
    let link_x = root.join("keep_x.txt");
    let link_y = root.join("drop_y.txt");
    std::fs::write(&link_x, b"keep").expect("write keep_x.txt");
    std::fs::hard_link(&link_x, &link_y).expect("hard_link keep_x -> drop_y");
    let link_x_str = link_x.to_string_lossy().into_owned();
    let (mut stream_x, _stop_x) = watcher.watch_stream(&link_x_str, &sys).expect("watch keep_x");

    std::fs::remove_file(&link_y).expect("unlink sibling y.txt");
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(watcher.watched_paths(), vec![link_x_str]);

    std::fs::write(&link_x, b"still alive").expect("modify keep_x.txt");
    let modified = recv_stream_until(&mut stream_x, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Modified, &link_x)
    });
    assert!(
        has_exact_path_event(&modified, WatchEventKind::Modified, &link_x),
        "unlinking non-watched sibling must not terminate watch on x.txt, got: {modified:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn ancestor_directory_rename_and_recreate_stops_stale_directory_watch() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let parent = outer_canon.join("parent");
    let moved_parent = outer_canon.join("moved_parent");
    let work = parent.join("work");
    std::fs::create_dir_all(&work).expect("create parent/work");

    let work_str = work.to_string_lossy().into_owned();
    let sys = make_system(vec![outer_canon.to_string_lossy().into_owned()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let (mut stream, _stop) = watcher.watch_stream(&work_str, &sys).expect("watch parent/work");
    assert_eq!(watcher.watched_paths(), vec![work_str.clone()]);

    // Rename ancestor `parent` -> `moved_parent` and recreate `parent/work`.
    std::fs::rename(&parent, &moved_parent).expect("rename ancestor parent");
    std::fs::create_dir_all(&work).expect("recreate parent/work");

    // Write unique file into the MOVED old directory; old watch must NOT deliver `parent/work/stale_leak.txt`,
    // and must emit terminal `Rescan` + EOF + clear `watched_paths()`.
    std::fs::write(moved_parent.join("work").join("stale_leak.txt"), b"stale").expect("write stale");
    let events = recv_stream_until(&mut stream, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Rescan, &work)
    });
    assert!(
        has_exact_path_event(&events, WatchEventKind::Rescan, &work),
        "expected terminal Rescan on ancestor rename+recreate, got: {events:?}"
    );
    assert!(
        !events
            .iter()
            .any(|ev| ev.paths.iter().any(|p| p.contains("stale_leak.txt"))),
        "stale event from moved directory leaked under recreated path: {events:?}"
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");
    let eof = rt.block_on(async { tokio::time::timeout(Duration::from_secs(2), stream.recv()).await });
    assert!(matches!(eof, Ok(None)), "expected EOF after stale dir detection, got: {eof:?}");
    assert!(watcher.watched_paths().is_empty());

    // Re-registering on the recreated `parent/work` receives events for the new directory.
    let (mut stream_new, _stop_new) = watcher
        .watch_stream(&work_str, &sys)
        .expect("re-watch parent/work");
    let fresh = work.join("fresh_new_dir.txt");
    std::fs::write(&fresh, b"fresh").expect("write fresh");
    let fresh_events = recv_stream_until(&mut stream_new, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &fresh)
    });
    assert!(
        has_event_for(&fresh_events, WatchEventKind::Created, &fresh),
        "re-registered watch must observe new recreated directory, got: {fresh_events:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn queued_modify_before_move_out_and_dir_reuse_preserves_cached_file_type() {
    use std::os::unix::fs::PermissionsExt;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(root.join(".gitignore"), "build/\nbuild2/\n").expect("write .gitignore");

    let build_file = root.join("build");
    let build2_dir = root.join("build2");
    std::fs::write(&build_file, b"initial").expect("write build");
    std::fs::create_dir(&build2_dir).expect("create build2/");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(40),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // 1. Modify plain file `build`, move it out, and immediately create dir `build/` at same path.
    std::fs::write(&build_file, b"modified before move").expect("modify build");
    std::fs::rename(&build_file, outside.join("moved_modified_file")).expect("move build out");
    std::fs::create_dir(&build_file).expect("reuse build as dir");

    let build_str = build_file.to_string_lossy().into_owned();
    let events_1 = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &build_str))
    });
    assert!(
        events_1
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &build_str)),
        "queued modify must not overwrite cached file type before RenameMode::From: {events_1:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    // 2. Reverse: metadata-modify real dir `build2/`, move it out, and immediately create plain file `build2`.
    std::fs::set_permissions(&build2_dir, std::fs::Permissions::from_mode(0o750)).expect("chmod build2");
    std::fs::rename(&build2_dir, outside.join("moved_modified_dir")).expect("move build2/ out");
    std::fs::write(&build2_dir, b"new plain file").expect("reuse build2 as file");

    let build2_str = build2_dir.to_string_lossy().into_owned();
    let events_2 = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Created && ev.paths.iter().any(|p| p == &build2_str))
    });
    let extra_2 = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined_2: Vec<FileEvent> = events_2.into_iter().chain(extra_2).collect();
    assert!(
        combined_2
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Created && ev.paths.iter().any(|p| p == &build2_str)),
        "reused plain file `build2` should emit Created, got: {combined_2:?}"
    );
    assert!(
        !combined_2
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &build2_str)),
        "moved real dir `build2/` must stay filtered even after queued metadata modify: {combined_2:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn saturated_cache_clears_stale_last_moved_from_on_uncached_dir_rename() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    // Pre-create plain file `p` at root level and saturate general cache with > 32,768 files.
    let path_p = root.join("p");
    std::fs::write(&path_p, b"plain p").expect("write p");
    let bulk = root.join("bulk");
    std::fs::create_dir(&bulk).expect("create bulk");
    for d in 0..64u32 {
        let sub = bulk.join(format!("d{d:02}"));
        std::fs::create_dir(&sub).expect("create bulk sub");
        for f in 0..513u32 {
            std::fs::File::create(sub.join(format!("f{f:03}"))).expect("create bulk file");
        }
    }

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // 1. Move plain file `p` out of tree (leaves `last_moved_from = Some((p, false))` if previously cached).
    let p_str = path_p.to_string_lossy().into_owned();
    std::fs::rename(&path_p, outside.join("p_out")).expect("move p out");
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &p_str))
    });
    let _ = drain_quiet(&mut rx, Duration::from_millis(60));

    // 2. Create filler file to occupy any freed general cache slot, then create directory `p`.
    let filler = root.join("filler.txt");
    std::fs::write(&filler, b"fill").expect("write filler");
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &filler)
    });
    let _ = drain_quiet(&mut rx, Duration::from_millis(60));

    std::fs::create_dir(&path_p).expect("create dir p");
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &path_p)
    });
    let _ = drain_quiet(&mut rx, Duration::from_millis(60));

    // 3. Rename directory `p` -> `build`: must NOT reuse stale `(p, false)` to emit ignored `build/`.
    let build_dir = root.join("build");
    let build_str = build_dir.to_string_lossy().into_owned();
    std::fs::rename(&path_p, &build_dir).expect("rename dir p -> build");
    let ren_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &p_str))
    });
    let extra_ren = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined_ren: Vec<FileEvent> = ren_events.into_iter().chain(extra_ren).collect();
    assert!(
        !combined_ren
            .iter()
            .any(|ev| ev.paths.iter().any(|p| p == &build_str)),
        "renaming dir `p` -> `build/` must not reuse stale plain-file type for `build`: {combined_ren:?}"
    );

    // 4. Moving `build/` out of tree must also remain filtered.
    std::fs::rename(&build_dir, outside.join("build_dir_out")).expect("move build/ out");
    let sentinel = root.join("after_stale_check.txt");
    std::fs::write(&sentinel, b"done").expect("write sentinel");
    let after = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &sentinel)
    });
    let extra_after = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined_after: Vec<FileEvent> = after.into_iter().chain(extra_after).collect();
    assert!(has_event_for(&combined_after, WatchEventKind::Created, &sentinel));
    assert!(
        !combined_after
            .iter()
            .any(|ev| ev.paths.iter().any(|p| p == &build_str)),
        "moving dir `build/` out must remain filtered, got: {combined_after:?}"
    );

    watcher.close();
}

#[cfg(unix)]
#[test]
fn dangling_symlink_and_unsearchable_ancestor_return_enoent_and_eacces() {
    use std::os::unix::fs::PermissionsExt;

    struct RestorePerms(std::path::PathBuf);
    impl Drop for RestorePerms {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let allowed_dir = tempfile::tempdir().expect("allowed tempdir");
    let outside_dir = tempfile::tempdir().expect("outside tempdir");
    let allowed = std::fs::canonicalize(allowed_dir.path()).expect("canon allowed");
    let outside = std::fs::canonicalize(outside_dir.path()).expect("canon outside");
    let allowed_str = allowed.to_string_lossy().into_owned();

    let sys = make_system(vec![allowed_str], None);
    let mut watcher = FileWatcher::new(None, sys.clone()).expect("new FileWatcher");

    // 1. Dangling symlink inside granted root returns ENOENT (not EINVAL).
    let broken = allowed.join("broken_link");
    std::os::unix::fs::symlink(allowed.join("nonexistent_target"), &broken).expect("dangling symlink");
    let broken_str = broken.to_string_lossy().into_owned();
    let broken_err = authorize_watch_path(&broken_str, &sys).expect_err("dangling symlink must fail");
    assert_eq!(broken_err.code(), "ENOENT", "expected ENOENT, got: {broken_err:?}");
    let js_broken: nsh_core::element::JsError = broken_err.into();
    assert_eq!(js_broken.code(), Some("ENOENT"));
    let watch_broken_err = watcher
        .watch_channel(&broken_str, &sys)
        .expect_err("watch_channel on dangling symlink must fail");
    assert_eq!(watch_broken_err.code(), "ENOENT");

    // 2. Unsearchable ancestor inside granted root returns EACCES (not EINVAL).
    let locked = allowed.join("locked");
    let locked_child = locked.join("secret.txt");
    std::fs::create_dir(&locked).expect("create locked");
    std::fs::write(&locked_child, b"secret").expect("write secret.txt");
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).expect("chmod 000");
    let _restore_allowed = RestorePerms(locked.clone());

    if std::fs::symlink_metadata(&locked_child).is_err() {
        let locked_child_str = locked_child.to_string_lossy().into_owned();
        let perm_err =
            authorize_watch_path(&locked_child_str, &sys).expect_err("unsearchable ancestor must fail");
        assert_eq!(perm_err.code(), "EACCES", "expected EACCES, got: {perm_err:?}");
        let js_perm: nsh_core::element::JsError = perm_err.into();
        assert_eq!(js_perm.code(), Some("EACCES"));
    }

    // 3. Genuine invalid syntax / relative / traversal / unknown placeholder still return EINVAL.
    for invalid in ["relative/path.txt", "${unknownAnchor}/file.txt", ""] {
        let err = authorize_watch_path(invalid, &sys).expect_err("invalid path must fail");
        assert_eq!(err.code(), "EINVAL", "path={invalid:?} got: {err:?}");
    }
    let traversal = format!("{}/../escape", allowed.display());
    let trav_err = authorize_watch_path(&traversal, &sys).expect_err("traversal must fail");
    assert_eq!(trav_err.code(), "EINVAL", "traversal got: {trav_err:?}");

    // 4. Unauthorized dangling symlink and unauthorized unsearchable ancestor return ERR_ACCESS_DENIED
    //    (never leaking outside existence or permissions).
    let out_broken = outside.join("out_broken");
    std::os::unix::fs::symlink(outside.join("missing"), &out_broken).expect("outside dangling symlink");
    let out_broken_err = authorize_watch_path(&out_broken.to_string_lossy(), &sys)
        .expect_err("unauthorized dangling symlink must be denied");
    assert_eq!(out_broken_err.code(), codes::ACCESS_DENIED);

    let out_locked = outside.join("out_locked");
    let out_child = out_locked.join("hidden.txt");
    std::fs::create_dir(&out_locked).expect("create out_locked");
    std::fs::write(&out_child, b"hidden").expect("write hidden.txt");
    std::fs::set_permissions(&out_locked, std::fs::Permissions::from_mode(0o000)).expect("chmod 000");
    let _restore_outside = RestorePerms(out_locked);

    let out_perm_err = authorize_watch_path(&out_child.to_string_lossy(), &sys)
        .expect_err("unauthorized unsearchable path must be denied");
    assert_eq!(out_perm_err.code(), codes::ACCESS_DENIED);

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn queued_write_then_rename_of_watched_file_preserves_renamed_over_removed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let file_a = root.join("queued_a.txt");
    let file_b = root.join("queued_b.txt");
    std::fs::write(&file_a, b"initial").expect("write queued_a.txt");

    let root_str = root.to_string_lossy().into_owned();
    let file_a_str = file_a.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str], None);

    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(40),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let (mut stream, _stop) = watcher
        .watch_stream(&file_a_str, &sys)
        .expect("watch queued_a.txt");

    // Back-to-back write and rename so IN_MODIFY arrives while the path is already moved away.
    std::fs::write(&file_a, b"modified right before rename").expect("modify queued_a.txt");
    std::fs::rename(&file_a, &file_b).expect("rename queued_a.txt -> queued_b.txt");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");
    let mut all = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        let step = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(100));
        match rt.block_on(async { tokio::time::timeout(step, stream.recv()).await }) {
            Ok(Some(batch)) => all.extend(batch),
            Ok(None) => break,
            Err(_) => {},
        }
    }

    assert!(
        has_exact_path_event(&all, WatchEventKind::Renamed, &file_a),
        "write->rename must preserve native Renamed(queued_a.txt), got: {all:?}"
    );
    assert!(
        !has_exact_path_event(&all, WatchEventKind::Removed, &file_a),
        "write->rename must not turn Modify into spurious Removed(queued_a.txt), got: {all:?}"
    );
    assert!(watcher.watched_paths().is_empty());

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn open_or_child_activity_before_root_rmdir_or_rename_preserves_native_terminal_event() {
    let parent = tempfile::tempdir().expect("parent tempdir");
    let parent_canon = std::fs::canonicalize(parent.path()).expect("canon parent");
    let sys = make_system(vec![parent_canon.to_string_lossy().into_owned()], None);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");

    let drain_to_eof = |stream: &mut WatchStream| -> Vec<FileEvent> {
        let mut all = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            let step = deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(100));
            match rt.block_on(async { tokio::time::timeout(step, stream.recv()).await }) {
                Ok(Some(batch)) => all.extend(batch),
                Ok(None) => break,
                Err(_) => {},
            }
        }
        all
    };

    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(30),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    // 1. open -> rmdir: Access(Open) must not turn DELETE_SELF into Rescan.
    let dir_rm = parent_canon.join("open_rmdir");
    std::fs::create_dir(&dir_rm).expect("create open_rmdir");
    let (mut s_rm, _stop_rm) = watcher
        .watch_stream(&dir_rm.to_string_lossy(), &sys)
        .expect("watch open_rmdir");
    {
        let _dir_fd = std::fs::File::open(&dir_rm).expect("open dir");
    }
    std::fs::remove_dir(&dir_rm).expect("rmdir open_rmdir");
    let ev_rm = drain_to_eof(&mut s_rm);
    assert!(
        has_exact_path_event(&ev_rm, WatchEventKind::Removed, &dir_rm),
        "open->rmdir must emit Removed, got: {ev_rm:?}"
    );
    assert!(
        !has_exact_path_event(&ev_rm, WatchEventKind::Rescan, &dir_rm),
        "open->rmdir must not degenerate into Rescan, got: {ev_rm:?}"
    );

    // 2. open -> rename: Access(Open) must not turn MOVE_SELF into Rescan.
    let dir_mv = parent_canon.join("open_rename");
    std::fs::create_dir(&dir_mv).expect("create open_rename");
    let (mut s_mv, _stop_mv) = watcher
        .watch_stream(&dir_mv.to_string_lossy(), &sys)
        .expect("watch open_rename");
    {
        let _dir_fd = std::fs::File::open(&dir_mv).expect("open dir");
    }
    std::fs::rename(&dir_mv, parent_canon.join("open_rename_moved")).expect("rename open_rename");
    let ev_mv = drain_to_eof(&mut s_mv);
    assert!(
        has_exact_path_event(&ev_mv, WatchEventKind::Renamed, &dir_mv),
        "open->rename must emit Renamed, got: {ev_mv:?}"
    );
    assert!(
        !has_exact_path_event(&ev_mv, WatchEventKind::Rescan, &dir_mv),
        "open->rename must not degenerate into Rescan, got: {ev_mv:?}"
    );

    // 3. create child -> remove child -> rmdir: queued child events must not mask DELETE_SELF.
    let dir_child = parent_canon.join("child_then_rmdir");
    std::fs::create_dir(&dir_child).expect("create child_then_rmdir");
    let (mut s_ch, _stop_ch) = watcher
        .watch_stream(&dir_child.to_string_lossy(), &sys)
        .expect("watch child_then_rmdir");
    let child = dir_child.join("ephemeral.txt");
    std::fs::write(&child, b"tmp").expect("create child");
    std::fs::remove_file(&child).expect("remove child");
    std::fs::remove_dir(&dir_child).expect("rmdir child_then_rmdir");
    let ev_ch = drain_to_eof(&mut s_ch);
    assert!(
        has_exact_path_event(&ev_ch, WatchEventKind::Removed, &dir_child),
        "create->remove->rmdir must emit native Removed(dir), got: {ev_ch:?}"
    );
    assert!(
        !has_exact_path_event(&ev_ch, WatchEventKind::Rescan, &dir_child),
        "create->remove->rmdir must not degenerate into Rescan, got: {ev_ch:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn recursive_subdir_rename_and_immediate_child_create_never_emits_stale_old_prefix() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let dir_a = root.join("a");
    let dir_b = root.join("b");
    std::fs::create_dir(&dir_a).expect("create a");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // Rename `a` -> `b` and immediately create `b/new.txt` in the same backend batch.
    let stale_a_new = dir_a.join("new.txt");
    let real_b_new = dir_b.join("new.txt");
    std::fs::rename(&dir_a, &dir_b).expect("rename a -> b");
    std::fs::write(&real_b_new, b"new file in b").expect("write b/new.txt");

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &real_b_new)
            || has_exact_path_event(evs, WatchEventKind::Rescan, &root)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = events.into_iter().chain(extra).collect();

    assert!(
        has_exact_path_event(&combined, WatchEventKind::Created, &real_b_new)
            || has_exact_path_event(&combined, WatchEventKind::Rescan, &root),
        "expected Created(b/new.txt) or Rescan, got: {combined:?}"
    );
    let stale_str = stale_a_new.to_string_lossy().into_owned();
    assert!(
        !combined.iter().any(|ev| ev.paths.iter().any(|p| p == &stale_str)),
        "stale old-prefix path `a/new.txt` must not be emitted, got: {combined:?}"
    );

    // Recreating `a/` and writing `a/recreated.txt` must emit under `a/`, not remapped to `b/`.
    std::fs::create_dir(&dir_a).expect("recreate a");
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &dir_a)
    });
    let recreated = dir_a.join("recreated.txt");
    std::fs::write(&recreated, b"back in a").expect("write a/recreated.txt");
    let after = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &recreated)
    });
    assert!(
        has_exact_path_event(&after, WatchEventKind::Created, &recreated),
        "recreated `a/recreated.txt` must emit under `a/`, got: {after:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn temporary_parent_chmod_000_emits_error_without_terminating_file_watch() {
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;

    struct RestorePerms(std::path::PathBuf);
    impl Drop for RestorePerms {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let locked = root.join("locked");
    let target = locked.join("target.txt");
    std::fs::create_dir(&locked).expect("create locked");
    std::fs::write(&target, b"initial\n").expect("write target.txt");

    // Open a writable fd BEFORE locking parent so we can trigger real IN_MODIFY while parent is 000.
    let mut handle = std::fs::OpenOptions::new()
        .append(true)
        .open(&target)
        .expect("open target.txt for append");

    let target_str = target.to_string_lossy().into_owned();
    let sys = make_system(vec![root.to_string_lossy().into_owned()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let (mut stream, _stop) = watcher.watch_stream(&target_str, &sys).expect("watch target.txt");

    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).expect("chmod 000");
    let _restore = RestorePerms(locked.clone());
    if std::fs::symlink_metadata(&target).is_ok() {
        // Running as root (CAP_DAC_OVERRIDE); skip permission-denial assertion cleanly.
        watcher.close();
        return;
    }

    handle.write_all(b"while locked\n").expect("write via open fd");
    handle.flush().expect("flush");

    let err_events = recv_stream_until(&mut stream, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Error && ev.error_code.as_deref() == Some("EACCES"))
    });
    assert!(
        err_events
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Error && ev.error_code.as_deref() == Some("EACCES")),
        "expected Error(EACCES) while parent is 000, got: {err_events:?}"
    );
    assert!(
        !has_exact_path_event(&err_events, WatchEventKind::Removed, &target),
        "EACCES must not emit spurious Removed, got: {err_events:?}"
    );
    assert_eq!(
        watcher.watched_paths(),
        vec![target_str],
        "watch must stay alive across transient EACCES"
    );

    // Restore permissions and verify the original subscription still delivers Modified events.
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).expect("chmod 755");
    handle.write_all(b"after restore\n").expect("write after restore");
    handle.flush().expect("flush after restore");

    let resumed = recv_stream_until(&mut stream, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Modified, &target)
    });
    assert!(
        has_exact_path_event(&resumed, WatchEventKind::Modified, &target),
        "watch must resume delivering Modified after parent permissions restored, got: {resumed:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn rapid_move_in_and_move_out_of_plain_file_build_emits_rescan_or_renamed() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    let ext_file = outside.join("ext_plain");
    std::fs::write(&ext_file, b"plain").expect("write ext_plain");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(30),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    let in_build = root.join("build");
    std::fs::rename(&ext_file, &in_build).expect("move plain file into build");
    std::fs::rename(&in_build, outside.join("ext_plain_out")).expect("immediately move build back out");

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &in_build)
            || has_exact_path_event(evs, WatchEventKind::Rescan, &root)
    });
    assert!(
        has_exact_path_event(&events, WatchEventKind::Renamed, &in_build)
            || has_exact_path_event(&events, WatchEventKind::Rescan, &root),
        "rapid move-in/move-out of plain file `build` must emit Renamed or Rescan, got: {events:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paired_dir_rename_into_build_followed_by_move_out_and_plain_file_reuse_filters_dir() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(root.join(".gitignore"), "build/\nbuild2/\n").expect("write .gitignore");

    // Pre-create real dir `source/` and plain file `source_file`.
    let source_dir = root.join("source");
    let source_file = root.join("source_file");
    std::fs::create_dir(&source_dir).expect("create source/");
    std::fs::write(&source_file, b"plain source").expect("write source_file");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(30),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // 1. Rename real dir `source/` -> `build/`, move `build/` out, and immediately create plain file `build`.
    let build_path = root.join("build");
    std::fs::rename(&source_dir, &build_path).expect("rename source/ -> build/");
    std::fs::rename(&build_path, outside.join("dir_moved_out")).expect("move build/ out");
    std::fs::write(&build_path, b"new plain file").expect("create plain file build");

    let build_str = build_path.to_string_lossy().into_owned();
    let events_1 = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Created && ev.paths.iter().any(|p| p == &build_str))
    });
    let extra_1 = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined_1: Vec<FileEvent> = events_1.into_iter().chain(extra_1).collect();
    assert!(
        combined_1
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Created && ev.paths.iter().any(|p| p == &build_str)),
        "new plain file `build` must emit Created, got: {combined_1:?}"
    );
    assert!(
        !combined_1
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &build_str)),
        "paired dir rename into `build/` must stay filtered even when path is reused as file: {combined_1:?}"
    );

    // 2. Reverse: rename plain file `source_file` -> `build2`, move `build2` out, immediately mkdir `build2/`.
    let build2_path = root.join("build2");
    std::fs::rename(&source_file, &build2_path).expect("rename source_file -> build2");
    std::fs::rename(&build2_path, outside.join("file_moved_out")).expect("move build2 out");
    std::fs::create_dir(&build2_path).expect("create dir build2/");

    let build2_str = build2_path.to_string_lossy().into_owned();
    let events_2 = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &build2_str))
    });
    let extra_2 = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined_2: Vec<FileEvent> = events_2.into_iter().chain(extra_2).collect();
    assert!(
        combined_2
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == &build2_str)),
        "paired plain-file rename into `build2` must be delivered even when reused as dir: {combined_2:?}"
    );
    assert!(
        !combined_2
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Created && ev.paths.iter().any(|p| p == &build2_str)),
        "reused directory `build2/` must stay filtered, got: {combined_2:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn idle_old_directory_after_ancestor_rename_and_recreate_still_emits_rescan_and_terminates() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let parent = outer_canon.join("parent");
    let moved_parent = outer_canon.join("moved_parent");
    let work = parent.join("work");
    std::fs::create_dir_all(&work).expect("create parent/work");

    let work_str = work.to_string_lossy().into_owned();
    let sys = make_system(vec![outer_canon.to_string_lossy().into_owned()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let (mut stream, _stop) = watcher.watch_stream(&work_str, &sys).expect("watch parent/work");
    assert_eq!(watcher.watched_paths(), vec![work_str]);

    // Rename ancestor `parent` -> `moved_parent`, recreate `parent/work`, and keep `moved_parent/work`
    // completely idle (writing ONLY to the recreated `parent/work`).
    std::fs::rename(&parent, &moved_parent).expect("rename ancestor parent");
    std::fs::create_dir_all(&work).expect("recreate parent/work");
    std::fs::write(work.join("in_new_dir.txt"), b"new").expect("write to recreated dir");

    let events = recv_stream_until(&mut stream, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Rescan, &work)
    });
    assert!(
        has_exact_path_event(&events, WatchEventKind::Rescan, &work),
        "idle moved directory must still be detected periodically via Rescan, got: {events:?}"
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");
    let eof = rt.block_on(async { tokio::time::timeout(Duration::from_secs(2), stream.recv()).await });
    assert!(matches!(eof, Ok(None)), "expected EOF after periodic Rescan, got: {eof:?}");
    assert!(watcher.watched_paths().is_empty());

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn recursive_mkdir_then_immediate_file_create_with_include_patterns_recovers_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);

    // 1. Recursive watch with `includePatterns: ["*.rs"]` recovers `src/main.rs` created
    //    immediately after `mkdir src` inside the inotify registration race window.
    let mut rec_watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: Some(vec!["*.rs".to_owned()]),
        }),
        sys.clone(),
    )
    .expect("rec watcher");
    let (mut rx_rec, _stop_rec) = rec_watcher.watch_channel(&root_str, &sys).expect("watch rec");

    let src_dir = root.join("src");
    let main_rs = src_dir.join("main.rs");
    std::fs::create_dir(&src_dir).expect("mkdir src");
    std::fs::write(&main_rs, b"fn main() {}\n").expect("write src/main.rs");

    let rec_events = collect_events_until(&mut rx_rec, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &main_rs)
            || has_exact_path_event(evs, WatchEventKind::Rescan, &root)
    });
    assert!(
        has_exact_path_event(&rec_events, WatchEventKind::Created, &main_rs)
            || has_exact_path_event(&rec_events, WatchEventKind::Rescan, &root),
        "expected Created(src/main.rs) or Rescan under includePatterns, got: {rec_events:?}"
    );
    rec_watcher.close();

    // 2. Non-recursive watch must NOT report grandchild files in newly created subdirs.
    let dir_nr = tempfile::tempdir().expect("dir_nr");
    let root_nr = std::fs::canonicalize(dir_nr.path()).expect("canon nr");
    let root_nr_str = root_nr.to_string_lossy().into_owned();
    let sys_nr = make_system(vec![root_nr_str.clone()], None);
    let mut nr_watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: Some(vec!["*.rs".to_owned()]),
        }),
        sys_nr.clone(),
    )
    .expect("nr watcher");
    let (mut rx_nr, _stop_nr) = nr_watcher.watch_channel(&root_nr_str, &sys_nr).expect("watch nr");

    let sub_nr = root_nr.join("sub");
    let grandchild = sub_nr.join("deep.rs");
    std::fs::create_dir(&sub_nr).expect("mkdir sub");
    std::fs::write(&grandchild, b"fn deep() {}").expect("write sub/deep.rs");
    let direct_rs = root_nr.join("top.rs");
    std::fs::write(&direct_rs, b"fn top() {}").expect("write top.rs");

    let nr_events = collect_events_until(&mut rx_nr, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &direct_rs)
    });
    let nr_extra = drain_quiet(&mut rx_nr, Duration::from_millis(100));
    let nr_all: Vec<FileEvent> = nr_events.into_iter().chain(nr_extra).collect();
    assert!(has_exact_path_event(&nr_all, WatchEventKind::Created, &direct_rs));
    assert!(
        !nr_all
            .iter()
            .any(|ev| ev.paths.iter().any(|p| p.ends_with("deep.rs"))),
        "non-recursive watch must not report grandchild sub/deep.rs: {nr_all:?}"
    );
    nr_watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn recursive_rename_and_immediate_mkdir_nested_never_emits_stale_old_prefix() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let dir_a = root.join("a");
    let dir_b = root.join("b");
    std::fs::create_dir(&dir_a).expect("create a");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    let stale_a_nested = dir_a.join("nested");
    let real_b_nested = dir_b.join("nested");
    std::fs::rename(&dir_a, &dir_b).expect("rename a -> b");
    std::fs::create_dir(&real_b_nested).expect("mkdir b/nested");

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &real_b_nested)
            || has_exact_path_event(evs, WatchEventKind::Rescan, &root)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = events.into_iter().chain(extra).collect();

    assert!(
        has_exact_path_event(&combined, WatchEventKind::Created, &real_b_nested)
            || has_exact_path_event(&combined, WatchEventKind::Rescan, &root),
        "expected Created(b/nested) or Rescan, got: {combined:?}"
    );
    let stale_str = stale_a_nested.to_string_lossy().into_owned();
    assert!(
        !combined.iter().any(|ev| ev.paths.iter().any(|p| p == &stale_str)),
        "stale `a/nested` must not be emitted on rename(a, b) + mkdir b/nested: {combined:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn recursive_rename_create_child_and_recreate_old_dir_preserves_event_order_mapping() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let dir_a = root.join("a");
    let dir_b = root.join("b");
    std::fs::create_dir(&dir_a).expect("create a");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // Back-to-back: rename `a` -> `b`, create `b/first.txt`, recreate `a/`.
    let stale_a_first = dir_a.join("first.txt");
    let real_b_first = dir_b.join("first.txt");
    std::fs::rename(&dir_a, &dir_b).expect("rename a -> b");
    std::fs::write(&real_b_first, b"first in b").expect("write b/first.txt");
    std::fs::create_dir(&dir_a).expect("recreate a/");

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        (has_exact_path_event(evs, WatchEventKind::Created, &real_b_first)
            || has_exact_path_event(evs, WatchEventKind::Rescan, &root))
            && has_exact_path_event(evs, WatchEventKind::Created, &dir_a)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = events.into_iter().chain(extra).collect();

    let stale_str = stale_a_first.to_string_lossy().into_owned();
    assert!(
        !combined.iter().any(|ev| ev.paths.iter().any(|p| p == &stale_str)),
        "b/first.txt must never be misattributed to recreated a/first.txt: {combined:?}"
    );
    assert!(
        has_exact_path_event(&combined, WatchEventKind::Created, &real_b_first)
            || has_exact_path_event(&combined, WatchEventKind::Rescan, &root),
        "expected Created(b/first.txt) or Rescan, got: {combined:?}"
    );

    // Subsequent file created in recreated `a/` emits under `a/second.txt`.
    let a_second = dir_a.join("second.txt");
    std::fs::write(&a_second, b"second in a").expect("write a/second.txt");
    let after = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &a_second)
    });
    assert!(
        has_exact_path_event(&after, WatchEventKind::Created, &a_second),
        "expected Created(a/second.txt) in recreated a/, got: {after:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn moved_out_subdir_immediate_child_write_does_not_emit_stale_in_tree_path() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let dir_a = root.join("a");
    std::fs::create_dir_all(&dir_a).expect("create root/a");
    std::fs::create_dir(&outside).expect("create outside");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // Move `root/a` out to `outside/a` and immediately create `outside/a/new.txt`.
    let outside_a = outside.join("a");
    let stale_in_tree = dir_a.join("new.txt");
    std::fs::rename(&dir_a, &outside_a).expect("move root/a -> outside/a");
    std::fs::write(outside_a.join("new.txt"), b"outside").expect("write outside/a/new.txt");

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &dir_a)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(120));
    let combined: Vec<FileEvent> = events.into_iter().chain(extra).collect();

    assert!(
        has_exact_path_event(&combined, WatchEventKind::Renamed, &dir_a),
        "expected directory move-out Renamed(root/a), got: {combined:?}"
    );
    let stale_str = stale_in_tree.to_string_lossy().into_owned();
    assert!(
        !combined.iter().any(|ev| ev.paths.iter().any(|p| p == &stale_str)),
        "child write in moved-out outside/a must not emit stale root/a/new.txt: {combined:?}"
    );

    // Recreate `root/a` and confirm new files inside it are delivered normally.
    std::fs::create_dir(&dir_a).expect("recreate root/a");
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &dir_a)
    });
    let legit = dir_a.join("legit.txt");
    std::fs::write(&legit, b"legit").expect("write root/a/legit.txt");
    let after = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &legit)
    });
    assert!(
        has_exact_path_event(&after, WatchEventKind::Created, &legit),
        "recreated root/a/legit.txt must emit normally, got: {after:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn unpaired_move_in_move_out_then_mkdir_build_emits_rescan_or_renamed() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    let ext_file = outside.join("plain_in");
    std::fs::write(&ext_file, b"plain").expect("write plain_in");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(30),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // Back-to-back: move plain file into `build`, move `build` back out, and immediately `mkdir build`.
    let in_build = root.join("build");
    std::fs::rename(&ext_file, &in_build).expect("outside/plain_in -> root/build");
    std::fs::rename(&in_build, outside.join("plain_out")).expect("root/build -> outside/plain_out");
    std::fs::create_dir(&in_build).expect("mkdir root/build");

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &in_build)
            || has_exact_path_event(evs, WatchEventKind::Rescan, &root)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = events.into_iter().chain(extra).collect();

    assert!(
        has_exact_path_event(&combined, WatchEventKind::Renamed, &in_build)
            || has_exact_path_event(&combined, WatchEventKind::Rescan, &root),
        "unpaired move-in/move-out + mkdir build must emit Renamed or Rescan, got: {combined:?}"
    );
    assert!(
        !has_exact_path_event(&combined, WatchEventKind::Created, &in_build),
        "newly created ignored directory `build/` must remain filtered, got: {combined:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
mod paused_child_harness {
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};
    use std::time::{Duration, Instant};

    use nsh_file_watcher::{FileWatcher, WatchEventKind, WatchOptions};

    use super::make_system;

    pub const ENV_WATCH_ROOT: &str = "NSH_FW_CHILD_WATCH_ROOT";
    pub const ENV_GRANT_ROOT: &str = "NSH_FW_CHILD_GRANT_ROOT";
    pub const ENV_READY_FILE: &str = "NSH_FW_CHILD_READY_FILE";
    pub const ENV_EVENT_LOG: &str = "NSH_FW_CHILD_EVENT_LOG";
    pub const ENV_STOP_FILE: &str = "NSH_FW_CHILD_STOP_FILE";
    pub const ENV_RECURSIVE: &str = "NSH_FW_CHILD_RECURSIVE";
    pub const ENV_GITIGNORE: &str = "NSH_FW_CHILD_GITIGNORE";
    pub const ENV_INCLUDE: &str = "NSH_FW_CHILD_INCLUDE";
    pub const ENV_DEBOUNCE_MS: &str = "NSH_FW_CHILD_DEBOUNCE_MS";

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct LoggedEvent {
        pub kind: String,
        pub paths: Vec<String>,
    }

    pub fn kind_name(kind: WatchEventKind) -> &'static str {
        match kind {
            WatchEventKind::Created => "created",
            WatchEventKind::Modified => "modified",
            WatchEventKind::Removed => "removed",
            WatchEventKind::Renamed => "renamed",
            WatchEventKind::Rescan => "rescan",
            WatchEventKind::Error => "error",
            WatchEventKind::Other => "other",
        }
    }

    pub fn run_child_if_configured() {
        let Ok(watch_root) = std::env::var(ENV_WATCH_ROOT) else {
            return;
        };
        let ready_file = PathBuf::from(std::env::var(ENV_READY_FILE).expect("ready file env"));
        let event_log = PathBuf::from(std::env::var(ENV_EVENT_LOG).expect("event log env"));
        let stop_file = PathBuf::from(std::env::var(ENV_STOP_FILE).expect("stop file env"));
        let recursive = std::env::var(ENV_RECURSIVE).as_deref() == Ok("1");
        let respect_gitignore = std::env::var(ENV_GITIGNORE).as_deref() == Ok("1");
        let debounce_ms: u32 = std::env::var(ENV_DEBOUNCE_MS)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(25);
        let include_patterns = std::env::var(ENV_INCLUDE).ok().and_then(|v| {
            let list: Vec<String> = v
                .split(',')
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .collect();
            (!list.is_empty()).then_some(list)
        });

        let grant_root = std::env::var(ENV_GRANT_ROOT).unwrap_or_else(|_| watch_root.clone());
        let sys = make_system(vec![grant_root], None);
        let mut watcher = FileWatcher::new(
            Some(WatchOptions {
                recursive: Some(recursive),
                debounce_ms: Some(debounce_ms),
                respect_gitignore: Some(respect_gitignore),
                ignore_patterns: None,
                include_patterns,
            }),
            sys.clone(),
        )
        .expect("child FileWatcher::new");
        let (mut rx, _stop) = watcher
            .watch_channel(&watch_root, &sys)
            .expect("child watch_channel");
        let mut log_file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&event_log)
            .expect("open child event log");

        std::fs::write(&ready_file, b"ready").expect("write ready file");

        while !stop_file.exists() {
            match rx.try_recv() {
                Ok(batch) => {
                    for ev in batch {
                        let line = format!("{}\t{}\n", kind_name(ev.kind), ev.paths.join("\t"));
                        log_file.write_all(line.as_bytes()).expect("write event log");
                    }
                    log_file.flush().expect("flush event log");
                },
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {
                    std::thread::sleep(Duration::from_millis(5));
                },
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                    log_file.write_all(b"eof\n").expect("write eof");
                    log_file.flush().expect("flush eof");
                    break;
                },
            }
        }
        watcher.close();
    }

    pub struct PausedWatcherChild {
        child: Child,
        _ipc_dir: tempfile::TempDir,
        event_log: PathBuf,
        stop_file: PathBuf,
    }

    impl PausedWatcherChild {
        pub fn spawn(
            watch_root: &Path,
            recursive: bool,
            respect_gitignore: bool,
            include_patterns: &[&str],
            debounce_ms: u32,
        ) -> Self {
            Self::spawn_with_grant(
                watch_root,
                watch_root,
                recursive,
                respect_gitignore,
                include_patterns,
                debounce_ms,
            )
        }

        pub fn spawn_with_grant(
            watch_root: &Path,
            grant_root: &Path,
            recursive: bool,
            respect_gitignore: bool,
            include_patterns: &[&str],
            debounce_ms: u32,
        ) -> Self {
            let ipc_dir = tempfile::tempdir().expect("ipc tempdir");
            let ready_file = ipc_dir.path().join("ready");
            let event_log = ipc_dir.path().join("events.tsv");
            let stop_file = ipc_dir.path().join("stop");

            let exe = std::env::current_exe().expect("current_exe");
            let mut cmd = Command::new(exe);
            cmd.args(["--exact", "paused_watcher_child_helper", "--nocapture"])
                .env(ENV_WATCH_ROOT, watch_root.to_string_lossy().as_ref())
                .env(ENV_GRANT_ROOT, grant_root.to_string_lossy().as_ref())
                .env(ENV_READY_FILE, &ready_file)
                .env(ENV_EVENT_LOG, &event_log)
                .env(ENV_STOP_FILE, &stop_file)
                .env(ENV_RECURSIVE, if recursive { "1" } else { "0" })
                .env(ENV_GITIGNORE, if respect_gitignore { "1" } else { "0" })
                .env(ENV_DEBOUNCE_MS, debounce_ms.to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit());
            if !include_patterns.is_empty() {
                cmd.env(ENV_INCLUDE, include_patterns.join(","));
            }

            let mut child = cmd.spawn().expect("spawn paused watcher child");
            let deadline = Instant::now() + Duration::from_secs(15);
            while !ready_file.exists() {
                if let Some(status) = child.try_wait().expect("try_wait child") {
                    panic!("paused watcher child exited early before ready: {status}");
                }
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for paused watcher child ready signal"
                );
                std::thread::sleep(Duration::from_millis(10));
            }

            Self {
                child,
                _ipc_dir: ipc_dir,
                event_log,
                stop_file,
            }
        }

        fn proc_state(&self) -> Option<char> {
            let stat = std::fs::read_to_string(format!("/proc/{}/stat", self.child.id())).ok()?;
            let close_paren = stat.rfind(')')?;
            stat.get(close_paren + 2..close_paren + 3)?.chars().next()
        }

        pub fn pause(&self) {
            let status = Command::new("kill")
                .args(["-STOP", &self.child.id().to_string()])
                .status()
                .expect("kill -STOP child");
            assert!(status.success(), "kill -STOP failed: {status}");
            let deadline = Instant::now() + Duration::from_secs(5);
            while self.proc_state() != Some('T') {
                assert!(Instant::now() < deadline, "timed out waiting for child to enter T state");
                std::thread::sleep(Duration::from_millis(5));
            }
        }

        pub fn resume(&self) {
            let status = Command::new("kill")
                .args(["-CONT", &self.child.id().to_string()])
                .status()
                .expect("kill -CONT child");
            assert!(status.success(), "kill -CONT failed: {status}");
            let deadline = Instant::now() + Duration::from_secs(5);
            while self.proc_state() == Some('T') {
                assert!(Instant::now() < deadline, "timed out waiting for child to resume from T state");
                std::thread::sleep(Duration::from_millis(5));
            }
        }

        pub fn read_events(&self) -> Vec<LoggedEvent> {
            let Ok(content) = std::fs::read_to_string(&self.event_log) else {
                return Vec::new();
            };
            content
                .lines()
                .filter_map(|line| {
                    let mut parts = line.split('\t');
                    let kind = parts.next()?.to_owned();
                    let paths: Vec<String> = parts.map(ToOwned::to_owned).collect();
                    Some(LoggedEvent { kind, paths })
                })
                .collect()
        }

        pub fn wait_events_until<F>(&self, timeout: Duration, mut pred: F) -> Vec<LoggedEvent>
        where
            F: FnMut(&[LoggedEvent]) -> bool,
        {
            let deadline = Instant::now() + timeout;
            loop {
                let events = self.read_events();
                if pred(&events) || Instant::now() >= deadline {
                    return events;
                }
                std::thread::sleep(Duration::from_millis(15));
            }
        }

        pub fn has_logged(events: &[LoggedEvent], kind: WatchEventKind, exact_path: &Path) -> bool {
            let expected_kind = kind_name(kind);
            let expected_path = exact_path.to_string_lossy();
            events
                .iter()
                .any(|ev| ev.kind == expected_kind && ev.paths.iter().any(|p| p == expected_path.as_ref()))
        }

        pub fn has_any_path(events: &[LoggedEvent], exact_path: &Path) -> bool {
            let expected_path = exact_path.to_string_lossy();
            events
                .iter()
                .any(|ev| ev.paths.iter().any(|p| p == expected_path.as_ref()))
        }
    }

    impl Drop for PausedWatcherChild {
        fn drop(&mut self) {
            let _ = Command::new("kill")
                .args(["-CONT", &self.child.id().to_string()])
                .status();
            let _ = std::fs::write(&self.stop_file, b"stop");
            let deadline = Instant::now() + Duration::from_secs(2);
            while Instant::now() < deadline {
                if let Ok(Some(_)) = self.child.try_wait() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn paused_watcher_child_helper() {
    paused_child_harness::run_child_if_configured();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_moved_in_external_dir_and_immediate_file_create_with_include_patterns_recovers_file() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let ext_src = outside.join("src");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir_all(&ext_src).expect("create outside/src");

    let child = PausedWatcherChild::spawn(&root, true, false, &["*.rs"], 25);
    child.pause();

    // Move empty external directory into `root/src` and immediately create `root/src/main.rs`
    // before inotify can install a watch on `root/src`.
    let in_src = root.join("src");
    let main_rs = in_src.join("main.rs");
    std::fs::rename(&ext_src, &in_src).expect("move outside/src -> root/src");
    std::fs::write(&main_rs, b"fn main() {}\n").expect("write root/src/main.rs");

    child.resume();
    let events = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &main_rs)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &main_rs)
            || PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &root),
        "recursive watch must recover main.rs created inside moved-in dir, got: {events:?}"
    );
    drop(child);

    // Control: non-recursive watch must NOT report grandchild `src2/grand.rs`.
    let ext_src2 = outside.join("src2");
    std::fs::create_dir(&ext_src2).expect("create outside/src2");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut non_rec = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: Some(vec!["*.rs".to_owned()]),
        }),
        sys.clone(),
    )
    .expect("new non-recursive FileWatcher");
    let (mut rx, _stop) = non_rec.watch_channel(&root_str, &sys).expect("watch non-rec");

    let in_src2 = root.join("src2");
    let grand_rs = in_src2.join("grand.rs");
    let direct_rs = root.join("direct.rs");
    std::fs::rename(&ext_src2, &in_src2).expect("move outside/src2 -> root/src2");
    std::fs::write(&grand_rs, b"fn grand() {}\n").expect("write grand.rs");
    std::fs::write(&direct_rs, b"fn direct() {}\n").expect("write direct.rs");

    let non_rec_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &direct_rs)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = non_rec_events.into_iter().chain(extra).collect();
    assert!(has_exact_path_event(&combined, WatchEventKind::Created, &direct_rs));
    let grand_str = grand_rs.to_string_lossy().into_owned();
    assert!(
        !combined.iter().any(|ev| ev.paths.iter().any(|p| p == &grand_str)),
        "non-recursive watch must not report grandchild src2/grand.rs: {combined:?}"
    );
    non_rec.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_rename_then_recreate_old_dir_then_write_renamed_dir_never_misattributes_to_old_dir() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let root = std::fs::canonicalize(outer.path()).expect("canon root");
    let dir_a = root.join("a");
    let dir_b = root.join("b");
    std::fs::create_dir(&dir_a).expect("create root/a");

    let child = PausedWatcherChild::spawn(&root, true, false, &[], 25);
    child.pause();

    // Exact same-read-cycle sequence: rename(a, b) -> mkdir(a) -> write(b/new.txt).
    let stale_a_new = dir_a.join("new.txt");
    let real_b_new = dir_b.join("new.txt");
    std::fs::rename(&dir_a, &dir_b).expect("rename a -> b");
    std::fs::create_dir(&dir_a).expect("recreate a");
    std::fs::write(&real_b_new, b"belongs to b").expect("write b/new.txt");

    child.resume();
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &real_b_new)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        !PausedWatcherChild::has_any_path(&events, &stale_a_new),
        "b/new.txt must never be misattributed to recreated a/new.txt: {events:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &real_b_new)
            || PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &root),
        "expected Created(b/new.txt) or Rescan(root), got: {events:?}"
    );

    // Subsequent write in the recreated `a/` must be delivered normally.
    let legit_a = dir_a.join("legit.txt");
    std::fs::write(&legit_a, b"belongs to new a").expect("write a/legit.txt");
    let after = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &legit_a)
    });
    assert!(
        PausedWatcherChild::has_logged(&after, WatchEventKind::Created, &legit_a),
        "expected Created(a/legit.txt) in recreated a/, got: {after:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn paused_chained_nested_dir_renames_remap_multi_hop_without_stale_paths() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let root = std::fs::canonicalize(outer.path()).expect("canon root");
    let dir_a = root.join("a");
    let dir_a_c = dir_a.join("c");
    let dir_b = root.join("b");
    let dir_b_c = dir_b.join("c");
    let dir_b_d = dir_b.join("d");
    let dir_indep = root.join("indep");
    std::fs::create_dir_all(&dir_a_c).expect("create root/a/c");
    std::fs::create_dir(&dir_indep).expect("create root/indep");

    let child = PausedWatcherChild::spawn(&root, true, false, &[], 25);
    child.pause();

    // Same-read-cycle chained nested renames: rename(a, b) -> rename(b/c, b/d) -> write(b/d/new.txt).
    let stale_a_c_new = dir_a_c.join("new.txt");
    let stale_b_c_new = dir_b_c.join("new.txt");
    let real_b_d_new = dir_b_d.join("new.txt");
    std::fs::rename(&dir_a, &dir_b).expect("rename a -> b");
    std::fs::rename(&dir_b_c, &dir_b_d).expect("rename b/c -> b/d");
    std::fs::write(&real_b_d_new, b"nested target").expect("write b/d/new.txt");

    child.resume();
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &real_b_d_new)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        !PausedWatcherChild::has_any_path(&events, &stale_a_c_new),
        "must never emit stale a/c/new.txt: {events:?}"
    );
    assert!(
        !PausedWatcherChild::has_any_path(&events, &stale_b_c_new),
        "must never emit partially-remapped b/c/new.txt: {events:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &real_b_d_new)
            || PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &root),
        "expected Created(b/d/new.txt) or Rescan(root), got: {events:?}"
    );

    // Control: independent directory continues emitting normal Created events.
    let indep_ok = dir_indep.join("ok.txt");
    std::fs::write(&indep_ok, b"ok").expect("write indep/ok.txt");
    let after = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &indep_ok)
    });
    assert!(
        PausedWatcherChild::has_logged(&after, WatchEventKind::Created, &indep_ok),
        "expected Created(indep/ok.txt), got: {after:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn continuous_read_only_opens_do_not_starve_ancestor_rename_termination() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let parent = outer_canon.join("parent");
    let moved_parent = outer_canon.join("moved_parent");
    let work = parent.join("work");
    std::fs::create_dir_all(&work).expect("create parent/work");
    std::fs::write(work.join("f1.txt"), b"one").expect("write f1");
    std::fs::write(work.join("f2.txt"), b"two").expect("write f2");

    let work_str = work.to_string_lossy().into_owned();
    let sys = make_system(vec![outer_canon.to_string_lossy().into_owned()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut stream, _stop) = watcher.watch_stream(&work_str, &sys).expect("watch parent/work");

    // Rename ancestor `parent` -> `moved_parent` and recreate `parent/work`.
    std::fs::rename(&parent, &moved_parent).expect("rename parent -> moved_parent");
    std::fs::create_dir_all(&work).expect("recreate parent/work");

    // Continuously alternate read-only `File::open` on the two files inside the moved old dir
    // every 5ms for at least 2.5s so `Access(Open)` floods the worker without idle timeouts.
    let reader_finished = Arc::new(AtomicBool::new(false));
    let reader_stop = Arc::new(AtomicBool::new(false));
    let moved_f1 = moved_parent.join("work").join("f1.txt");
    let moved_f2 = moved_parent.join("work").join("f2.txt");
    let finished_clone = Arc::clone(&reader_finished);
    let stop_clone = Arc::clone(&reader_stop);
    let reader_handle = std::thread::spawn(move || {
        let end = std::time::Instant::now() + Duration::from_millis(2500);
        let mut toggle = false;
        while std::time::Instant::now() < end && !stop_clone.load(Ordering::Relaxed) {
            let target = if toggle { &moved_f1 } else { &moved_f2 };
            let _ = std::fs::File::open(target);
            toggle = !toggle;
            std::thread::sleep(Duration::from_millis(5));
        }
        finished_clone.store(true, Ordering::Release);
    });

    // Termination (Rescan + EOF + cleared watched_paths) must occur BEFORE the 2.5s reader finishes.
    let events = recv_stream_until(&mut stream, Duration::from_millis(2000), |evs| {
        has_exact_path_event(evs, WatchEventKind::Rescan, &work)
    });
    assert!(
        has_exact_path_event(&events, WatchEventKind::Rescan, &work),
        "expected Rescan while Access(Open) continues, got: {events:?}"
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");
    let eof = rt.block_on(async { tokio::time::timeout(Duration::from_millis(500), stream.recv()).await });
    assert!(matches!(eof, Ok(None)), "expected EOF after Rescan, got: {eof:?}");
    assert!(
        watcher.watched_paths().is_empty(),
        "watched_paths must clear before reader finishes, still: {:?}",
        watcher.watched_paths()
    );
    assert!(
        !reader_finished.load(Ordering::Acquire),
        "termination waited until read-only open activity stopped instead of firing on monotonic deadline"
    );

    reader_stop.store(true, Ordering::Relaxed);
    reader_handle.join().expect("join reader thread");

    // Control: with unchanged directory identity, continuous read-only opens emit 0 business events.
    let keep = outer_canon.join("keep");
    std::fs::create_dir(&keep).expect("create keep");
    let k1 = keep.join("k1.txt");
    let k2 = keep.join("k2.txt");
    std::fs::write(&k1, b"k1").expect("write k1");
    std::fs::write(&k2, b"k2").expect("write k2");
    let keep_str = keep.to_string_lossy().into_owned();
    let (mut keep_rx, _keep_stop) = watcher.watch_channel(&keep_str, &sys).expect("watch keep");
    for i in 0..40 {
        let _ = std::fs::File::open(if i % 2 == 0 { &k1 } else { &k2 });
        std::thread::sleep(Duration::from_millis(5));
    }
    let noise = drain_quiet(&mut keep_rx, Duration::from_millis(120));
    assert!(
        noise.is_empty(),
        "read-only opens on intact directory must not emit business events, got: {noise:?}"
    );
    let k3 = keep.join("k3.txt");
    std::fs::write(&k3, b"k3").expect("write k3");
    let created = collect_events_until(&mut keep_rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &k3)
    });
    assert!(has_exact_path_event(&created, WatchEventKind::Created, &k3));

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn ancestor_replaced_by_regular_file_terminates_idle_directory_watch() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let parent = outer_canon.join("parent");
    let moved_parent = outer_canon.join("moved_parent");
    let work = parent.join("work");
    std::fs::create_dir_all(&work).expect("create parent/work");

    let work_str = work.to_string_lossy().into_owned();
    let sys = make_system(vec![outer_canon.to_string_lossy().into_owned()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut stream, _stop) = watcher.watch_stream(&work_str, &sys).expect("watch parent/work");

    // Rename ancestor `parent` and replace `parent` with a regular file (`ENOTDIR` on `parent/work`).
    // Keep `moved_parent/work` completely idle.
    std::fs::rename(&parent, &moved_parent).expect("rename parent -> moved_parent");
    std::fs::write(&parent, b"now a regular file").expect("replace parent with regular file");

    let events = recv_stream_until(&mut stream, Duration::from_secs(2), |evs| {
        has_exact_path_event(evs, WatchEventKind::Rescan, &work)
    });
    assert!(
        has_exact_path_event(&events, WatchEventKind::Rescan, &work),
        "ENOTDIR on replaced ancestor must emit terminal Rescan even when idle, got: {events:?}"
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");
    let eof = rt.block_on(async { tokio::time::timeout(Duration::from_secs(2), stream.recv()).await });
    assert!(matches!(eof, Ok(None)), "expected EOF after ENOTDIR termination, got: {eof:?}");
    assert!(watcher.watched_paths().is_empty());

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_unpaired_dir_move_in_move_out_then_plain_file_build_retracts_spurious_rename() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let ext_dir = outside.join("ext_dir");
    let ext_plain = outside.join("ext_plain");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir_all(&ext_dir).expect("create outside/ext_dir");
    std::fs::write(&ext_plain, b"plain file").expect("write outside/ext_plain");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    let child = PausedWatcherChild::spawn(&root, false, true, &[], 30);
    child.pause();

    // Move external REAL directory into `root/build`, move it back out, and create plain file `root/build`.
    let in_build = root.join("build");
    std::fs::rename(&ext_dir, &in_build).expect("outside/ext_dir -> root/build");
    std::fs::rename(&in_build, outside.join("ext_dir_out")).expect("root/build -> outside/ext_dir_out");
    std::fs::write(&in_build, b"reused as plain file").expect("create plain file root/build");

    child.resume();
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &in_build)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &in_build),
        "explicit plain file Created(build) must be delivered, got: {events:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&events, WatchEventKind::Renamed, &in_build),
        "spurious Renamed(build) from ignored real directory move must be retracted, got: {events:?}"
    );
    drop(child);

    // Control: standalone move-in of an external plain file to `root/build` still emits `Renamed(build)`.
    std::fs::remove_file(&in_build).expect("remove root/build");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    std::fs::rename(&ext_plain, &in_build).expect("outside/ext_plain -> root/build");
    let ctrl_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &in_build)
    });
    assert!(
        has_exact_path_event(&ctrl_events, WatchEventKind::Renamed, &in_build),
        "standalone move-in of plain file to `build` must still emit Renamed(build), got: {ctrl_events:?}"
    );
    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_saturated_cache_moved_out_subdir_suppresses_stale_child_events() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir(&outside).expect("create outside");

    // Pre-populate > 32,768 files to saturate PathTypeTracker with respectGitignore = false.
    let bulk = root.join("bulk");
    std::fs::create_dir(&bulk).expect("create bulk");
    for d in 0..64u32 {
        let sub = bulk.join(format!("d{d:02}"));
        std::fs::create_dir(&sub).expect("create bulk sub");
        for f in 0..513u32 {
            std::fs::File::create(sub.join(format!("f{f:03}"))).expect("create bulk file");
        }
    }

    let child = PausedWatcherChild::spawn(&root, true, false, &[], 25);

    // Create `root/a` AFTER saturation and confirm its recursive subwatch is active via a real probe file.
    let dir_a = root.join("a");
    let probe = dir_a.join("probe.txt");
    std::fs::create_dir(&dir_a).expect("create root/a");
    std::fs::write(&probe, b"probe").expect("write root/a/probe.txt");
    let probe_events = child.wait_events_until(Duration::from_secs(5), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &probe)
    });
    assert!(
        PausedWatcherChild::has_logged(&probe_events, WatchEventKind::Created, &probe),
        "expected subwatch probe event before pause, got: {probe_events:?}"
    );
    // Write a second probe after `Created(probe)` to ensure the OS subwatch on `root/a` is active.
    let probe2 = dir_a.join("probe2.txt");
    std::fs::write(&probe2, b"probe2").expect("write root/a/probe2.txt");
    let probe2_events = child.wait_events_until(Duration::from_secs(5), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &probe2)
    });
    assert!(
        PausedWatcherChild::has_logged(&probe2_events, WatchEventKind::Created, &probe2),
        "expected second subwatch probe event confirming active inotify wd on root/a, got: {probe2_events:?}"
    );

    // Pause watcher, move `root/a` -> `outside/a`, and immediately create `outside/a/new.txt`.
    child.pause();
    let outside_a = outside.join("a");
    let stale_in_tree = dir_a.join("new.txt");
    std::fs::rename(&dir_a, &outside_a).expect("move root/a -> outside/a");
    std::fs::write(outside_a.join("new.txt"), b"outside").expect("write outside/a/new.txt");
    child.resume();

    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Renamed, &dir_a)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        !PausedWatcherChild::has_any_path(&events, &stale_in_tree),
        "saturated cache must not leak stale moved-out child root/a/new.txt: {events:?}"
    );

    // Recreate `root/a` and verify legitimate child events resume normally.
    std::fs::create_dir(&dir_a).expect("recreate root/a");
    let recreated = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &dir_a)
    });
    assert!(PausedWatcherChild::has_logged(&recreated, WatchEventKind::Created, &dir_a));

    let legit = dir_a.join("legit.txt");
    std::fs::write(&legit, b"legit").expect("write root/a/legit.txt");
    let after = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &legit)
    });
    assert!(
        PausedWatcherChild::has_logged(&after, WatchEventKind::Created, &legit),
        "recreated root/a/legit.txt must be delivered normally, got: {after:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn paused_rename_a_to_b_then_c_to_a_then_write_b_never_emits_a_new() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let root = std::fs::canonicalize(outer.path()).expect("canon root");
    let dir_a = root.join("a");
    let dir_b = root.join("b");
    let dir_c = root.join("c");
    std::fs::create_dir(&dir_a).expect("create a");
    std::fs::create_dir(&dir_c).expect("create c");

    let child = PausedWatcherChild::spawn(&root, true, false, &[], 25);
    child.pause();

    // Same-read-cycle sequence: rename(a, b) -> rename(c, a) -> write(b/new.txt).
    let stale_a_new = dir_a.join("new.txt");
    let real_b_new = dir_b.join("new.txt");
    std::fs::rename(&dir_a, &dir_b).expect("rename a -> b");
    std::fs::rename(&dir_c, &dir_a).expect("rename c -> a");
    std::fs::write(&real_b_new, b"belongs to b").expect("write b/new.txt");

    child.resume();
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &real_b_new)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        !PausedWatcherChild::has_any_path(&events, &stale_a_new),
        "b/new.txt must never be misattributed to reused dir a/new.txt: {events:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &real_b_new)
            || PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &root),
        "expected Created(b/new.txt) or Rescan(root), got: {events:?}"
    );

    // Subsequent write inside the new `a/` (formerly `c/`) after the 250ms move-replace
    // conflict window expires must deliver normally.
    std::thread::sleep(Duration::from_millis(160));
    let legit_a = dir_a.join("after_reuse.txt");
    std::fs::write(&legit_a, b"belongs to new a").expect("write a/after_reuse.txt");
    let after = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &legit_a)
    });
    assert!(
        PausedWatcherChild::has_logged(&after, WatchEventKind::Created, &legit_a),
        "expected Created(a/after_reuse.txt), got: {after:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn deleting_recreated_dir_file_inside_conflict_window_never_emits_removed_for_renamed_dir() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let root = std::fs::canonicalize(outer.path()).expect("canon root");
    let dir_a = root.join("a");
    let dir_b = root.join("b");
    std::fs::create_dir(&dir_a).expect("create a");
    let a_x = dir_a.join("x.txt");
    let b_x = dir_b.join("x.txt");
    std::fs::write(&a_x, b"original x").expect("write a/x.txt");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(10),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // Rename `a` -> `b` (preserving `b/x.txt`), recreate `a/` with both `a/x.txt` and `a/probe.txt`,
    // wait for `Created(a/probe.txt)` to confirm the new OS watch on `a/` is active while still
    // inside the 250ms recreated-conflict window, then delete ONLY `a/x.txt`.
    let a_probe = dir_a.join("probe.txt");
    std::fs::rename(&dir_a, &dir_b).expect("rename a -> b");
    std::fs::create_dir(&dir_a).expect("recreate a");
    std::fs::write(&a_x, b"recreated x").expect("write recreated a/x.txt");
    std::fs::write(&a_probe, b"probe").expect("write a/probe.txt");

    let _ = collect_events_until(&mut rx, Duration::from_millis(180), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &a_probe)
    });

    // Delete `a/x.txt` while `b/x.txt` remains intact.
    std::fs::remove_file(&a_x).expect("remove recreated a/x.txt");
    assert!(b_x.exists(), "b/x.txt must still exist on disk");

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Removed, &a_x)
            || has_exact_path_event(evs, WatchEventKind::Rescan, &root)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(120));
    let combined: Vec<FileEvent> = events.into_iter().chain(extra).collect();

    assert!(
        has_exact_path_event(&combined, WatchEventKind::Removed, &a_x)
            || has_exact_path_event(&combined, WatchEventKind::Rescan, &root),
        "expected Removed(a/x.txt) or Rescan(root), got: {combined:?}"
    );
    assert!(
        !has_exact_path_event(&combined, WatchEventKind::Removed, &b_x),
        "must never falsely emit Removed(b/x.txt) when only a/x.txt was deleted: {combined:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_exact_cache_boundary_dir_rename_and_file_create_recovers_via_created_or_rescan() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let root = std::fs::canonicalize(outer.path()).expect("canon root");

    // Pre-create exactly 32,766 entries under `root` (`bulk` + 63 subdirs + 32,702 files = 32,766;
    // combined with `root` itself = 32,767 tracked paths, 1 slot shy of MAX_TRACKED_PATHS = 32,768).
    let bulk = root.join("bulk");
    std::fs::create_dir(&bulk).expect("create bulk");
    let mut created_entries = 1usize; // `bulk`
    for d in 0..63u32 {
        let sub = bulk.join(format!("d{d:02}"));
        std::fs::create_dir(&sub).expect("create bulk sub");
        created_entries += 1;
        let files_in_sub = if d < 62 { 519 } else { 32_766 - created_entries };
        for f in 0..files_in_sub {
            std::fs::File::create(sub.join(format!("f{f:03}"))).expect("create bulk file");
            created_entries += 1;
        }
    }
    assert_eq!(created_entries, 32_766);

    let child = PausedWatcherChild::spawn(&root, true, false, &["*.rs"], 25);
    child.pause();

    let dir_a = root.join("a");
    let dir_b = root.join("b");
    let main_rs = dir_b.join("main.rs");
    std::fs::create_dir(&dir_a).expect("mkdir a");
    std::fs::rename(&dir_a, &dir_b).expect("rename a -> b");
    std::fs::write(&main_rs, b"fn main() {}\n").expect("write b/main.rs");

    child.resume();
    let events = child.wait_events_until(Duration::from_secs(5), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &main_rs)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &main_rs)
            || PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &root),
        "exact cache boundary dir rename + main.rs must emit Created(b/main.rs) or Rescan(root), got: {events:?}"
    );
    drop(child);

    // Control: unsaturated directory rename does NOT emit spurious Rescan(root).
    let small_dir = tempfile::tempdir().expect("small tempdir");
    let small_root = std::fs::canonicalize(small_dir.path()).expect("canon small");
    let small_a = small_root.join("a");
    let small_b = small_root.join("b");
    std::fs::create_dir(&small_a).expect("create small a");
    let small_root_str = small_root.to_string_lossy().into_owned();
    let sys = make_system(vec![small_root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: Some(vec!["*.rs".to_owned()]),
        }),
        sys.clone(),
    )
    .expect("new small FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&small_root_str, &sys).expect("watch small");

    std::fs::rename(&small_a, &small_b).expect("rename small a -> b");
    let sentinel = small_b.join("ok.rs");
    std::fs::write(&sentinel, b"fn ok() {}\n").expect("write small b/ok.rs");
    let small_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &sentinel)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = small_events.into_iter().chain(extra).collect();
    assert!(has_exact_path_event(&combined, WatchEventKind::Created, &sentinel));
    assert!(
        !has_exact_path_event(&combined, WatchEventKind::Rescan, &small_root),
        "unsaturated normal directory rename must not emit extra Rescan: {combined:?}"
    );
    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_speculative_dir_move_in_then_paired_rename_to_visible_never_leaks_ignored_build() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let ext_dir = outside.join("ext_dir");
    let ext_plain = outside.join("ext_plain");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir_all(&ext_dir).expect("create outside/ext_dir");
    std::fs::write(&ext_plain, b"plain").expect("write outside/ext_plain");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    let child = PausedWatcherChild::spawn(&root, false, true, &[], 30);
    child.pause();

    // Move external REAL dir into `root/build`, paired-rename `root/build -> root/visible`,
    // and immediately create plain file `root/build`.
    let in_build = root.join("build");
    let in_visible = root.join("visible");
    std::fs::rename(&ext_dir, &in_build).expect("outside/ext_dir -> root/build");
    std::fs::rename(&in_build, &in_visible).expect("root/build -> root/visible");
    std::fs::write(&in_build, b"reused plain file").expect("write plain root/build");

    child.resume();
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &in_build)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &in_build),
        "explicit plain file Created(build) must be delivered, got: {events:?}"
    );
    let build_str = in_build.to_string_lossy();
    assert!(
        !events
            .iter()
            .any(|ev| ev.kind == "renamed" && ev.paths.iter().any(|p| p == build_str.as_ref())),
        "ignored real dir `build/` must not leak into any Renamed event (single or paired): {events:?}"
    );
    drop(child);

    // Reverse control: paired rename of a real plain file (`build -> visible_plain`) DOES report `build`.
    std::fs::remove_file(&in_build).expect("remove plain build");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    let visible_plain = root.join("visible_plain");
    std::fs::rename(&ext_plain, &in_build).expect("outside/ext_plain -> root/build");
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &in_build)
    });
    std::fs::rename(&in_build, &visible_plain).expect("root/build -> root/visible_plain");
    let ctrl_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter().any(|ev| {
            ev.kind == WatchEventKind::Renamed
                && ev.paths.iter().any(|p| p == build_str.as_ref())
                && ev
                    .paths
                    .iter()
                    .any(|p| p == visible_plain.to_string_lossy().as_ref())
        })
    });
    assert!(
        ctrl_events.iter().any(|ev| {
            ev.kind == WatchEventKind::Renamed
                && ev.paths.iter().any(|p| p == build_str.as_ref())
                && ev
                    .paths
                    .iter()
                    .any(|p| p == visible_plain.to_string_lossy().as_ref())
        }),
        "paired rename of real plain file `build -> visible_plain` must preserve both paths, got: {ctrl_events:?}"
    );
    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_zero_debounce_speculative_dir_move_retracts_spurious_rename_while_normal_events_flush() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let ext_dir = outside.join("ext_dir");
    let ext_plain = outside.join("ext_plain");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir_all(&ext_dir).expect("create outside/ext_dir");
    std::fs::write(&ext_plain, b"plain file").expect("write outside/ext_plain");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    // Run with debounce_ms = 0: speculative dir move-in/move-out + plain file reuse must NOT flush
    // a spurious Renamed(build) before the adjacent From(build) retracts it.
    let child = PausedWatcherChild::spawn(&root, false, true, &[], 0);
    child.pause();

    let in_build = root.join("build");
    std::fs::rename(&ext_dir, &in_build).expect("outside/ext_dir -> root/build");
    std::fs::rename(&in_build, outside.join("ext_dir_out")).expect("root/build -> outside/ext_dir_out");
    std::fs::write(&in_build, b"reused as plain file").expect("create plain file root/build");

    child.resume();
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &in_build)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &in_build),
        "debounce_ms=0 must deliver Created(build), got: {events:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&events, WatchEventKind::Renamed, &in_build),
        "debounce_ms=0 must retract spurious Renamed(build) for ignored dir move, got: {events:?}"
    );
    drop(child);

    // Controls with debounce_ms = 0: standalone plain-file move-in to `build` delivers Renamed(build),
    // and normal file creation flushes immediately.
    std::fs::remove_file(&in_build).expect("remove root/build");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(0),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    let normal = root.join("normal_zero.txt");
    std::fs::write(&normal, b"fast").expect("write normal_zero.txt");
    let fast_events = collect_events_until(&mut rx, Duration::from_secs(2), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &normal)
    });
    assert!(
        has_exact_path_event(&fast_events, WatchEventKind::Created, &normal),
        "debounce_ms=0 must deliver normal Created immediately, got: {fast_events:?}"
    );

    std::fs::rename(&ext_plain, &in_build).expect("outside/ext_plain -> root/build");
    let ctrl_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &in_build)
    });
    assert!(
        has_exact_path_event(&ctrl_events, WatchEventKind::Renamed, &in_build),
        "debounce_ms=0 standalone plain-file move-in to `build` must still emit Renamed(build), got: {ctrl_events:?}"
    );
    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn single_file_watch_two_level_ancestor_replaced_by_regular_file_emits_rescan_and_terminates() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let root = std::fs::canonicalize(outer.path()).expect("canon root");
    let dir_p = root.join("p");
    let dir_q = dir_p.join("q");
    let target_file = dir_q.join("file.txt");
    std::fs::create_dir_all(&dir_q).expect("create p/q");
    std::fs::write(&target_file, b"tracked file").expect("write p/q/file.txt");

    let root_str = root.to_string_lossy().into_owned();
    let target_str = target_file.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut stream, _stop) = watcher
        .watch_stream(&target_str, &sys)
        .expect("watch p/q/file.txt");

    // Rename ancestor `/root/p` and replace `/root/p` with a regular file (`ENOTDIR` on `/root/p/q/file.txt`).
    // Keep the moved file completely idle.
    let moved_p = root.join("p_moved");
    std::fs::rename(&dir_p, &moved_p).expect("rename p -> p_moved");
    std::fs::write(&dir_p, b"regular file replacing ancestor p").expect("replace p with regular file");

    let events = recv_stream_until(&mut stream, Duration::from_secs(2), |evs| {
        has_exact_path_event(evs, WatchEventKind::Rescan, &target_file)
            || has_exact_path_event(evs, WatchEventKind::Removed, &target_file)
    });
    assert!(
        has_exact_path_event(&events, WatchEventKind::Rescan, &target_file),
        "single-file watch with ENOTDIR ancestor must emit terminal Rescan before EOF, got: {events:?}"
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");
    let eof = rt.block_on(async { tokio::time::timeout(Duration::from_secs(2), stream.recv()).await });
    assert!(matches!(eof, Ok(None)), "expected EOF after ENOTDIR Rescan, got: {eof:?}");
    assert!(
        watcher.watched_paths().is_empty(),
        "watched_paths must clear after single-file ENOTDIR termination"
    );

    watcher.close();
}

#[test]
fn watch_engine_rejects_overflowing_debounce_and_accepts_valid_boundaries() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let root_str = root.to_string_lossy().into_owned();

    let sys = make_system(vec![root_str.clone()], Some(root.clone()));
    let access = sys.access.clone();
    let paths = sys.paths.clone();
    let data_dir = sys.data_dir.clone().expect("data_dir");

    let target_max = authorize_watch_path(&root_str, &sys).expect("authorize root");
    let (tx_max, _rx_max) = mpsc::unbounded_channel();
    let err = WatchEngine::start(
        target_max,
        ResolvedWatchOptions {
            recursive: true,
            debounce: Duration::MAX,
            respect_gitignore: false,
            ignore_patterns: Vec::new(),
            include_patterns: Vec::new(),
        },
        paths.clone(),
        data_dir.clone(),
        access.clone(),
        tx_max,
    )
    .err()
    .expect("Duration::MAX debounce must fail validation");
    assert_eq!(err.code(), "EINVAL", "expected EINVAL for Duration::MAX, got: {err:?}");

    // Valid boundary 1: Duration::ZERO starts, delivers a real event, and stops cleanly.
    let target_zero = authorize_watch_path(&root_str, &sys).expect("authorize zero");
    let (tx_zero, mut rx_zero) = mpsc::unbounded_channel();
    let mut engine_zero = WatchEngine::start(
        target_zero,
        ResolvedWatchOptions {
            recursive: true,
            debounce: Duration::ZERO,
            respect_gitignore: false,
            ignore_patterns: Vec::new(),
            include_patterns: Vec::new(),
        },
        paths.clone(),
        data_dir.clone(),
        access.clone(),
        tx_zero,
    )
    .expect("Duration::ZERO debounce must succeed");
    let sub_dir = root.join("zero_sub");
    std::fs::create_dir(&sub_dir).expect("create zero_sub");
    let evs = collect_events_until(&mut rx_zero, Duration::from_secs(3), |events| {
        has_exact_path_event(events, WatchEventKind::Created, &sub_dir)
    });
    assert!(has_exact_path_event(&evs, WatchEventKind::Created, &sub_dir));
    engine_zero.stop();

    // Valid boundary 2: u32::MAX milliseconds starts, handles directory creation without panic, and stops cleanly.
    let target_u32 = authorize_watch_path(&root_str, &sys).expect("authorize u32");
    let (tx_u32, _rx_u32) = mpsc::unbounded_channel();
    let mut engine_u32 = WatchEngine::start(
        target_u32,
        ResolvedWatchOptions {
            recursive: true,
            debounce: Duration::from_millis(u64::from(u32::MAX)),
            respect_gitignore: false,
            ignore_patterns: Vec::new(),
            include_patterns: Vec::new(),
        },
        paths,
        data_dir,
        access,
        tx_u32,
    )
    .expect("u32::MAX ms debounce must succeed");
    std::fs::create_dir(root.join("max_u32_sub")).expect("create max_u32_sub");
    std::thread::sleep(Duration::from_millis(40));
    engine_u32.stop();
}

#[cfg(windows)]
#[test]
fn windows_direct_file_watch_does_not_block_exclusive_writer() {
    use std::io::Write;
    use std::os::windows::fs::OpenOptionsExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let file = root.join("exclusive.txt");
    std::fs::write(&file, b"initial").expect("write initial");

    // 1. Baseline: exclusive write (share_mode = 0) succeeds before watching.
    {
        let mut handle = std::fs::OpenOptions::new()
            .write(true)
            .share_mode(0)
            .open(&file)
            .expect("baseline exclusive open must succeed");
        handle.write_all(b"baseline").expect("baseline write");
    }

    let root_str = root.to_string_lossy().into_owned();
    let file_str = file.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&file_str, &sys).expect("watch file");

    // 2. While watching, exclusive write (share_mode = 0) must still succeed without ERROR_SHARING_VIOLATION.
    {
        let mut handle = std::fs::OpenOptions::new()
            .write(true)
            .share_mode(0)
            .open(&file)
            .expect("exclusive open while watching must succeed");
        handle.write_all(b"exclusive update").expect("exclusive write");
    }

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Modified, &file)
    });
    assert!(
        has_exact_path_event(&events, WatchEventKind::Modified, &file),
        "expected Modified after exclusive write, got: {events:?}"
    );
    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_recursive_inotify_overflow_rebuilds_watch_for_new_subdirectory() {
    use paused_child_harness::PausedWatcherChild;

    let max_queued: usize = std::fs::read_to_string("/proc/sys/fs/inotify/max_queued_events")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(16_384);
    const MAX_TESTABLE_INOTIFY_QUEUE: usize = 65_536;
    if max_queued > MAX_TESTABLE_INOTIFY_QUEUE {
        eprintln!(
            "skipping recursive inotify overflow test: host max_queued_events={max_queued} exceeds bounded limit {MAX_TESTABLE_INOTIFY_QUEUE}"
        );
        return;
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let flood_files: Vec<std::path::PathBuf> = (0..32usize)
        .map(|i| {
            let p = root.join(format!("flood_{i}.txt"));
            std::fs::write(&p, b"x").expect("create flood file");
            p
        })
        .collect();

    let child = PausedWatcherChild::spawn(&root, true, false, &["*.rs"], 25);
    child.pause();

    // Fill the paused child's real kernel inotify queue past `max_queued` so `IN_Q_OVERFLOW`
    // is queued and any subsequent `IN_CREATE` is dropped by the kernel.
    let overflow_opens = max_queued + 4_096;
    for i in 0..overflow_opens {
        let _ = std::fs::File::open(&flood_files[i % flood_files.len()]);
    }

    // Create a brand-new subdirectory AFTER the queue has already overflowed.
    let overflow_sub = root.join("overflow_sub");
    std::fs::create_dir(&overflow_sub).expect("create overflow_sub during overflow");

    child.resume();
    let rescan_events = child.wait_events_until(Duration::from_secs(6), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    assert!(
        PausedWatcherChild::has_logged(&rescan_events, WatchEventKind::Rescan, &root),
        "expected Rescan on recursive inotify overflow, got: {rescan_events:?}"
    );

    // Keep the SAME subscription (no re-register): files created and modified inside the
    // overflow-created subdirectory must now be observed because the watcher rebuilt itself.
    let sub_rs = overflow_sub.join("recovered.rs");
    std::fs::write(&sub_rs, b"pub fn one() {}\n").expect("write overflow_sub/recovered.rs");
    let created = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &sub_rs)
    });
    assert!(
        PausedWatcherChild::has_logged(&created, WatchEventKind::Created, &sub_rs),
        "expected Created(overflow_sub/recovered.rs) after overflow rebuild, got: {created:?}"
    );

    std::fs::write(&sub_rs, b"pub fn two() {}\n").expect("modify overflow_sub/recovered.rs");
    let modified = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Modified, &sub_rs)
    });
    assert!(
        PausedWatcherChild::has_logged(&modified, WatchEventKind::Modified, &sub_rs),
        "expected Modified(overflow_sub/recovered.rs) after overflow rebuild, got: {modified:?}"
    );
}

#[test]
fn bounded_watch_stream_coalesces_overflow_into_rescan_and_stop_suppresses_queued_callbacks() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);

    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(0),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .expect("tokio multi_thread runtime");

    // 1. Stalled first callback Promise causes bounded queue (256) to overflow and coalesce into
    // a single Rescan delivered immediately once the Promise settles, even with no new writes.
    let (mut stream, _stop) = watcher.watch_stream(&root_str, &sys).expect("watch_stream");
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let (rescan_tx, rescan_rx) = tokio::sync::oneshot::channel::<Vec<FileEvent>>();
    let (after_tx, after_rx) = tokio::sync::oneshot::channel::<Vec<FileEvent>>();

    let after_file = root.join("after_bounded_overflow.txt");
    let after_clone = after_file.clone();
    let pump = rt.spawn(async move {
        let Some(_first) = stream.recv().await else {
            return;
        };
        let _ = entered_tx.send(());
        // Simulate a hanging JS listener Promise before calling `recv()` again.
        let _ = stream.race_cancel(release_rx).await;

        let next = stream.recv().await.expect("expected coalesced Rescan batch");
        let _ = rescan_tx.send(next);

        loop {
            let Some(batch) = stream.recv().await else {
                break;
            };
            if has_exact_path_event(&batch, WatchEventKind::Created, &after_clone) {
                let _ = after_tx.send(batch);
                break;
            }
        }
    });

    std::fs::write(root.join("trigger_first.txt"), b"first").expect("write trigger_first");
    rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(3), entered_rx)
            .await
            .expect("first callback entered")
            .expect("entered ok");
    });

    // Generate > 256 independent batches while the first callback Promise is blocked.
    for i in 0..320u32 {
        std::fs::write(root.join(format!("burst_{i:03}.txt")), b"b").expect("write burst file");
        std::thread::sleep(Duration::from_millis(2));
    }
    std::thread::sleep(Duration::from_millis(40));

    // Release the blocked Promise with NO further filesystem writes; Rescan must arrive promptly.
    let _ = release_tx.send(());
    let rescan_batch = rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(3), rescan_rx)
            .await
            .expect("Rescan batch after Promise resolves")
            .expect("rescan channel ok")
    });
    #[cfg(not(target_os = "macos"))]
    assert!(
        has_exact_path_event(&rescan_batch, WatchEventKind::Rescan, &root),
        "bounded queue overflow must deliver coalesced Rescan without new events, got: {rescan_batch:?}"
    );
    #[cfg(target_os = "macos")]
    assert!(
        !rescan_batch.is_empty(),
        "FSEvents coalesced burst must still deliver queued or Rescan events after Promise resolves"
    );

    // Subsequent normal file creation continues to be delivered on the same stream.
    std::fs::write(&after_file, b"recovered").expect("write after_bounded_overflow");
    let after_batch = rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(3), after_rx)
            .await
            .expect("normal Created after Rescan")
            .expect("after channel ok")
    });
    assert!(has_exact_path_event(&after_batch, WatchEventKind::Created, &after_file));
    drop(_stop);
    let _ = rt.block_on(pump);

    // 2. Calling `stop()` while the first Promise is still pending suppresses all queued callbacks.
    let (mut stream2, stop2) = watcher.watch_stream(&root_str, &sys).expect("watch_stream 2");
    let (entered2_tx, entered2_rx) = tokio::sync::oneshot::channel::<()>();
    let delivered_after_first = Arc::new(AtomicUsize::new(0));
    let delivered_clone = Arc::clone(&delivered_after_first);
    let pump2 = rt.spawn(async move {
        let Some(_first) = stream2.recv().await else {
            return;
        };
        let _ = entered2_tx.send(());
        if stream2.race_cancel(std::future::pending::<()>()).await.is_none() {
            return;
        }
        while let Some(_batch) = stream2.recv().await {
            delivered_clone.fetch_add(1, Ordering::SeqCst);
        }
    });

    std::fs::write(root.join("trigger_stop.txt"), b"first").expect("write trigger_stop");
    rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(3), entered2_rx)
            .await
            .expect("second stream first callback entered")
            .expect("entered2 ok");
    });
    for i in 0..280u32 {
        std::fs::write(root.join(format!("stop_burst_{i:03}.txt")), b"s").expect("write stop burst");
        std::thread::sleep(Duration::from_millis(1));
    }
    drop(stop2);
    rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(2), pump2)
            .await
            .expect("pump2 exits immediately on stop")
            .expect("pump2 join ok");
    });
    assert_eq!(
        delivered_after_first.load(Ordering::SeqCst),
        0,
        "stop() while Promise is unresolved must suppress all queued callbacks and Rescan"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_direct_file_move_replaced_by_external_symlink_emits_rescan_and_eof() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let allowed = outer_canon.join("allowed");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&allowed).expect("create allowed");
    std::fs::create_dir(&outside).expect("create outside");

    let target_a = allowed.join("a.txt");
    let outside_secret = outside.join("secret.txt");
    std::fs::write(&target_a, b"watched a").expect("write a.txt");
    std::fs::write(&outside_secret, b"external secret").expect("write outside/secret.txt");

    // 1. Move watched file away and immediately replace its path with a symlink outside granted root.
    let child = PausedWatcherChild::spawn_with_grant(&target_a, &allowed, false, false, &[], 25);
    child.pause();
    let moved_a = outside.join("moved_a.txt");
    std::fs::rename(&target_a, &moved_a).expect("move a.txt outside");
    std::os::unix::fs::symlink(&outside_secret, &target_a).expect("symlink a.txt -> outside/secret.txt");
    child.resume();

    let events = child.wait_events_until(Duration::from_secs(4), |evs| evs.iter().any(|ev| ev.kind == "eof"));
    assert!(
        events.iter().any(|ev| ev.kind == "eof"),
        "expected EOF after terminal MOVE_SELF replaced by external symlink, got: {events:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &target_a),
        "expected terminal Rescan(allowed/a.txt) instead of silent EOF, got: {events:?}"
    );
    assert!(
        !PausedWatcherChild::has_any_path(&events, &outside_secret)
            && !PausedWatcherChild::has_any_path(&events, &moved_a),
        "external target paths must never leak into events: {events:?}"
    );
    drop(child);

    // 2. Control: simply moving watched file away without replacement still emits Renamed + EOF.
    let target_b = allowed.join("b.txt");
    std::fs::write(&target_b, b"watched b").expect("write b.txt");
    let child_ctrl = PausedWatcherChild::spawn_with_grant(&target_b, &allowed, false, false, &[], 25);
    child_ctrl.pause();
    std::fs::rename(&target_b, outside.join("moved_b.txt")).expect("move b.txt outside");
    child_ctrl.resume();

    let ctrl_events =
        child_ctrl.wait_events_until(Duration::from_secs(4), |evs| evs.iter().any(|ev| ev.kind == "eof"));
    assert!(
        PausedWatcherChild::has_logged(&ctrl_events, WatchEventKind::Renamed, &target_b),
        "plain move-away of watched file must still emit Renamed(b.txt), got: {ctrl_events:?}"
    );
    assert!(ctrl_events.iter().any(|ev| ev.kind == "eof"));
}

#[cfg(unix)]
#[test]
fn symlink_outside_granted_root_returns_access_denied_for_both_missing_and_unsearchable_targets() {
    use std::os::unix::fs::PermissionsExt;

    struct RestorePerms(std::path::PathBuf);
    impl Drop for RestorePerms {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let allowed = outer_canon.join("allowed");
    let outside_searchable = outer_canon.join("outside_searchable");
    let outside_locked = outer_canon.join("outside_locked");
    let inner_locked = allowed.join("inner_locked");
    std::fs::create_dir_all(&inner_locked).expect("create allowed/inner_locked");
    std::fs::create_dir(&outside_searchable).expect("create outside_searchable");
    std::fs::create_dir(&outside_locked).expect("create outside_locked");

    std::fs::set_permissions(&outside_locked, std::fs::Permissions::from_mode(0o000))
        .expect("chmod 000 outside_locked");
    let _restore_ext = RestorePerms(outside_locked.clone());
    std::fs::set_permissions(&inner_locked, std::fs::Permissions::from_mode(0o000))
        .expect("chmod 000 inner_locked");
    let _restore_in = RestorePerms(inner_locked.clone());

    let allowed_str = allowed.to_string_lossy().into_owned();
    let sys = make_system(vec![allowed_str], None);
    let mut watcher = FileWatcher::new(None, sys.clone()).expect("new FileWatcher");

    // External symlink targets must return identical ERR_ACCESS_DENIED regardless of ENOENT vs EACCES.
    let ext_missing_link = allowed.join("ext_missing_link");
    let ext_locked_link = allowed.join("ext_locked_link");
    let ext_rel_locked_link = allowed.join("ext_rel_locked_link");
    let ext_dir_link = allowed.join("ext_dir_link");
    std::os::unix::fs::symlink(outside_searchable.join("no_such.txt"), &ext_missing_link)
        .expect("symlink ext_missing");
    std::os::unix::fs::symlink(outside_locked.join("secret.txt"), &ext_locked_link)
        .expect("symlink ext_locked");
    std::os::unix::fs::symlink("../outside_locked/secret.txt", &ext_rel_locked_link)
        .expect("symlink ext_rel_locked");
    std::os::unix::fs::symlink(&outside_locked, &ext_dir_link).expect("symlink ext_dir_link");

    for (label, candidate) in [
        ("external missing symlink", ext_missing_link),
        ("external unsearchable symlink", ext_locked_link),
        ("external relative unsearchable symlink", ext_rel_locked_link),
        (
            "intermediate external unsearchable dir symlink",
            ext_dir_link.join("secret.txt"),
        ),
    ] {
        let err = watcher
            .watch_channel(&candidate.to_string_lossy(), &sys)
            .expect_err(label);
        assert_eq!(
            err.code(),
            "ERR_ACCESS_DENIED",
            "{label} must return ERR_ACCESS_DENIED, got: {err:?}"
        );
    }

    // Controls inside the granted root continue returning ENOENT and EACCES respectively.
    let in_missing_link = allowed.join("in_missing_link");
    let in_locked_link = allowed.join("in_locked_link");
    std::os::unix::fs::symlink(allowed.join("missing_inside.txt"), &in_missing_link)
        .expect("symlink in_missing");
    std::os::unix::fs::symlink(inner_locked.join("inside_sub.txt"), &in_locked_link)
        .expect("symlink in_locked");

    let in_missing_err = watcher
        .watch_channel(&in_missing_link.to_string_lossy(), &sys)
        .expect_err("internal dangling symlink must fail");
    assert_eq!(
        in_missing_err.code(),
        "ENOENT",
        "internal dangling symlink must return ENOENT, got: {in_missing_err:?}"
    );

    if std::fs::symlink_metadata(inner_locked.join("inside_sub.txt"))
        .is_err_and(|e| e.kind() == std::io::ErrorKind::PermissionDenied)
    {
        let in_locked_err = watcher
            .watch_channel(&in_locked_link.to_string_lossy(), &sys)
            .expect_err("internal unsearchable symlink must fail");
        assert_eq!(
            in_locked_err.code(),
            "EACCES",
            "internal unsearchable symlink must return EACCES, got: {in_locked_err:?}"
        );
    }

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_dir_whitelist_gitignore_suppresses_spurious_rename_for_file_moved_then_reused_as_dir() {
    use paused_child_harness::PausedWatcherChild;

    for debounce_ms in [0u32, 30u32] {
        let outer = tempfile::tempdir().expect("outer tempdir");
        let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
        let root = outer_canon.join("watched");
        let outside = outer_canon.join("outside");
        let ext_plain = outside.join("ext_plain");
        let ext_dir = outside.join("ext_dir");
        std::fs::create_dir(&root).expect("create root");
        std::fs::create_dir_all(&ext_dir).expect("create outside/ext_dir");
        std::fs::write(&ext_plain, b"ignored plain file").expect("write outside/ext_plain");
        // Ignore plain file `/build`, whitelist directory `!/build/`.
        std::fs::write(root.join(".gitignore"), "/build\n!/build/\n").expect("write .gitignore");

        let child = PausedWatcherChild::spawn(&root, false, true, &[], debounce_ms);
        child.pause();

        let in_build = root.join("build");
        std::fs::rename(&ext_plain, &in_build).expect("outside/ext_plain -> root/build");
        std::fs::rename(&in_build, outside.join("ext_plain_out"))
            .expect("root/build -> outside/ext_plain_out");
        std::fs::create_dir(&in_build).expect("mkdir root/build/");

        child.resume();
        let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
            PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &in_build)
        });
        std::thread::sleep(Duration::from_millis(120));
        let events = child.read_events();

        assert!(
            PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &in_build),
            "debounce={debounce_ms}: whitelisted dir Created(build) must be delivered, got: {events:?}"
        );
        assert!(
            !PausedWatcherChild::has_logged(&events, WatchEventKind::Renamed, &in_build),
            "debounce={debounce_ms}: excluded plain file move must not leak Renamed(build) under !/build/: {events:?}"
        );
        drop(child);

        // Control: moving a stable external real directory into `root/build/` DOES emit Renamed(build).
        std::fs::remove_dir(&in_build).expect("remove dir build");
        let root_str = root.to_string_lossy().into_owned();
        let sys = make_system(vec![root_str.clone()], None);
        let mut watcher = FileWatcher::new(
            Some(WatchOptions {
                recursive: Some(false),
                debounce_ms: Some(debounce_ms),
                respect_gitignore: Some(true),
                ignore_patterns: None,
                include_patterns: None,
            }),
            sys.clone(),
        )
        .expect("new FileWatcher");
        let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

        std::fs::rename(&ext_dir, &in_build).expect("outside/ext_dir -> root/build");
        let ctrl_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
            has_exact_path_event(evs, WatchEventKind::Renamed, &in_build)
        });
        assert!(
            has_exact_path_event(&ctrl_events, WatchEventKind::Renamed, &in_build),
            "debounce={debounce_ms}: stable whitelisted dir move-in must emit Renamed(build), got: {ctrl_events:?}"
        );
        watcher.close();
    }
}

#[test]
fn event_coalescer_monotonic_clock_prevents_late_rename_from_rewinding_debounce() {
    let mut coalescer = EventCoalescer::new(Duration::from_millis(100));
    let t0 = Instant::now();
    let foo = std::path::PathBuf::from("/workspace/foo.txt");
    let build = std::path::PathBuf::from("/workspace/build");

    // 1. Insert a modification at t0 + 10ms, then insert a delayed speculative rename stamped t0.
    coalescer.push(WatchEventKind::Modified, vec![foo.clone()], t0 + Duration::from_millis(10));
    coalescer.push(WatchEventKind::Renamed, vec![build.clone()], t0);

    // Clock must stay at t0 + 10ms (must NOT rewind to t0 and flush early at t0 + 100ms).
    assert!(
        !coalescer.should_flush(t0 + Duration::from_millis(100)),
        "late event with earlier timestamp must not rewind debounce deadline"
    );

    // 2. A second modification of the same file at t0 + 105ms coalesces into the same batch.
    coalescer.push(WatchEventKind::Modified, vec![foo.clone()], t0 + Duration::from_millis(105));
    coalescer.push_error(
        vec![build.clone()],
        "earlier error".to_owned(),
        "EIO".to_owned(),
        t0 + Duration::from_millis(50),
    );
    assert!(
        !coalescer.should_flush(t0 + Duration::from_millis(200)),
        "push_error with earlier timestamp must not rewind debounce deadline"
    );
    assert!(coalescer.should_flush(t0 + Duration::from_millis(205)));

    let flushed = coalescer.flush();
    let modified_count = flushed
        .iter()
        .filter(|ev| ev.kind == WatchEventKind::Modified && ev.paths == vec!["/workspace/foo.txt"])
        .count();
    assert_eq!(
        modified_count, 1,
        "both modifications must coalesce into a single Modified event: {flushed:?}"
    );
    assert!(
        flushed
            .iter()
            .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths == vec!["/workspace/build"]),
        "delayed Renamed event must be preserved in the flushed batch: {flushed:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn paused_hard_linked_file_unlinked_and_replaced_by_external_symlink_emits_rescan_and_eof() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let allowed = outer_canon.join("allowed");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&allowed).expect("create allowed");
    std::fs::create_dir(&outside).expect("create outside");

    let target_a = allowed.join("a.txt");
    let sibling_a = allowed.join("a_sibling.txt");
    let outside_secret = outside.join("secret.txt");
    std::fs::write(&target_a, b"hard linked a").expect("write a.txt");
    std::fs::hard_link(&target_a, &sibling_a).expect("hard_link a -> a_sibling");
    std::fs::write(&outside_secret, b"external secret").expect("write outside/secret.txt");

    // 1. Unlink hard-linked `a.txt` (keeping sibling hard link so no DELETE_SELF fires) and
    // immediately replace `a.txt` with a symlink pointing outside granted root.
    let child = PausedWatcherChild::spawn_with_grant(&target_a, &allowed, false, false, &[], 25);
    child.pause();
    std::fs::remove_file(&target_a).expect("unlink a.txt");
    std::os::unix::fs::symlink(&outside_secret, &target_a).expect("symlink a.txt -> outside/secret.txt");
    child.resume();

    let events = child.wait_events_until(Duration::from_secs(4), |evs| evs.iter().any(|ev| ev.kind == "eof"));
    assert!(
        events.iter().any(|ev| ev.kind == "eof"),
        "expected EOF after hard-linked file replaced by external symlink, got: {events:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &target_a),
        "expected terminal Rescan(allowed/a.txt) before EOF instead of silent termination, got: {events:?}"
    );
    assert!(
        !PausedWatcherChild::has_any_path(&events, &outside_secret),
        "external symlink target must never leak into events: {events:?}"
    );
    drop(child);

    // 2. Control: unlink hard-linked `b.txt` without replacement still emits Removed(b.txt) + EOF.
    let target_b = allowed.join("b.txt");
    let sibling_b = allowed.join("b_sibling.txt");
    std::fs::write(&target_b, b"hard linked b").expect("write b.txt");
    std::fs::hard_link(&target_b, &sibling_b).expect("hard_link b -> b_sibling");

    let child_ctrl = PausedWatcherChild::spawn_with_grant(&target_b, &allowed, false, false, &[], 25);
    child_ctrl.pause();
    std::fs::remove_file(&target_b).expect("unlink b.txt");
    child_ctrl.resume();

    let ctrl_events =
        child_ctrl.wait_events_until(Duration::from_secs(4), |evs| evs.iter().any(|ev| ev.kind == "eof"));
    assert!(
        PausedWatcherChild::has_logged(&ctrl_events, WatchEventKind::Removed, &target_b),
        "plain unlink of hard-linked file must emit Removed(b.txt) before EOF, got: {ctrl_events:?}"
    );
    assert!(ctrl_events.iter().any(|ev| ev.kind == "eof"));
}

#[cfg(target_os = "linux")]
#[test]
fn confirmed_speculative_plain_file_move_in_then_later_move_out_emits_exact_renamed_without_rescan() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    let ext_plain = outside.join("plain_in");
    std::fs::write(&ext_plain, b"plain file").expect("write outside/plain_in");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // 1. Move plain file into `root/build` and wait for confirmed `Renamed(build)`.
    let in_build = root.join("build");
    std::fs::rename(&ext_plain, &in_build).expect("outside/plain_in -> root/build");
    let move_in_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &in_build)
    });
    assert!(
        has_exact_path_event(&move_in_events, WatchEventKind::Renamed, &in_build),
        "expected confirmed Renamed(build) on move-in, got: {move_in_events:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    // 2. Independently move confirmed plain file `root/build` back out: must emit exact Renamed(build)
    // without spurious Rescan.
    std::fs::rename(&in_build, outside.join("plain_out")).expect("root/build -> outside/plain_out");
    let move_out_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &in_build)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = move_out_events.into_iter().chain(extra).collect();

    assert!(
        has_exact_path_event(&combined, WatchEventKind::Renamed, &in_build),
        "moving out already-confirmed plain file `build` must emit exact Renamed(build), got: {combined:?}"
    );
    assert!(
        !has_exact_path_event(&combined, WatchEventKind::Rescan, &root),
        "confirmed plain file move-out must not emit spurious Rescan(root), got: {combined:?}"
    );

    watcher.close();
}

#[cfg(unix)]
#[test]
fn dangling_symlink_to_exact_granted_file_returns_enoent_and_watches_once_created() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon tempdir");
    let target = root.join("target.txt");
    let granted_link = root.join("link");
    let unauth_link = root.join("unauth_link");
    std::os::unix::fs::symlink("target.txt", &granted_link).expect("symlink link -> target.txt");
    std::os::unix::fs::symlink("other.txt", &unauth_link).expect("symlink unauth_link -> other.txt");

    // Grant ONLY the exact non-existent file `root/target.txt`, NOT its parent directory `root/`.
    let target_str = target.to_string_lossy().into_owned();
    let sys = make_system(vec![target_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");

    // 1. Direct path and dangling symlink to the exact granted target both return ENOENT.
    let direct_err = watcher
        .watch_channel(&target_str, &sys)
        .expect_err("missing direct granted target must fail");
    assert_eq!(direct_err.code(), "ENOENT", "direct path got: {direct_err:?}");

    let link_str = granted_link.to_string_lossy().into_owned();
    let link_err = watcher
        .watch_channel(&link_str, &sys)
        .expect_err("dangling symlink to exact granted target must fail with ENOENT");
    assert_eq!(
        link_err.code(),
        "ENOENT",
        "dangling symlink to exact granted file must return ENOENT, got: {link_err:?}"
    );

    // 2. Dangling symlink to an unauthorized sibling still returns ERR_ACCESS_DENIED.
    let unauth_err = watcher
        .watch_channel(&unauth_link.to_string_lossy(), &sys)
        .expect_err("dangling symlink to unauthorized target must be denied");
    assert_eq!(
        unauth_err.code(),
        "ERR_ACCESS_DENIED",
        "unauthorized dangling symlink must return ERR_ACCESS_DENIED, got: {unauth_err:?}"
    );

    // 3. Once the granted file is created, registering via the original symlink path succeeds.
    std::fs::write(&target, b"initial").expect("create target.txt");
    let (mut rx, _stop) = watcher
        .watch_channel(&link_str, &sys)
        .expect("watching symlink once granted target exists must succeed");
    std::fs::write(&target, b"updated").expect("modify target.txt");
    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Modified, &target)
    });
    assert!(
        has_exact_path_event(&events, WatchEventKind::Modified, &target),
        "expected Modified(target.txt) after registering via symlink, got: {events:?}"
    );

    watcher.close();
}

#[cfg(windows)]
#[test]
fn windows_recursive_dir_rename_does_not_emit_created_for_existing_children() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let dir_a = root.join("a");
    let dir_b = root.join("b");
    let ext_dir = outside.join("ext_dir");
    std::fs::create_dir_all(&dir_a).expect("create root/a");
    std::fs::create_dir_all(&ext_dir).expect("create outside/ext_dir");
    std::fs::write(dir_a.join("existing.txt"), b"preexisting").expect("write a/existing.txt");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(30),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // 1. Rename directory `a` -> `b` containing pre-existing `existing.txt`.
    std::fs::rename(&dir_a, &dir_b).expect("rename a -> b");
    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Renamed, &dir_b)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(120));
    let combined: Vec<FileEvent> = events.into_iter().chain(extra).collect();
    assert!(has_event_for(&combined, WatchEventKind::Renamed, &dir_b));
    assert!(
        !has_exact_path_event(&combined, WatchEventKind::Created, &dir_b.join("existing.txt")),
        "Windows internal dir rename must not synthesize Created for pre-existing child: {combined:?}"
    );

    // 2. Move external directory into `root/ext_dir` and create a new file inside it.
    let in_ext = root.join("ext_dir");
    std::fs::rename(&ext_dir, &in_ext).expect("move outside/ext_dir -> root/ext_dir");
    let fresh = in_ext.join("fresh.txt");
    std::fs::write(&fresh, b"fresh").expect("write root/ext_dir/fresh.txt");
    let after = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &fresh)
    });
    assert!(
        has_exact_path_event(&after, WatchEventKind::Created, &fresh),
        "new file created inside moved-in dir on Windows must emit Created, got: {after:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_recursive_inotify_overflow_target_replaced_by_external_symlink_emits_rescan_and_eof_without_leaking_error()
 {
    use std::os::unix::fs::PermissionsExt;

    use paused_child_harness::PausedWatcherChild;

    struct RestorePerms(std::path::PathBuf);
    impl Drop for RestorePerms {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let max_queued: usize = std::fs::read_to_string("/proc/sys/fs/inotify/max_queued_events")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(16_384);
    const MAX_TESTABLE_INOTIFY_QUEUE: usize = 65_536;
    if max_queued > MAX_TESTABLE_INOTIFY_QUEUE {
        eprintln!(
            "skipping overflow symlink replacement test: host max_queued_events={max_queued} exceeds bounded limit {MAX_TESTABLE_INOTIFY_QUEUE}"
        );
        return;
    }

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let allowed = outer_canon.join("allowed");
    let work = allowed.join("work");
    let outside = outer_canon.join("outside");
    let outside_locked = outside.join("locked");
    std::fs::create_dir_all(&work).expect("create allowed/work");
    std::fs::create_dir_all(&outside_locked).expect("create outside/locked");
    std::fs::set_permissions(&outside_locked, std::fs::Permissions::from_mode(0o000))
        .expect("chmod 000 outside/locked");
    let _restore = RestorePerms(outside_locked.clone());

    let flood_files: Vec<std::path::PathBuf> = (0..32usize)
        .map(|i| {
            let p = work.join(format!("flood_{i}.txt"));
            std::fs::write(&p, b"x").expect("create flood file");
            p
        })
        .collect();

    let child = PausedWatcherChild::spawn_with_grant(&work, &allowed, true, false, &[], 25);
    child.pause();

    // Overflow the paused child's inotify queue so `IN_Q_OVERFLOW` arrives on resume.
    for i in 0..(max_queued + 4_096) {
        let _ = std::fs::File::open(&flood_files[i % flood_files.len()]);
    }

    // Move `allowed/work` away and replace it with a symlink pointing to `outside`
    // (which contains an unreadable `000` subdirectory `outside/locked`).
    let moved_work = outside.join("moved_work");
    std::fs::rename(&work, &moved_work).expect("move allowed/work outside");
    std::os::unix::fs::symlink(&outside, &work).expect("symlink allowed/work -> outside");

    child.resume();
    let events = child.wait_events_until(Duration::from_secs(6), |evs| evs.iter().any(|ev| ev.kind == "eof"));

    assert!(
        events.iter().any(|ev| ev.kind == "eof"),
        "expected EOF after overflow target replaced by external symlink, got: {events:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &work),
        "expected terminal Rescan(allowed/work) instead of rebuilding watch onto external symlink, got: {events:?}"
    );
    assert!(
        !events.iter().any(|ev| ev.kind == "error"),
        "must not traverse outside symlink and leak EACCES from outside/locked: {events:?}"
    );
    let outside_str = outside.to_string_lossy();
    assert!(
        !events
            .iter()
            .any(|ev| ev.paths.iter().any(|p| p.starts_with(outside_str.as_ref()))),
        "external paths must never appear in events: {events:?}"
    );
}

#[cfg(unix)]
#[test]
fn non_recursive_dir_watch_ignores_symlinks_and_special_files_without_leaking_errors() {
    use std::os::unix::fs::PermissionsExt;

    struct RestorePerms(std::path::PathBuf);
    impl Drop for RestorePerms {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let allowed = outer_canon.join("allowed");
    let work = allowed.join("work");
    let outside = outer_canon.join("outside");
    std::fs::create_dir_all(&work).expect("create allowed/work");
    std::fs::create_dir(&outside).expect("create outside");

    let ext_readable = outside.join("readable.txt");
    let ext_unreadable = outside.join("unreadable.txt");
    std::fs::write(&ext_readable, b"ext readable").expect("write ext_readable");
    std::fs::write(&ext_unreadable, b"ext unreadable").expect("write ext_unreadable");
    std::fs::set_permissions(&ext_unreadable, std::fs::Permissions::from_mode(0o000))
        .expect("chmod 000 ext_unreadable");
    let _restore = RestorePerms(ext_unreadable.clone());

    let regular = work.join("regular.txt");
    std::fs::write(&regular, b"initial").expect("write regular.txt");
    std::os::unix::fs::symlink(&ext_unreadable, work.join("link_ext_unreadable"))
        .expect("symlink ext_unreadable");
    std::os::unix::fs::symlink(&ext_readable, work.join("link_ext_readable")).expect("symlink ext_readable");
    std::os::unix::fs::symlink(outside.join("dangling_missing.txt"), work.join("link_dangling"))
        .expect("symlink dangling");

    // Create a real FIFO special file if `mkfifo` is available on the host.
    let fifo_path = work.join("named_pipe");
    let _ = std::process::Command::new("mkfifo").arg(&fifo_path).status();

    let allowed_str = allowed.to_string_lossy().into_owned();
    let work_str = work.to_string_lossy().into_owned();
    let sys = make_system(vec![allowed_str], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher
        .watch_channel(&work_str, &sys)
        .expect("watch allowed/work");

    // Mutate external symlink target, add another dangling symlink, and modify the real regular child.
    std::fs::write(&ext_readable, b"ext updated").expect("update ext_readable");
    std::os::unix::fs::symlink(outside.join("dangling_2.txt"), work.join("link_dangling_2"))
        .expect("symlink dangling_2");
    std::fs::write(&regular, b"regular updated").expect("update regular.txt");

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Modified, &regular)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = events.into_iter().chain(extra).collect();

    assert!(
        has_exact_path_event(&combined, WatchEventKind::Modified, &regular),
        "regular child file modification must emit Modified, got: {combined:?}"
    );
    assert!(
        !combined.iter().any(|ev| ev.kind == WatchEventKind::Error),
        "symlinks and special files in watched dir must not emit EACCES/ENOENT errors: {combined:?}"
    );
    let outside_str = outside.to_string_lossy();
    assert!(
        !combined
            .iter()
            .any(|ev| ev.paths.iter().any(|p| p.starts_with(outside_str.as_ref()))),
        "external symlink target changes must not appear in events: {combined:?}"
    );

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn filtered_unpaired_speculative_move_in_stabilizes_and_later_move_out_emits_no_spurious_rescan() {
    // Part A: `.gitignore` = `build/` filters moved-in directory `root/build/`.
    let outer_a = tempfile::tempdir().expect("outer_a tempdir");
    let outer_a_canon = std::fs::canonicalize(outer_a.path()).expect("canon outer_a");
    let root_a = outer_a_canon.join("watched");
    let outside_a = outer_a_canon.join("outside");
    let ext_dir_1 = outside_a.join("ext_dir_1");
    let ext_dir_2 = outside_a.join("ext_dir_2");
    std::fs::create_dir(&root_a).expect("create root_a");
    std::fs::create_dir_all(&ext_dir_1).expect("create ext_dir_1");
    std::fs::create_dir_all(&ext_dir_2).expect("create ext_dir_2");
    std::fs::write(root_a.join(".gitignore"), "build/\n").expect("write .gitignore");

    let root_a_str = root_a.to_string_lossy().into_owned();
    let sys_a = make_system(vec![root_a_str.clone()], None);
    let mut watcher_a = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_a.clone(),
    )
    .expect("new watcher_a");
    let (mut rx_a, _stop_a) = watcher_a
        .watch_channel(&root_a_str, &sys_a)
        .expect("watch root_a");

    let in_build_a = root_a.join("build");
    std::fs::rename(&ext_dir_1, &in_build_a).expect("move ext_dir_1 -> root_a/build");
    // Wait past SPECULATIVE_RENAME_HOLD (20ms) + debounce_ms (25ms) so speculative entry confirms & clears.
    std::thread::sleep(Duration::from_millis(100));
    std::fs::rename(&in_build_a, outside_a.join("ext_dir_1_out")).expect("move root_a/build out");

    // Also verify move-in -> stabilize -> rmdir of filtered directory emits no spurious Rescan.
    std::fs::rename(&ext_dir_2, &in_build_a).expect("move ext_dir_2 -> root_a/build");
    std::thread::sleep(Duration::from_millis(100));
    std::fs::remove_dir(&in_build_a).expect("rmdir root_a/build");

    let sentinel_a = root_a.join("after_a.txt");
    std::fs::write(&sentinel_a, b"done").expect("write sentinel_a");
    let evs_a = collect_events_until(&mut rx_a, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &sentinel_a)
    });
    let extra_a = drain_quiet(&mut rx_a, Duration::from_millis(100));
    let combined_a: Vec<FileEvent> = evs_a.into_iter().chain(extra_a).collect();

    assert!(has_exact_path_event(&combined_a, WatchEventKind::Created, &sentinel_a));
    assert!(
        !has_exact_path_event(&combined_a, WatchEventKind::Renamed, &in_build_a),
        "filtered directory `build/` must not emit Renamed: {combined_a:?}"
    );
    assert!(
        !has_exact_path_event(&combined_a, WatchEventKind::Rescan, &root_a),
        "stabilized filtered directory move-out and matching rmdir must not emit spurious Rescan: {combined_a:?}"
    );
    watcher_a.close();

    // Part B: symmetric `.gitignore` = `/build\n!/build/\n` filters moved-in plain file `root/build`.
    let outer_b = tempfile::tempdir().expect("outer_b tempdir");
    let outer_b_canon = std::fs::canonicalize(outer_b.path()).expect("canon outer_b");
    let root_b = outer_b_canon.join("watched");
    let outside_b = outer_b_canon.join("outside");
    let ext_plain = outside_b.join("ext_plain");
    std::fs::create_dir(&root_b).expect("create root_b");
    std::fs::create_dir(&outside_b).expect("create outside_b");
    std::fs::write(&ext_plain, b"ignored plain file").expect("write ext_plain");
    std::fs::write(root_b.join(".gitignore"), "/build\n!/build/\n").expect("write .gitignore");

    let root_b_str = root_b.to_string_lossy().into_owned();
    let sys_b = make_system(vec![root_b_str.clone()], None);
    let mut watcher_b = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_b.clone(),
    )
    .expect("new watcher_b");
    let (mut rx_b, _stop_b) = watcher_b
        .watch_channel(&root_b_str, &sys_b)
        .expect("watch root_b");

    let in_build_b = root_b.join("build");
    std::fs::rename(&ext_plain, &in_build_b).expect("move ext_plain -> root_b/build");
    std::thread::sleep(Duration::from_millis(100));
    std::fs::rename(&in_build_b, outside_b.join("ext_plain_out")).expect("move root_b/build out");

    let sentinel_b = root_b.join("after_b.txt");
    std::fs::write(&sentinel_b, b"done").expect("write sentinel_b");
    let evs_b = collect_events_until(&mut rx_b, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &sentinel_b)
    });
    let extra_b = drain_quiet(&mut rx_b, Duration::from_millis(100));
    let combined_b: Vec<FileEvent> = evs_b.into_iter().chain(extra_b).collect();

    assert!(has_exact_path_event(&combined_b, WatchEventKind::Created, &sentinel_b));
    assert!(
        !has_exact_path_event(&combined_b, WatchEventKind::Renamed, &in_build_b),
        "filtered plain file `build` must not emit Renamed: {combined_b:?}"
    );
    assert!(
        !has_exact_path_event(&combined_b, WatchEventKind::Rescan, &root_b),
        "stabilized filtered plain file move-out must not emit spurious Rescan: {combined_b:?}"
    );
    watcher_b.close();
}

#[cfg(windows)]
#[test]
fn windows_root_relative_and_drive_relative_symlink_targets_outside_grant_return_access_denied() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let allowed = outer_canon.join("allowed");
    std::fs::create_dir(&allowed).expect("create allowed");

    let root_rel_link = allowed.join("root_rel_link");
    if let Err(err) = std::os::windows::fs::symlink_file(r"\outside_missing_root_rel.txt", &root_rel_link) {
        if err.raw_os_error() == Some(1314) {
            eprintln!("skipping Windows symlink test: ERROR_PRIVILEGE_NOT_HELD");
            return;
        }
        panic!("create root-relative symlink: {err}");
    }
    let drive_rel_link = allowed.join("drive_rel_link");
    std::os::windows::fs::symlink_file("Z:outside_missing_drive_rel.txt", &drive_rel_link)
        .expect("create drive-relative symlink");

    let allowed_str = allowed.to_string_lossy().into_owned();
    let sys = make_system(vec![allowed_str], None);
    let mut watcher = FileWatcher::new(None, sys.clone()).expect("new FileWatcher");

    let root_rel_err = watcher
        .watch_channel(&root_rel_link.to_string_lossy(), &sys)
        .expect_err("root-relative external symlink must be denied");
    assert_eq!(root_rel_err.code(), "ERR_ACCESS_DENIED", "got: {root_rel_err:?}");

    let drive_rel_err = watcher
        .watch_channel(&drive_rel_link.to_string_lossy(), &sys)
        .expect_err("drive-relative symlink must fail closed with ERR_ACCESS_DENIED");
    assert_eq!(drive_rel_err.code(), "ERR_ACCESS_DENIED", "got: {drive_rel_err:?}");

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_speculative_rename_burst_exceeding_capacity_never_silently_drops_events() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(root.join(".gitignore"), "item_*/\n").expect("write .gitignore");

    const BURST_COUNT: usize = 1_025;
    for i in 0..BURST_COUNT {
        std::fs::write(outside.join(format!("item_{i:04}")), b"p").expect("create outside item");
    }

    let child = PausedWatcherChild::spawn(&root, false, true, &[], 25);
    child.pause();
    for i in 0..BURST_COUNT {
        let name = format!("item_{i:04}");
        std::fs::rename(outside.join(&name), root.join(&name)).expect("move item into watched");
    }
    child.resume();

    let events = child.wait_events_until(Duration::from_secs(20), |evs| {
        if PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root) {
            return true;
        }
        let renamed_count = evs
            .iter()
            .filter(|ev| ev.kind == "renamed" && ev.paths.iter().any(|p| p.contains("/item_")))
            .count();
        renamed_count >= BURST_COUNT
    });
    let has_rescan = PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &root);
    let unique_renamed: std::collections::HashSet<&str> = events
        .iter()
        .filter(|ev| ev.kind == "renamed")
        .flat_map(|ev| ev.paths.iter().map(String::as_str))
        .filter(|p| p.contains("/item_"))
        .collect();
    assert!(
        has_rescan || unique_renamed.len() >= BURST_COUNT,
        "burst of {BURST_COUNT} speculative renames must emit Rescan or all {BURST_COUNT} Renamed events, got rescan={has_rescan}, renamed={}",
        unique_renamed.len()
    );
    drop(child);

    // Control: moving a single plain file emits exact Renamed without spurious Rescan.
    let ctrl_outer = tempfile::tempdir().expect("ctrl tempdir");
    let ctrl_canon = std::fs::canonicalize(ctrl_outer.path()).expect("canon ctrl");
    let ctrl_root = ctrl_canon.join("watched");
    let ctrl_out = ctrl_canon.join("outside");
    std::fs::create_dir(&ctrl_root).expect("create ctrl_root");
    std::fs::create_dir(&ctrl_out).expect("create ctrl_out");
    std::fs::write(ctrl_root.join(".gitignore"), "item_*/\n").expect("write ctrl .gitignore");
    let single_src = ctrl_out.join("item_single");
    let single_dst = ctrl_root.join("item_single");
    std::fs::write(&single_src, b"one").expect("write item_single");

    let ctrl_str = ctrl_root.to_string_lossy().into_owned();
    let sys = make_system(vec![ctrl_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new ctrl FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&ctrl_str, &sys).expect("watch ctrl_root");

    std::fs::rename(&single_src, &single_dst).expect("move item_single");
    let ctrl_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &single_dst)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(80));
    let combined: Vec<FileEvent> = ctrl_events.into_iter().chain(extra).collect();
    assert!(has_exact_path_event(&combined, WatchEventKind::Renamed, &single_dst));
    assert!(
        !has_exact_path_event(&combined, WatchEventKind::Rescan, &ctrl_root),
        "single speculative plain-file move-in must not emit spurious Rescan: {combined:?}"
    );
    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_dir_rename_tracker_moved_out_overflow_retains_same_burst_suppression() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir(&outside).expect("create outside");

    const PREFILL_COUNT: usize = 1_023;
    for i in 0..PREFILL_COUNT {
        std::fs::create_dir(root.join(format!("m_{i:04}"))).expect("create prefill dir");
    }
    let dir_a = root.join("a");
    let dir_b = root.join("b");
    std::fs::create_dir(&dir_a).expect("create a");
    std::fs::create_dir(&dir_b).expect("create b");

    let child = PausedWatcherChild::spawn(&root, true, false, &[], 25);

    // Move out 1,023 temporary subdirs first so `moved_out.len() == 1023`.
    for i in 0..PREFILL_COUNT {
        let name = format!("m_{i:04}");
        std::fs::rename(root.join(&name), outside.join(&name)).expect("move out prefill dir");
    }
    let last_prefill = root.join(format!("m_{:04}", PREFILL_COUNT - 1));
    let prefill_done = child.wait_events_until(Duration::from_secs(6), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Renamed, &last_prefill)
    });
    assert!(
        PausedWatcherChild::has_logged(&prefill_done, WatchEventKind::Renamed, &last_prefill),
        "expected prefill move-out events before pause"
    );

    // Pause watcher and move out `a` (1024th) and `b` (1025th -> evicts oldest `m_0000`, keeps `a`),
    // then immediately write `outside/a/secret.txt`.
    child.pause();
    let outside_a = outside.join("a");
    let outside_b = outside.join("b");
    let stale_a_secret = dir_a.join("secret.txt");
    std::fs::rename(&dir_a, &outside_a).expect("move a outside");
    std::fs::rename(&dir_b, &outside_b).expect("move b outside");
    std::fs::write(outside_a.join("secret.txt"), b"external secret").expect("write outside/a/secret.txt");
    child.resume();

    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Renamed, &dir_b)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        !PausedWatcherChild::has_any_path(&events, &stale_a_secret),
        "evicting oldest moved_out entry must retain same-burst `a` suppression and never emit root/a/secret.txt: {events:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &root),
        "evicting active moved_out entry at capacity must emit Rescan(root)"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn paused_dir_rename_tracker_renames_overflow_retains_same_burst_remapping() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let root = std::fs::canonicalize(outer.path()).expect("canon root");

    const PREFILL_COUNT: usize = 1_023;
    for i in 0..PREFILL_COUNT {
        std::fs::create_dir(root.join(format!("r_{i:04}"))).expect("create prefill rename dir");
    }
    let dir_a = root.join("a");
    let dir_b = root.join("b");
    let dir_c = root.join("c");
    let dir_d = root.join("d");
    std::fs::create_dir(&dir_a).expect("create a");
    std::fs::create_dir(&dir_c).expect("create c");

    let child = PausedWatcherChild::spawn(&root, true, false, &[], 25);

    // Perform 1,023 directory renames first so `renames.len() == 1023`.
    for i in 0..PREFILL_COUNT {
        std::fs::rename(root.join(format!("r_{i:04}")), root.join(format!("r2_{i:04}")))
            .expect("prefill rename");
    }
    let last_dest = root.join(format!("r2_{:04}", PREFILL_COUNT - 1));
    let prefill_done = child.wait_events_until(Duration::from_secs(12), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Renamed, &last_dest)
    });
    assert!(
        PausedWatcherChild::has_logged(&prefill_done, WatchEventKind::Renamed, &last_dest),
        "expected prefill rename events before pause"
    );

    // Pause watcher and execute rename(a, b) (1024th) -> rename(c, d) (1025th -> evicts oldest
    // `r_0000`, keeps `a -> b`) -> write(b/new.txt).
    child.pause();
    let stale_a_new = dir_a.join("new.txt");
    let real_b_new = dir_b.join("new.txt");
    std::fs::rename(&dir_a, &dir_b).expect("rename a -> b");
    std::fs::rename(&dir_c, &dir_d).expect("rename c -> d");
    std::fs::write(&real_b_new, b"belongs to b").expect("write b/new.txt");
    child.resume();

    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &real_b_new)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        !PausedWatcherChild::has_any_path(&events, &stale_a_new),
        "evicting oldest rename mapping must retain same-burst `a -> b` and never emit root/a/new.txt: {events:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &real_b_new)
            || PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &root),
        "expected Created(b/new.txt) or Rescan(root)"
    );
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &root),
        "evicting active rename entry at capacity must emit Rescan(root)"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn pending_dir_scans_burst_exceeding_capacity_emits_rescan_while_small_burst_does_not() {
    use paused_child_harness::PausedWatcherChild;

    // 1. Burst creating 1,025 subdirectories while paused so all `Create(Folder)` events arrive
    // inside the same debounce window, overflowing `pending_dir_scans` (cap 1,024) and emitting
    // `Rescan(root)` instead of silently dropping deferred scans.
    let big_dir = tempfile::tempdir().expect("big tempdir");
    let big_root = std::fs::canonicalize(big_dir.path()).expect("canon big");
    let child = PausedWatcherChild::spawn(&big_root, true, false, &["*.rs"], 2_500);
    child.pause();
    for i in 0..1_025usize {
        std::fs::create_dir(big_root.join(format!("d_{i:04}"))).expect("create burst subdir");
    }
    let early_rs = big_root.join("d_0000").join("early.rs");
    std::fs::write(&early_rs, b"pub fn early() {}\n").expect("write early.rs");
    child.resume();

    let big_events = child.wait_events_until(Duration::from_secs(12), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &big_root)
    });
    assert!(
        PausedWatcherChild::has_logged(&big_events, WatchEventKind::Rescan, &big_root),
        "creating 1,025 subdirs in one burst must emit Rescan(root), got: {big_events:?}"
    );
    drop(child);

    // 2. Control: small burst of 10 subdirectories emits Created(ok.rs) without spurious Rescan.
    let small_dir = tempfile::tempdir().expect("small tempdir");
    let small_root = std::fs::canonicalize(small_dir.path()).expect("canon small");
    let small_str = small_root.to_string_lossy().into_owned();
    let sys_small = make_system(vec![small_str.clone()], None);
    let mut watcher_small = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(100),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: Some(vec!["*.rs".to_owned()]),
        }),
        sys_small.clone(),
    )
    .expect("new watcher_small");
    let (mut rx_small, _stop_small) = watcher_small
        .watch_channel(&small_str, &sys_small)
        .expect("watch small");

    for i in 0..10usize {
        std::fs::create_dir(small_root.join(format!("s_{i:02}"))).expect("create small subdir");
    }
    let ok_rs = small_root.join("s_00").join("ok.rs");
    std::fs::write(&ok_rs, b"pub fn ok() {}\n").expect("write ok.rs");

    let small_events = collect_events_until(&mut rx_small, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &ok_rs)
            || has_exact_path_event(evs, WatchEventKind::Modified, &ok_rs)
    });
    let extra = drain_quiet(&mut rx_small, Duration::from_millis(120));
    let combined: Vec<FileEvent> = small_events.into_iter().chain(extra).collect();
    assert!(
        has_exact_path_event(&combined, WatchEventKind::Created, &ok_rs)
            || has_exact_path_event(&combined, WatchEventKind::Modified, &ok_rs),
        "expected Created or Modified for ok.rs, got: {combined:?}"
    );
    assert!(
        !has_exact_path_event(&combined, WatchEventKind::Rescan, &small_root),
        "creating 10 subdirs must not emit spurious Rescan(root): {combined:?}"
    );
    watcher_small.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_ancestor_recreate_preserves_descendant_moved_out_and_renamed_conflicts() {
    use paused_child_harness::PausedWatcherChild;

    // 1. Descendant moved out before ancestor rmdir + mkdir must not leak outside/c/secret.txt.
    let outer_1 = tempfile::tempdir().expect("outer_1 tempdir");
    let outer_1_canon = std::fs::canonicalize(outer_1.path()).expect("canon outer_1");
    let root_1 = outer_1_canon.join("watched");
    let outside_1 = outer_1_canon.join("outside");
    let a1 = root_1.join("a");
    let a1_c = a1.join("c");
    std::fs::create_dir_all(&a1_c).expect("create root_1/a/c");
    std::fs::create_dir(&outside_1).expect("create outside_1");

    let child_1 = PausedWatcherChild::spawn(&root_1, true, false, &[], 25);
    child_1.pause();
    let outside_c = outside_1.join("c");
    let stale_a_c_secret = a1_c.join("secret.txt");
    std::fs::rename(&a1_c, &outside_c).expect("rename a/c -> outside/c");
    std::fs::remove_dir(&a1).expect("rmdir a");
    std::fs::create_dir(&a1).expect("mkdir a");
    std::fs::write(outside_c.join("secret.txt"), b"external secret").expect("write outside/c/secret.txt");
    child_1.resume();

    let _ = child_1.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &a1)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_1)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_1 = child_1.read_events();
    assert!(
        !PausedWatcherChild::has_any_path(&evs_1, &stale_a_c_secret),
        "ancestor recreate must preserve descendant moved-out conflict and never emit root/a/c/secret.txt: {evs_1:?}"
    );
    drop(child_1);

    // 2. Descendant renamed in-tree before ancestor rmdir + mkdir must not emit stale root/a/c/new.txt.
    let outer_2 = tempfile::tempdir().expect("outer_2 tempdir");
    let root_2 = std::fs::canonicalize(outer_2.path()).expect("canon outer_2");
    let a2 = root_2.join("a");
    let a2_c = a2.join("c");
    let b2 = root_2.join("b");
    std::fs::create_dir_all(&a2_c).expect("create root_2/a/c");

    let child_2 = PausedWatcherChild::spawn(&root_2, true, false, &[], 25);
    child_2.pause();
    let stale_a_c_new = a2_c.join("new.txt");
    let real_b_new = b2.join("new.txt");
    std::fs::rename(&a2_c, &b2).expect("rename a/c -> b");
    std::fs::remove_dir(&a2).expect("rmdir a");
    std::fs::create_dir(&a2).expect("mkdir a");
    std::fs::write(&real_b_new, b"belongs to b").expect("write b/new.txt");
    child_2.resume();

    let _ = child_2.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &real_b_new)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_2)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_2 = child_2.read_events();
    assert!(
        !PausedWatcherChild::has_any_path(&evs_2, &stale_a_c_new),
        "ancestor recreate must preserve descendant rename conflict and never emit root/a/c/new.txt: {evs_2:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&evs_2, WatchEventKind::Created, &real_b_new)
            || PausedWatcherChild::has_logged(&evs_2, WatchEventKind::Rescan, &root_2),
        "expected Created(b/new.txt) or Rescan(root), got: {evs_2:?}"
    );

    // 3. Control: recreating `root/a/c` and writing `root/a/c/legit.txt` delivers Created normally.
    std::fs::create_dir(&a2_c).expect("mkdir recreated a/c");
    let legit = a2_c.join("legit.txt");
    std::fs::write(&legit, b"legit").expect("write a/c/legit.txt");
    let after = child_2.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &legit)
    });
    assert!(
        PausedWatcherChild::has_logged(&after, WatchEventKind::Created, &legit),
        "expected Created(a/c/legit.txt) after recreating a/c, got: {after:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn paused_recreated_conflict_followed_by_rename_or_move_out_stays_ambiguous_until_window_expires() {
    use paused_child_harness::PausedWatcherChild;

    // 1. rename(a, outside/a) -> mkdir(a) -> rename(a, c) -> write(outside/a/secret.txt):
    // must never emit root/c/secret.txt.
    let outer_1 = tempfile::tempdir().expect("outer_1 tempdir");
    let outer_1_canon = std::fs::canonicalize(outer_1.path()).expect("canon outer_1");
    let root_1 = outer_1_canon.join("watched");
    let outside_1 = outer_1_canon.join("outside");
    let a1 = root_1.join("a");
    let c1 = root_1.join("c");
    std::fs::create_dir_all(&a1).expect("create root_1/a");
    std::fs::create_dir(&outside_1).expect("create outside_1");

    let child_1 = PausedWatcherChild::spawn(&root_1, true, false, &[], 25);
    child_1.pause();
    let outside_a1 = outside_1.join("a");
    let stale_c_secret = c1.join("secret.txt");
    let stale_a_secret = a1.join("secret.txt");
    std::fs::rename(&a1, &outside_a1).expect("rename a -> outside/a");
    std::fs::create_dir(&a1).expect("mkdir a");
    std::fs::rename(&a1, &c1).expect("rename a -> c");
    std::fs::write(outside_a1.join("secret.txt"), b"secret").expect("write outside/a/secret.txt");
    child_1.resume();

    let _ = child_1.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Renamed, &c1)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_1)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_1 = child_1.read_events();
    assert!(
        !PausedWatcherChild::has_any_path(&evs_1, &stale_c_secret)
            && !PausedWatcherChild::has_any_path(&evs_1, &stale_a_secret),
        "recreated conflict followed by rename(a, c) must never emit root/c/secret.txt or root/a/secret.txt: {evs_1:?}"
    );
    drop(child_1);

    // 2. rename(a, b) -> mkdir(a) -> rename(a, outside/a) -> write(b/existing.txt):
    // must deliver Modified(b/existing.txt) or Rescan(root) (not silently suppressed by moved_out[a]).
    let outer_2 = tempfile::tempdir().expect("outer_2 tempdir");
    let outer_2_canon = std::fs::canonicalize(outer_2.path()).expect("canon outer_2");
    let root_2 = outer_2_canon.join("watched");
    let outside_2 = outer_2_canon.join("outside");
    let a2 = root_2.join("a");
    let b2 = root_2.join("b");
    std::fs::create_dir_all(&a2).expect("create root_2/a");
    std::fs::create_dir(&outside_2).expect("create outside_2");
    std::fs::write(a2.join("existing.txt"), b"before").expect("write a/existing.txt");

    let child_2 = PausedWatcherChild::spawn(&root_2, true, false, &[], 25);
    child_2.pause();
    let b_existing = b2.join("existing.txt");
    std::fs::rename(&a2, &b2).expect("rename a -> b");
    std::fs::create_dir(&a2).expect("mkdir a");
    std::fs::rename(&a2, outside_2.join("a")).expect("rename a -> outside/a");
    std::fs::write(&b_existing, b"after update").expect("modify b/existing.txt");
    child_2.resume();

    let evs_2 = child_2.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Modified, &b_existing)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_2)
    });
    assert!(
        PausedWatcherChild::has_logged(&evs_2, WatchEventKind::Modified, &b_existing)
            || PausedWatcherChild::has_logged(&evs_2, WatchEventKind::Rescan, &root_2),
        "expected Modified(b/existing.txt) or Rescan(root), got: {evs_2:?}"
    );
    drop(child_2);

    // 3. Control after >250ms conflict window expires: rename(a, b) -> mkdir(a) -> wait >250ms ->
    // rename(a, c) -> write(c/ok.txt) delivers Created(c/ok.txt) without spurious Rescan.
    let outer_3 = tempfile::tempdir().expect("outer_3 tempdir");
    let root_3 = std::fs::canonicalize(outer_3.path()).expect("canon outer_3");
    let a3 = root_3.join("a");
    let b3 = root_3.join("b");
    let c3 = root_3.join("c");
    std::fs::create_dir(&a3).expect("create root_3/a");

    let root_3_str = root_3.to_string_lossy().into_owned();
    let sys_3 = make_system(vec![root_3_str.clone()], None);
    let mut watcher_3 = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_3.clone(),
    )
    .expect("new watcher_3");
    let (mut rx_3, _stop_3) = watcher_3
        .watch_channel(&root_3_str, &sys_3)
        .expect("watch root_3");

    std::fs::rename(&a3, &b3).expect("rename a -> b");
    std::fs::create_dir(&a3).expect("mkdir a");
    let _ = collect_events_until(&mut rx_3, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &a3)
    });
    let _ = drain_quiet(&mut rx_3, Duration::from_millis(80));
    std::thread::sleep(Duration::from_millis(300));

    std::fs::rename(&a3, &c3).expect("rename a -> c after conflict window");
    let c_ok = c3.join("ok.txt");
    std::fs::write(&c_ok, b"ok").expect("write c/ok.txt");
    let after_3 = collect_events_until(&mut rx_3, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &c_ok)
    });
    let extra_3 = drain_quiet(&mut rx_3, Duration::from_millis(100));
    let combined_3: Vec<FileEvent> = after_3.into_iter().chain(extra_3).collect();
    assert!(has_exact_path_event(&combined_3, WatchEventKind::Created, &c_ok));
    assert!(
        !has_exact_path_event(&combined_3, WatchEventKind::Rescan, &root_3),
        "expired conflict window (>250ms) must not emit spurious Rescan: {combined_3:?}"
    );
    watcher_3.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_speculative_queue_overflow_evicts_oldest_and_never_leaks_ignored_dir_as_renamed() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(root.join(".gitignore"), "item_*/\n").expect("write .gitignore");

    const PREFILL: usize = 1_023;
    for i in 0..PREFILL {
        std::fs::write(outside.join(format!("item_{i:04}")), b"f").expect("create prefill item");
    }
    let ext_dir = outside.join("ext_dir");
    let ext_item_b = outside.join("item_b");
    std::fs::create_dir(&ext_dir).expect("create outside/ext_dir");
    std::fs::write(&ext_item_b, b"b").expect("create outside/item_b");

    let child = PausedWatcherChild::spawn(&root, false, true, &[], 25);
    child.pause();

    // Fill 1,023 speculative slots, then in the same paused batch:
    // 1,024th: move ignored dir `outside/ext_dir -> root/item_a`
    // 1,025th: move `outside/item_b -> root/item_b` (evicts ONLY oldest `item_0000`, keeping `item_a` speculative)
    // move out `root/item_a -> outside/ext_dir_out` and create plain file `root/item_a`.
    for i in 0..PREFILL {
        let name = format!("item_{i:04}");
        std::fs::rename(outside.join(&name), root.join(&name)).expect("move prefill item");
    }
    let item_a = root.join("item_a");
    let item_b = root.join("item_b");
    std::fs::rename(&ext_dir, &item_a).expect("move ext_dir -> item_a");
    std::fs::rename(&ext_item_b, &item_b).expect("move item_b -> root/item_b");
    std::fs::rename(&item_a, outside.join("ext_dir_out")).expect("move item_a out");
    std::fs::write(&item_a, b"plain file item_a").expect("create plain file item_a");

    child.resume();
    let _ = child.wait_events_until(Duration::from_secs(20), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &item_a)
            && PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &item_a),
        "expected Created(root/item_a), got: {events:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &root),
        "expected Rescan(root) on speculative queue overflow, got: {events:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&events, WatchEventKind::Renamed, &item_a),
        "evicting oldest speculative entry must keep `item_a` speculative and never leak ignored dir as Renamed(item_a)"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn paused_speculative_dir_paired_rename_with_reused_dest_never_leaks_ignored_build() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let ext_dir = outside.join("ext_dir");
    let ext_plain = outside.join("ext_plain");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir_all(&ext_dir).expect("create outside/ext_dir");
    std::fs::write(&ext_plain, b"plain").expect("write outside/ext_plain");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    let child = PausedWatcherChild::spawn(&root, false, true, &[], 25);
    child.pause();

    // Move ignored external dir into `build`, paired-rename `build -> visible`, move `visible` out,
    // and reuse BOTH `visible` and `build` as plain files so live probe on `visible` sees a file.
    let in_build = root.join("build");
    let in_visible = root.join("visible");
    std::fs::rename(&ext_dir, &in_build).expect("ext_dir -> build");
    std::fs::rename(&in_build, &in_visible).expect("build -> visible");
    std::fs::rename(&in_visible, outside.join("ext_dir_out")).expect("visible -> outside");
    std::fs::write(&in_visible, b"plain visible").expect("write plain visible");
    std::fs::write(&in_build, b"plain build").expect("write plain build");

    child.resume();
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &in_build)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &in_build),
        "expected Created(root/build) for plain file reuse, got: {events:?}"
    );
    let build_str = in_build.to_string_lossy();
    assert!(
        !events
            .iter()
            .any(|ev| ev.kind == "renamed" && ev.paths.iter().any(|p| p == build_str.as_ref())),
        "speculative paired rename with reused dest must never leak ignored `build/` into Renamed: {events:?}"
    );
    drop(child);

    // Control: already-confirmed plain file `build` paired-renamed to `visible_plain` still delivers both paths.
    std::fs::remove_file(&in_build).expect("remove build");
    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    let visible_plain = root.join("visible_plain");
    std::fs::rename(&ext_plain, &in_build).expect("ext_plain -> build");
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &in_build)
    });
    std::fs::rename(&in_build, &visible_plain).expect("build -> visible_plain");
    let ctrl_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter().any(|ev| {
            ev.kind == WatchEventKind::Renamed
                && ev.paths.iter().any(|p| p == build_str.as_ref())
                && ev
                    .paths
                    .iter()
                    .any(|p| p == visible_plain.to_string_lossy().as_ref())
        })
    });
    assert!(
        ctrl_events.iter().any(|ev| {
            ev.kind == WatchEventKind::Renamed
                && ev.paths.iter().any(|p| p == build_str.as_ref())
                && ev
                    .paths
                    .iter()
                    .any(|p| p == visible_plain.to_string_lossy().as_ref())
        }),
        "confirmed plain file paired rename must preserve both paths, got: {ctrl_events:?}"
    );
    watcher.close();
}

#[cfg(windows)]
#[test]
fn windows_recreated_directory_delete_within_250ms_emits_removed_without_rescan() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let root = std::fs::canonicalize(outer.path()).expect("canon root");
    let dir_a = root.join("a");
    let dir_b = root.join("b");
    std::fs::create_dir(&dir_a).expect("create a");
    let a_x = dir_a.join("x.txt");
    let b_x = dir_b.join("x.txt");
    std::fs::write(&a_x, b"original x").expect("write a/x.txt");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(15),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    std::fs::rename(&dir_a, &dir_b).expect("rename a -> b");
    std::fs::create_dir(&dir_a).expect("recreate a");
    std::fs::write(&a_x, b"recreated x").expect("write recreated a/x.txt");
    std::fs::remove_file(&a_x).expect("remove recreated a/x.txt within 250ms");

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Removed, &a_x)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = events.into_iter().chain(extra).collect();

    assert!(
        has_exact_path_event(&combined, WatchEventKind::Removed, &a_x),
        "Windows recreated dir delete within 250ms must deliver Removed(a/x.txt), got: {combined:?}"
    );
    assert!(
        !has_exact_path_event(&combined, WatchEventKind::Rescan, &root),
        "Windows must not run inotify DirRenameTracker or emit spurious Rescan: {combined:?}"
    );
    assert!(!has_exact_path_event(&combined, WatchEventKind::Removed, &b_x));

    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_recreated_child_inside_renamed_parent_invalidates_remapped_moved_out_and_rename() {
    use paused_child_harness::PausedWatcherChild;

    // Variant A: rename(a, b) -> rename(b/c, outside/c) -> mkdir(b/c), then after >250ms write b/c/legit.txt.
    let outer_a = tempfile::tempdir().expect("outer_a tempdir");
    let outer_a_canon = std::fs::canonicalize(outer_a.path()).expect("canon outer_a");
    let root_a = outer_a_canon.join("watched");
    let outside_a = outer_a_canon.join("outside");
    let a1 = root_a.join("a");
    let a1_c = a1.join("c");
    let b1 = root_a.join("b");
    let b1_c = b1.join("c");
    std::fs::create_dir_all(&a1_c).expect("create root_a/a/c");
    std::fs::create_dir(&outside_a).expect("create outside_a");

    let child_a = PausedWatcherChild::spawn(&root_a, true, false, &[], 25);
    child_a.pause();
    std::fs::rename(&a1, &b1).expect("rename a -> b");
    std::fs::rename(&b1_c, outside_a.join("c")).expect("rename b/c -> outside/c");
    std::fs::create_dir(&b1_c).expect("mkdir b/c");
    child_a.resume();

    let created_bc = child_a.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &b1_c)
    });
    assert!(
        PausedWatcherChild::has_logged(&created_bc, WatchEventKind::Created, &b1_c),
        "expected Created(root/b/c), got: {created_bc:?}"
    );
    std::thread::sleep(Duration::from_millis(300));

    let legit_a = b1_c.join("legit.txt");
    std::fs::write(&legit_a, b"legit a").expect("write b/c/legit.txt");
    let after_a = child_a.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &legit_a)
    });
    assert!(
        PausedWatcherChild::has_logged(&after_a, WatchEventKind::Created, &legit_a),
        "recreated b/c must invalidate remapped moved_out[b/c] and emit Created(b/c/legit.txt), got: {after_a:?}"
    );
    drop(child_a);

    // Variant B: rename(a, b) -> rename(b/c, b/d) -> mkdir(b/c), then after >250ms write b/c/legit.txt.
    let outer_b = tempfile::tempdir().expect("outer_b tempdir");
    let root_b = std::fs::canonicalize(outer_b.path()).expect("canon outer_b");
    let a2 = root_b.join("a");
    let a2_c = a2.join("c");
    let b2 = root_b.join("b");
    let b2_c = b2.join("c");
    let b2_d = b2.join("d");
    std::fs::create_dir_all(&a2_c).expect("create root_b/a/c");

    let child_b = PausedWatcherChild::spawn(&root_b, true, false, &[], 25);
    child_b.pause();
    std::fs::rename(&a2, &b2).expect("rename a -> b");
    std::fs::rename(&b2_c, &b2_d).expect("rename b/c -> b/d");
    std::fs::create_dir(&b2_c).expect("mkdir b/c");
    child_b.resume();

    let created_bc2 = child_b.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &b2_c)
    });
    assert!(
        PausedWatcherChild::has_logged(&created_bc2, WatchEventKind::Created, &b2_c),
        "expected Created(root/b/c), got: {created_bc2:?}"
    );
    std::thread::sleep(Duration::from_millis(300));

    let legit_b = b2_c.join("legit.txt");
    let wrong_bd = b2_d.join("legit.txt");
    std::fs::write(&legit_b, b"legit b").expect("write b/c/legit.txt");
    let _ = child_b.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &legit_b)
    });
    std::thread::sleep(Duration::from_millis(100));
    let after_b = child_b.read_events();
    assert!(
        PausedWatcherChild::has_logged(&after_b, WatchEventKind::Created, &legit_b),
        "recreated b/c must invalidate remapped renames[b/c] and emit Created(b/c/legit.txt), got: {after_b:?}"
    );
    assert!(
        !PausedWatcherChild::has_any_path(&after_b, &wrong_bd),
        "recreated b/c/legit.txt must never be misattributed to b/d/legit.txt: {after_b:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn paused_conflict_dest_renamed_or_moved_out_marks_conflict_ambiguous_without_misattributing_to_reused_dir() {
    use paused_child_harness::PausedWatcherChild;

    // Variant A: rename(a, b) -> rename(d, a) -> rename(b, c) -> write(c/x.txt).
    // Must emit Modified(c/x.txt) or Rescan(root) and NEVER Modified(a/x.txt).
    let outer_a = tempfile::tempdir().expect("outer_a tempdir");
    let root_a = std::fs::canonicalize(outer_a.path()).expect("canon outer_a");
    let a1 = root_a.join("a");
    let b1 = root_a.join("b");
    let c1 = root_a.join("c");
    let d1 = root_a.join("d");
    std::fs::create_dir(&a1).expect("create a");
    std::fs::create_dir(&d1).expect("create d");
    std::fs::write(a1.join("x.txt"), b"from a").expect("write a/x.txt");
    std::fs::write(d1.join("x.txt"), b"from d untouched").expect("write d/x.txt");

    let child_a = PausedWatcherChild::spawn(&root_a, true, false, &[], 25);
    child_a.pause();
    let a1_x = a1.join("x.txt");
    let c1_x = c1.join("x.txt");
    std::fs::rename(&a1, &b1).expect("rename a -> b");
    std::fs::rename(&d1, &a1).expect("rename d -> a");
    std::fs::rename(&b1, &c1).expect("rename b -> c");
    std::fs::write(&c1_x, b"modified in c").expect("write c/x.txt");
    child_a.resume();

    let _ = child_a.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Modified, &c1_x)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_a)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_a = child_a.read_events();
    assert!(
        PausedWatcherChild::has_logged(&evs_a, WatchEventKind::Modified, &c1_x)
            || PausedWatcherChild::has_logged(&evs_a, WatchEventKind::Rescan, &root_a),
        "expected Modified(c/x.txt) or Rescan(root), got: {evs_a:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&evs_a, WatchEventKind::Modified, &a1_x),
        "must never falsely attribute c/x.txt modification to untouched a/x.txt: {evs_a:?}"
    );
    drop(child_a);

    // Variant B: rename(a, b) -> rename(d, a) -> rename(b, outside/b) -> write(outside/b/x.txt).
    // Must NEVER emit Created/Modified(a/x.txt).
    let outer_b = tempfile::tempdir().expect("outer_b tempdir");
    let outer_b_canon = std::fs::canonicalize(outer_b.path()).expect("canon outer_b");
    let root_b = outer_b_canon.join("watched");
    let outside_b = outer_b_canon.join("outside");
    let a2 = root_b.join("a");
    let b2 = root_b.join("b");
    let d2 = root_b.join("d");
    std::fs::create_dir_all(&a2).expect("create a");
    std::fs::create_dir_all(&d2).expect("create d");
    std::fs::create_dir(&outside_b).expect("create outside");
    std::fs::write(a2.join("x.txt"), b"from a").expect("write a/x.txt");
    std::fs::write(d2.join("x.txt"), b"from d untouched").expect("write d/x.txt");

    let child_b = PausedWatcherChild::spawn(&root_b, true, false, &[], 25);
    child_b.pause();
    let a2_x = a2.join("x.txt");
    let outside_b_dir = outside_b.join("b");
    std::fs::rename(&a2, &b2).expect("rename a -> b");
    std::fs::rename(&d2, &a2).expect("rename d -> a");
    std::fs::rename(&b2, &outside_b_dir).expect("rename b -> outside/b");
    std::fs::write(outside_b_dir.join("x.txt"), b"outside write").expect("write outside/b/x.txt");
    child_b.resume();

    let _ = child_b.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Renamed, &b2)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_b)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_b = child_b.read_events();
    assert!(
        !PausedWatcherChild::has_logged(&evs_b, WatchEventKind::Created, &a2_x)
            && !PausedWatcherChild::has_logged(&evs_b, WatchEventKind::Modified, &a2_x),
        "moved-out conflict dest write must never leak as Created/Modified(a/x.txt): {evs_b:?}"
    );
    drop(child_b);

    // Control: rename(a, b) -> mkdir(a) without touching `b`, then write a/legit.txt ->
    // emits Created(a/legit.txt) with NO spurious Rescan(root).
    let outer_c = tempfile::tempdir().expect("outer_c tempdir");
    let root_c = std::fs::canonicalize(outer_c.path()).expect("canon outer_c");
    let a3 = root_c.join("a");
    let b3 = root_c.join("b");
    std::fs::create_dir(&a3).expect("create a");

    let root_c_str = root_c.to_string_lossy().into_owned();
    let sys_c = make_system(vec![root_c_str.clone()], None);
    let mut watcher_c = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_c.clone(),
    )
    .expect("new watcher_c");
    let (mut rx_c, _stop_c) = watcher_c
        .watch_channel(&root_c_str, &sys_c)
        .expect("watch root_c");

    std::fs::rename(&a3, &b3).expect("rename a -> b");
    std::fs::create_dir(&a3).expect("mkdir a");
    let _ = collect_events_until(&mut rx_c, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &a3)
    });
    let _ = drain_quiet(&mut rx_c, Duration::from_millis(60));

    let legit_c = a3.join("legit.txt");
    std::fs::write(&legit_c, b"legit").expect("write a/legit.txt");
    let ctrl_evs = collect_events_until(&mut rx_c, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &legit_c)
    });
    let ctrl_extra = drain_quiet(&mut rx_c, Duration::from_millis(100));
    let combined_c: Vec<FileEvent> = ctrl_evs.into_iter().chain(ctrl_extra).collect();
    assert!(has_exact_path_event(&combined_c, WatchEventKind::Created, &legit_c));
    assert!(
        !has_exact_path_event(&combined_c, WatchEventKind::Rescan, &root_c),
        "untouched conflict dest must allow Created(a/legit.txt) without spurious Rescan: {combined_c:?}"
    );
    watcher_c.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_untracked_from_paired_rename_to_ignored_dir_reused_as_file_never_leaks_other() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let ext_dir = outside.join("ext_dir");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir_all(&ext_dir).expect("create outside/ext_dir");
    std::fs::write(root.join(".gitignore"), "other/\n").expect("write .gitignore");

    let child = PausedWatcherChild::spawn(&root, false, true, &[], 25);
    child.pause();

    let in_visible = root.join("visible");
    let in_other = root.join("other");
    std::fs::rename(&ext_dir, &in_visible).expect("ext_dir -> visible");
    std::fs::rename(&in_visible, &in_other).expect("visible -> other");
    std::fs::rename(&in_other, outside.join("ext_dir_out")).expect("other -> outside");
    std::fs::write(&in_other, b"plain").expect("write plain other");

    child.resume();
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &in_other)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &in_other),
        "expected Created(root/other), got: {events:?}"
    );
    let other_str = in_other.to_string_lossy();
    assert!(
        !events
            .iter()
            .any(|ev| ev.kind == "renamed" && ev.paths.iter().any(|p| p == other_str.as_ref())),
        "untracked `from` paired-renamed to ignored dir `other/` reused as plain file must never leak `other` in Renamed: {events:?}"
    );
    drop(child);

    // Control: renaming a pre-existing plain file `root/visible -> root/other` under `.gitignore` `other/`
    // delivers paired `Renamed([visible, other])` with NO spurious `Rescan`.
    std::fs::remove_file(&in_other).expect("remove plain other");
    std::fs::write(&in_visible, b"preexisting plain").expect("write preexisting visible");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    std::fs::rename(&in_visible, &in_other).expect("rename plain visible -> other");
    let visible_str = in_visible.to_string_lossy();
    let ctrl_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        evs.iter().any(|ev| {
            ev.kind == WatchEventKind::Renamed
                && ev.paths.iter().any(|p| p == visible_str.as_ref())
                && ev.paths.iter().any(|p| p == other_str.as_ref())
        })
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(100));
    let combined: Vec<FileEvent> = ctrl_events.into_iter().chain(extra).collect();
    assert!(
        combined.iter().any(|ev| {
            ev.kind == WatchEventKind::Renamed
                && ev.paths.iter().any(|p| p == visible_str.as_ref())
                && ev.paths.iter().any(|p| p == other_str.as_ref())
        }),
        "pre-existing plain file rename visible -> other must emit paired Renamed([visible, other]), got: {combined:?}"
    );
    assert!(
        !has_exact_path_event(&combined, WatchEventKind::Rescan, &root),
        "pre-existing plain file rename visible -> other must not emit spurious Rescan: {combined:?}"
    );
    watcher.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_truncated_rename_both_suppresses_ignored_dir_leak_while_regular_file_from_delivers() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let dir_a = root.join("a");
    let dir_build = root.join("build");
    let keep_file = root.join("keep.txt");
    std::fs::create_dir_all(&dir_a).expect("create root/a");
    std::fs::create_dir_all(&dir_build).expect("create root/build");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");
    std::fs::write(&keep_file, b"keep").expect("write keep.txt");

    let child = PausedWatcherChild::spawn(&root, true, true, &[], 25);
    child.pause();

    let outside_a = outside.join("a");
    std::fs::rename(&dir_a, &outside_a).expect("rename root/a -> outside/a");
    std::fs::rename(&dir_build, outside_a.join("build")).expect("rename root/build -> outside/a/build");
    std::fs::write(&dir_build, b"plain").expect("write plain root/build");
    std::fs::rename(&keep_file, outside_a.join("keep.txt")).expect("rename keep.txt -> outside/a/keep.txt");

    child.resume();
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &dir_build)
            && PausedWatcherChild::has_logged(evs, WatchEventKind::Renamed, &keep_file)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &dir_build),
        "expected Created(root/build), got: {events:?}"
    );
    let build_str = dir_build.to_string_lossy();
    assert!(
        !events
            .iter()
            .any(|ev| ev.kind == "renamed" && ev.paths.iter().any(|p| p == build_str.as_ref())),
        "truncated RenameMode::Both must never leak ignored directory root/build as Renamed: {events:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Renamed, &keep_file),
        "regular file moved into moved-out subdir must still emit Renamed(keep.txt) via From: {events:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn paused_conflict_ancestor_rename_marks_conflict_ambiguous_without_misattributing_to_old_dest() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let root = std::fs::canonicalize(outer.path()).expect("canon root");
    let p = root.join("p");
    let p_a = p.join("a");
    let d = root.join("d");
    let b = root.join("b");
    let p2 = root.join("p2");
    std::fs::create_dir_all(&p_a).expect("create p/a");
    std::fs::create_dir_all(&d).expect("create d");
    std::fs::write(p_a.join("x.txt"), b"original in p/a").expect("write p/a/x.txt");
    std::fs::write(d.join("x.txt"), b"original in d").expect("write d/x.txt");

    let child = PausedWatcherChild::spawn(&root, true, false, &[], 25);
    child.pause();

    let b_x = b.join("x.txt");
    let p2_a_x = p2.join("a").join("x.txt");
    std::fs::rename(&p_a, &b).expect("rename p/a -> b");
    std::fs::rename(&d, &p_a).expect("rename d -> p/a");
    std::fs::rename(&p, &p2).expect("rename p -> p2");
    std::fs::write(&p2_a_x, b"updated in p2/a").expect("write p2/a/x.txt");

    child.resume();
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Modified, &p2_a_x)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Modified, &p2_a_x)
            || PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &root),
        "expected Modified(p2/a/x.txt) or Rescan(root), got: {events:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&events, WatchEventKind::Modified, &b_x),
        "renaming conflict ancestor p -> p2 must never misattribute write to untouched b/x.txt: {events:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn paused_moved_out_dir_replaced_by_rename_never_leaks_external_write_as_in_tree_modified() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let dir_b = root.join("b");
    let dir_d = root.join("d");
    std::fs::create_dir_all(&dir_b).expect("create root/b");
    std::fs::create_dir_all(&dir_d).expect("create root/d");
    std::fs::create_dir(&outside).expect("create outside");
    let b_x = dir_b.join("x.txt");
    std::fs::write(&b_x, b"original b").expect("write root/b/x.txt");
    std::fs::write(dir_d.join("x.txt"), b"untouched d").expect("write root/d/x.txt");

    let child = PausedWatcherChild::spawn(&root, true, false, &[], 25);
    child.pause();

    let outside_b = outside.join("b");
    std::fs::rename(&dir_b, &outside_b).expect("rename root/b -> outside/b");
    std::fs::rename(&dir_d, &dir_b).expect("rename root/d -> root/b");
    std::fs::write(outside_b.join("x.txt"), b"external").expect("write outside/b/x.txt");

    child.resume();
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();

    assert!(
        !PausedWatcherChild::has_logged(&events, WatchEventKind::Modified, &b_x),
        "external write to moved-out outside/b/x.txt must never leak as Modified(root/b/x.txt): {events:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &root),
        "expected Rescan(root) for moved-out dir replaced by rename, got: {events:?}"
    );

    // Control: after the 250ms recreated-conflict window expires, modifying root/b/x.txt emits
    // Modified(root/b/x.txt) with NO spurious Rescan(root).
    std::thread::sleep(Duration::from_millis(260));
    let before_count = child.read_events().len();
    std::fs::write(&b_x, b"legit in-tree update").expect("modify root/b/x.txt after window");
    let after = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(&evs[before_count..], WatchEventKind::Modified, &b_x)
    });
    std::thread::sleep(Duration::from_millis(100));
    let tail = &child.read_events()[before_count..];
    assert!(
        PausedWatcherChild::has_logged(&after[before_count..], WatchEventKind::Modified, &b_x),
        "expected Modified(root/b/x.txt) after conflict window expires, got: {tail:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(tail, WatchEventKind::Rescan, &root),
        "post-window modify of root/b/x.txt must not emit spurious Rescan(root): {tail:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn conflict_window_short_lived_and_moved_recreate_never_misattribute_to_untouched_counterpart() {
    use paused_child_harness::PausedWatcherChild;

    // 1. Live in-window short-lived create+remove in recreated `a/` while `b/x.txt` exists:
    //    must emit `Rescan(root)` and NEVER `Created(b/x.txt)` or `Modified(b/x.txt)`.
    let outer_1 = tempfile::tempdir().expect("outer_1 tempdir");
    let root_1 = std::fs::canonicalize(outer_1.path()).expect("canon outer_1");
    let a1 = root_1.join("a");
    let b1 = root_1.join("b");
    std::fs::create_dir(&a1).expect("create a1");
    std::fs::write(a1.join("x.txt"), b"original in a").expect("write a1/x.txt");

    let root_1_str = root_1.to_string_lossy().into_owned();
    let sys_1 = make_system(vec![root_1_str.clone()], None);
    let mut watcher_1 = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(10),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_1.clone(),
    )
    .expect("new watcher_1");
    let (mut rx_1, _stop_1) = watcher_1
        .watch_channel(&root_1_str, &sys_1)
        .expect("watch root_1");

    std::fs::rename(&a1, &b1).expect("rename a1 -> b1");
    std::fs::create_dir(&a1).expect("recreate a1");
    let a1_probe = a1.join("probe.txt");
    std::fs::write(&a1_probe, b"probe").expect("write a1/probe.txt");
    let _ = collect_events_until(&mut rx_1, Duration::from_millis(180), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &a1_probe)
    });

    // Still within 250ms conflict window: create and immediately delete `a/x.txt`.
    let a1_x = a1.join("x.txt");
    let b1_x = b1.join("x.txt");
    std::fs::write(&a1_x, b"ephemeral").expect("write a1/x.txt");
    std::fs::remove_file(&a1_x).expect("remove a1/x.txt");

    let evs_1 = collect_events_until(&mut rx_1, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Rescan, &root_1)
    });
    let extra_1 = drain_quiet(&mut rx_1, Duration::from_millis(100));
    let combined_1: Vec<FileEvent> = evs_1.into_iter().chain(extra_1).collect();
    assert!(
        has_exact_path_event(&combined_1, WatchEventKind::Rescan, &root_1),
        "ephemeral create+remove in recreated a/ must emit Rescan(root), got: {combined_1:?}"
    );
    assert!(
        !has_exact_path_event(&combined_1, WatchEventKind::Created, &b1_x)
            && !has_exact_path_event(&combined_1, WatchEventKind::Modified, &b1_x),
        "ephemeral a/x.txt must never be misattributed to untouched b/x.txt: {combined_1:?}"
    );
    watcher_1.close();

    // 2a. Paused: rename(a, b) -> rename(d, a) -> write(b/x.txt) -> remove_file(b/x.txt)
    //     while untouched `a/x.txt` (from `d`) exists: must emit Rescan and NEVER Modified(a/x.txt).
    let outer_2a = tempfile::tempdir().expect("outer_2a tempdir");
    let root_2a = std::fs::canonicalize(outer_2a.path()).expect("canon outer_2a");
    let a2 = root_2a.join("a");
    let b2 = root_2a.join("b");
    let d2 = root_2a.join("d");
    std::fs::create_dir(&a2).expect("create a2");
    std::fs::create_dir(&d2).expect("create d2");
    std::fs::write(a2.join("x.txt"), b"from a").expect("write a2/x.txt");
    std::fs::write(d2.join("x.txt"), b"untouched d").expect("write d2/x.txt");

    let child_2a = PausedWatcherChild::spawn(&root_2a, true, false, &[], 25);
    child_2a.pause();
    let a2_x = a2.join("x.txt");
    let b2_x = b2.join("x.txt");
    std::fs::rename(&a2, &b2).expect("rename a2 -> b2");
    std::fs::rename(&d2, &a2).expect("rename d2 -> a2");
    std::fs::write(&b2_x, b"modified b").expect("write b2/x.txt");
    std::fs::remove_file(&b2_x).expect("remove b2/x.txt");
    child_2a.resume();

    let _ = child_2a.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_2a)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_2a = child_2a.read_events();
    assert!(
        PausedWatcherChild::has_logged(&evs_2a, WatchEventKind::Rescan, &root_2a),
        "expected Rescan(root) for write+remove in moved old_dest, got: {evs_2a:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&evs_2a, WatchEventKind::Modified, &a2_x),
        "write+remove in b/x.txt must never emit Modified(a/x.txt): {evs_2a:?}"
    );
    drop(child_2a);

    // 2b. Paused: rename(a, b) -> rename(d, a) -> write(a/x.txt) -> remove_file(a/x.txt)
    //     while untouched `b/x.txt` (from `a`) exists: must emit Rescan and NEVER Modified(b/x.txt).
    let outer_2b = tempfile::tempdir().expect("outer_2b tempdir");
    let root_2b = std::fs::canonicalize(outer_2b.path()).expect("canon outer_2b");
    let a3 = root_2b.join("a");
    let b3 = root_2b.join("b");
    let d3 = root_2b.join("d");
    std::fs::create_dir(&a3).expect("create a3");
    std::fs::create_dir(&d3).expect("create d3");
    std::fs::write(a3.join("x.txt"), b"untouched a").expect("write a3/x.txt");
    std::fs::write(d3.join("x.txt"), b"from d").expect("write d3/x.txt");

    let child_2b = PausedWatcherChild::spawn(&root_2b, true, false, &[], 25);
    child_2b.pause();
    let a3_x = a3.join("x.txt");
    let b3_x = b3.join("x.txt");
    std::fs::rename(&a3, &b3).expect("rename a3 -> b3");
    std::fs::rename(&d3, &a3).expect("rename d3 -> a3");
    std::fs::write(&a3_x, b"modified a").expect("write a3/x.txt");
    std::fs::remove_file(&a3_x).expect("remove a3/x.txt");
    child_2b.resume();

    let _ = child_2b.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_2b)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_2b = child_2b.read_events();
    assert!(
        PausedWatcherChild::has_logged(&evs_2b, WatchEventKind::Rescan, &root_2b),
        "expected Rescan(root) for write+remove in moved-in conflict_from, got: {evs_2b:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&evs_2b, WatchEventKind::Modified, &b3_x),
        "write+remove in a/x.txt must never emit Modified(b/x.txt): {evs_2b:?}"
    );
    drop(child_2b);

    // 3. Control: rename(a, b) -> mkdir(a) -> write(a/legit.txt) emits Created(a/legit.txt) with NO Rescan.
    let outer_3 = tempfile::tempdir().expect("outer_3 tempdir");
    let root_3 = std::fs::canonicalize(outer_3.path()).expect("canon outer_3");
    let a4 = root_3.join("a");
    let b4 = root_3.join("b");
    std::fs::create_dir(&a4).expect("create a4");

    let root_3_str = root_3.to_string_lossy().into_owned();
    let sys_3 = make_system(vec![root_3_str.clone()], None);
    let mut watcher_3 = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_3.clone(),
    )
    .expect("new watcher_3");
    let (mut rx_3, _stop_3) = watcher_3
        .watch_channel(&root_3_str, &sys_3)
        .expect("watch root_3");

    std::fs::rename(&a4, &b4).expect("rename a4 -> b4");
    std::fs::create_dir(&a4).expect("mkdir a4");
    let _ = collect_events_until(&mut rx_3, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &a4)
    });
    let _ = drain_quiet(&mut rx_3, Duration::from_millis(60));

    let legit_4 = a4.join("legit.txt");
    std::fs::write(&legit_4, b"legit").expect("write a4/legit.txt");
    let ctrl = collect_events_until(&mut rx_3, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &legit_4)
    });
    let ctrl_extra = drain_quiet(&mut rx_3, Duration::from_millis(100));
    let combined_3: Vec<FileEvent> = ctrl.into_iter().chain(ctrl_extra).collect();
    assert!(has_exact_path_event(&combined_3, WatchEventKind::Created, &legit_4));
    assert!(
        !has_exact_path_event(&combined_3, WatchEventKind::Rescan, &root_3),
        "mkdir-recreated a/legit.txt must not emit spurious Rescan(root): {combined_3:?}"
    );
    watcher_3.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_unpaired_non_sensitive_move_in_stays_speculative_until_hold_expires() {
    use paused_child_harness::PausedWatcherChild;

    // 1. `.gitignore = "other/\n"`: ext_dir -> visible -> other -> outside + reuse BOTH visible
    //    and other as plain files in one paused burst: never leak `root/other` in Renamed, emit Rescan.
    let outer_1 = tempfile::tempdir().expect("outer_1 tempdir");
    let outer_1_canon = std::fs::canonicalize(outer_1.path()).expect("canon outer_1");
    let root_1 = outer_1_canon.join("watched");
    let outside_1 = outer_1_canon.join("outside");
    let ext_dir_1 = outside_1.join("ext_dir");
    std::fs::create_dir(&root_1).expect("create root_1");
    std::fs::create_dir_all(&ext_dir_1).expect("create ext_dir_1");
    std::fs::write(root_1.join(".gitignore"), "other/\n").expect("write .gitignore");

    let child_1 = PausedWatcherChild::spawn(&root_1, false, true, &[], 25);
    child_1.pause();
    let vis_1 = root_1.join("visible");
    let oth_1 = root_1.join("other");
    std::fs::rename(&ext_dir_1, &vis_1).expect("ext_dir -> visible");
    std::fs::rename(&vis_1, &oth_1).expect("visible -> other");
    std::fs::rename(&oth_1, outside_1.join("ext_dir_out")).expect("other -> outside");
    std::fs::write(&vis_1, b"plain visible").expect("reuse visible as plain file");
    std::fs::write(&oth_1, b"plain other").expect("reuse other as plain file");
    child_1.resume();

    let _ = child_1.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &oth_1)
            && PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_1)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_1 = child_1.read_events();
    let oth_1_str = oth_1.to_string_lossy();
    assert!(
        !evs_1
            .iter()
            .any(|ev| ev.kind == "renamed" && ev.paths.iter().any(|p| p == oth_1_str.as_ref())),
        "reused non-sensitive visible must not poison paired rename to leak ignored dir `other/`: {evs_1:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&evs_1, WatchEventKind::Rescan, &root_1),
        "expected Rescan(root) when speculative non-sensitive visible renames to sensitive other: {evs_1:?}"
    );
    drop(child_1);

    // 2. `recursive: true, respect_gitignore: false`: ext_dir -> visible -> other,
    //    reuse `visible` as plain file and write `other/new.txt`: must recover Created(other/new.txt) or Rescan.
    let outer_2 = tempfile::tempdir().expect("outer_2 tempdir");
    let outer_2_canon = std::fs::canonicalize(outer_2.path()).expect("canon outer_2");
    let root_2 = outer_2_canon.join("watched");
    let outside_2 = outer_2_canon.join("outside");
    let ext_dir_2 = outside_2.join("ext_dir");
    std::fs::create_dir(&root_2).expect("create root_2");
    std::fs::create_dir_all(&ext_dir_2).expect("create ext_dir_2");

    let child_2 = PausedWatcherChild::spawn(&root_2, true, false, &[], 25);
    child_2.pause();
    let vis_2 = root_2.join("visible");
    let oth_2 = root_2.join("other");
    let oth_2_new = oth_2.join("new.txt");
    std::fs::rename(&ext_dir_2, &vis_2).expect("ext_dir -> visible");
    std::fs::rename(&vis_2, &oth_2).expect("visible -> other");
    std::fs::write(&vis_2, b"plain visible").expect("reuse visible as plain file");
    std::fs::write(&oth_2_new, b"new file in other").expect("write other/new.txt");
    child_2.resume();

    let evs_2 = child_2.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &oth_2_new)
            || PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_2)
    });
    assert!(
        PausedWatcherChild::has_logged(&evs_2, WatchEventKind::Created, &oth_2_new)
            || PausedWatcherChild::has_logged(&evs_2, WatchEventKind::Rescan, &root_2),
        "reused non-sensitive visible must not skip recursive dir scan for other/new.txt: {evs_2:?}"
    );
    drop(child_2);

    // 3. Control: move external plain file -> root/visible, wait >30ms past SPECULATIVE_RENAME_HOLD,
    //    then rename root/visible -> root/other (`.gitignore = "other/\n"`):
    //    emits paired Renamed([visible, other]) with NO spurious Rescan(root).
    let outer_3 = tempfile::tempdir().expect("outer_3 tempdir");
    let outer_3_canon = std::fs::canonicalize(outer_3.path()).expect("canon outer_3");
    let root_3 = outer_3_canon.join("watched");
    let outside_3 = outer_3_canon.join("outside");
    let ext_plain_3 = outside_3.join("plain.txt");
    std::fs::create_dir(&root_3).expect("create root_3");
    std::fs::create_dir(&outside_3).expect("create outside_3");
    std::fs::write(root_3.join(".gitignore"), "other/\n").expect("write .gitignore");
    std::fs::write(&ext_plain_3, b"plain file").expect("write ext_plain_3");

    let root_3_str = root_3.to_string_lossy().into_owned();
    let sys_3 = make_system(vec![root_3_str.clone()], None);
    let mut watcher_3 = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_3.clone(),
    )
    .expect("new watcher_3");
    let (mut rx_3, _stop_3) = watcher_3
        .watch_channel(&root_3_str, &sys_3)
        .expect("watch root_3");

    let vis_3 = root_3.join("visible");
    let oth_3 = root_3.join("other");
    std::fs::rename(&ext_plain_3, &vis_3).expect("ext_plain -> visible");
    let _ = collect_events_until(&mut rx_3, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &vis_3)
    });
    std::thread::sleep(Duration::from_millis(45));
    let _ = drain_quiet(&mut rx_3, Duration::from_millis(30));

    std::fs::rename(&vis_3, &oth_3).expect("visible -> other");
    let vis_3_str = vis_3.to_string_lossy();
    let oth_3_str = oth_3.to_string_lossy();
    let ctrl_evs = collect_events_until(&mut rx_3, Duration::from_secs(3), |evs| {
        evs.iter().any(|ev| {
            ev.kind == WatchEventKind::Renamed
                && ev.paths.iter().any(|p| p == vis_3_str.as_ref())
                && ev.paths.iter().any(|p| p == oth_3_str.as_ref())
        })
    });
    let ctrl_extra = drain_quiet(&mut rx_3, Duration::from_millis(100));
    let combined_3: Vec<FileEvent> = ctrl_evs.into_iter().chain(ctrl_extra).collect();
    assert!(
        combined_3.iter().any(|ev| {
            ev.kind == WatchEventKind::Renamed
                && ev.paths.iter().any(|p| p == vis_3_str.as_ref())
                && ev.paths.iter().any(|p| p == oth_3_str.as_ref())
        }),
        "confirmed moved-in plain file renamed to other must emit paired Renamed([visible, other]): {combined_3:?}"
    );
    assert!(
        !has_exact_path_event(&combined_3, WatchEventKind::Rescan, &root_3),
        "confirmed moved-in plain file renamed to other must not emit spurious Rescan(root): {combined_3:?}"
    );
    watcher_3.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_speculative_modify_suppresses_ignored_entries_while_confirmed_modify_delivers() {
    use std::os::unix::fs::PermissionsExt;

    use paused_child_harness::PausedWatcherChild;

    // 1. `.gitignore = "build/\n"`: ext_dir -> root/build -> chmod(0o750) -> root/build -> outside
    //    -> File::create(root/build): must emit Created(root/build) and ZERO Modified(root/build).
    let outer_1 = tempfile::tempdir().expect("outer_1 tempdir");
    let outer_1_canon = std::fs::canonicalize(outer_1.path()).expect("canon outer_1");
    let root_1 = outer_1_canon.join("watched");
    let outside_1 = outer_1_canon.join("outside");
    let ext_dir_1 = outside_1.join("ext_dir");
    std::fs::create_dir(&root_1).expect("create root_1");
    std::fs::create_dir_all(&ext_dir_1).expect("create ext_dir_1");
    std::fs::write(root_1.join(".gitignore"), "build/\n").expect("write .gitignore");

    let child_1 = PausedWatcherChild::spawn(&root_1, false, true, &[], 25);
    child_1.pause();
    let build_1 = root_1.join("build");
    std::fs::rename(&ext_dir_1, &build_1).expect("ext_dir -> build");
    std::fs::set_permissions(&build_1, std::fs::Permissions::from_mode(0o750)).expect("chmod build");
    std::fs::rename(&build_1, outside_1.join("ext_dir_out")).expect("build -> outside");
    std::fs::File::create(&build_1).expect("create plain build");
    child_1.resume();

    let _ = child_1.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &build_1)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_1 = child_1.read_events();
    assert!(
        PausedWatcherChild::has_logged(&evs_1, WatchEventKind::Created, &build_1),
        "expected Created(root/build), got: {evs_1:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&evs_1, WatchEventKind::Modified, &build_1),
        "chmod on speculative ignored dir `build/` reused as file must never emit Modified(build): {evs_1:?}"
    );
    drop(child_1);

    // 2. `.gitignore = "/build\n!/build/\n"`: ext_plain -> root/build -> write("secret") ->
    //    root/build -> outside -> mkdir(root/build): must emit Created(root/build) and ZERO Modified(root/build).
    let outer_2 = tempfile::tempdir().expect("outer_2 tempdir");
    let outer_2_canon = std::fs::canonicalize(outer_2.path()).expect("canon outer_2");
    let root_2 = outer_2_canon.join("watched");
    let outside_2 = outer_2_canon.join("outside");
    let ext_plain_2 = outside_2.join("ext_plain");
    std::fs::create_dir(&root_2).expect("create root_2");
    std::fs::create_dir(&outside_2).expect("create outside_2");
    std::fs::write(&ext_plain_2, b"initial").expect("write ext_plain_2");
    std::fs::write(root_2.join(".gitignore"), "/build\n!/build/\n").expect("write .gitignore");

    let child_2 = PausedWatcherChild::spawn(&root_2, false, true, &[], 25);
    child_2.pause();
    let build_2 = root_2.join("build");
    std::fs::rename(&ext_plain_2, &build_2).expect("ext_plain -> build");
    std::fs::write(&build_2, b"secret").expect("write build");
    std::fs::rename(&build_2, outside_2.join("ext_plain_out")).expect("build -> outside");
    std::fs::create_dir(&build_2).expect("mkdir build");
    child_2.resume();

    let _ = child_2.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &build_2)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_2 = child_2.read_events();
    assert!(
        PausedWatcherChild::has_logged(&evs_2, WatchEventKind::Created, &build_2),
        "expected Created(root/build), got: {evs_2:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&evs_2, WatchEventKind::Modified, &build_2),
        "write on speculative ignored plain file `build` reused as dir must never emit Modified(build): {evs_2:?}"
    );
    drop(child_2);

    // 3. Control: `.gitignore = "build/\n"`, move external plain file -> root/build, wait for
    //    confirmed Renamed(root/build) past SPECULATIVE_RENAME_HOLD, then modify root/build:
    //    must emit Modified(root/build) with NO spurious Rescan(root).
    let outer_3 = tempfile::tempdir().expect("outer_3 tempdir");
    let outer_3_canon = std::fs::canonicalize(outer_3.path()).expect("canon outer_3");
    let root_3 = outer_3_canon.join("watched");
    let outside_3 = outer_3_canon.join("outside");
    let ext_plain_3 = outside_3.join("ext_plain");
    std::fs::create_dir(&root_3).expect("create root_3");
    std::fs::create_dir(&outside_3).expect("create outside_3");
    std::fs::write(&ext_plain_3, b"initial").expect("write ext_plain_3");
    std::fs::write(root_3.join(".gitignore"), "build/\n").expect("write .gitignore");

    let root_3_str = root_3.to_string_lossy().into_owned();
    let sys_3 = make_system(vec![root_3_str.clone()], None);
    let mut watcher_3 = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_3.clone(),
    )
    .expect("new watcher_3");
    let (mut rx_3, _stop_3) = watcher_3
        .watch_channel(&root_3_str, &sys_3)
        .expect("watch root_3");

    let build_3 = root_3.join("build");
    std::fs::rename(&ext_plain_3, &build_3).expect("ext_plain -> build");
    let confirmed = collect_events_until(&mut rx_3, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &build_3)
    });
    assert!(
        has_exact_path_event(&confirmed, WatchEventKind::Renamed, &build_3),
        "expected confirmed Renamed(root/build), got: {confirmed:?}"
    );
    let _ = drain_quiet(&mut rx_3, Duration::from_millis(60));

    std::fs::write(&build_3, b"updated").expect("modify confirmed build");
    let mod_evs = collect_events_until(&mut rx_3, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Modified, &build_3)
    });
    let mod_extra = drain_quiet(&mut rx_3, Duration::from_millis(100));
    let combined_3: Vec<FileEvent> = mod_evs.into_iter().chain(mod_extra).collect();
    assert!(
        has_exact_path_event(&combined_3, WatchEventKind::Modified, &build_3),
        "confirmed moved-in plain file `build` must emit Modified(build), got: {combined_3:?}"
    );
    assert!(
        !has_exact_path_event(&combined_3, WatchEventKind::Rescan, &root_3),
        "confirmed moved-in plain file `build` modify must not emit spurious Rescan(root): {combined_3:?}"
    );
    watcher_3.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_dir_move_out_or_rename_retracts_speculative_descendants_without_leaking_ignored_dir() {
    use std::os::unix::fs::PermissionsExt;

    use paused_child_harness::PausedWatcherChild;

    // Variant A: ext_dir -> root/sub/other, root/sub -> outside/sub, mkdir(root/sub),
    // write(root/sub/other, "plain"): must emit Created(root/sub/other) & Rescan(root), ZERO Renamed(root/sub/other).
    let outer_a = tempfile::tempdir().expect("outer_a tempdir");
    let outer_a_canon = std::fs::canonicalize(outer_a.path()).expect("canon outer_a");
    let root_a = outer_a_canon.join("watched");
    let outside_a = outer_a_canon.join("outside");
    let sub_a = root_a.join("sub");
    let ext_dir_a = outside_a.join("ext_dir");
    std::fs::create_dir_all(&sub_a).expect("create root_a/sub");
    std::fs::create_dir_all(&ext_dir_a).expect("create ext_dir_a");
    std::fs::write(root_a.join(".gitignore"), "other/\n").expect("write .gitignore");

    let child_a = PausedWatcherChild::spawn(&root_a, true, true, &[], 25);
    child_a.pause();
    let sub_a_other = sub_a.join("other");
    std::fs::rename(&ext_dir_a, &sub_a_other).expect("ext_dir -> sub/other");
    std::fs::rename(&sub_a, outside_a.join("sub")).expect("sub -> outside/sub");
    std::fs::create_dir(&sub_a).expect("mkdir sub");
    std::fs::write(&sub_a_other, b"plain").expect("write plain sub/other");
    child_a.resume();

    let _ = child_a.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &sub_a_other)
            && PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_a)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_a = child_a.read_events();
    assert!(
        PausedWatcherChild::has_logged(&evs_a, WatchEventKind::Created, &sub_a_other),
        "expected Created(root/sub/other), got: {evs_a:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&evs_a, WatchEventKind::Rescan, &root_a),
        "expected Rescan(root) on moved-out dir with speculative descendant, got: {evs_a:?}"
    );
    let sub_a_other_str = sub_a_other.to_string_lossy();
    assert!(
        !evs_a
            .iter()
            .any(|ev| ev.kind == "renamed" && ev.paths.iter().any(|p| p == sub_a_other_str.as_ref())),
        "Variant A must never emit Renamed(root/sub/other) for moved-out speculative dir: {evs_a:?}"
    );
    drop(child_a);

    // Variant B: ext_dir -> root/sub/other, root/sub -> root/sub2, mkdir(root/sub),
    // write(root/sub/other, "plain"): ZERO Renamed(root/sub/other), and after stabilizing,
    // chmod(root/sub2/other, 0o750) + sentinel emits sentinel with ZERO Modified(root/sub2/other).
    let outer_b = tempfile::tempdir().expect("outer_b tempdir");
    let outer_b_canon = std::fs::canonicalize(outer_b.path()).expect("canon outer_b");
    let root_b = outer_b_canon.join("watched");
    let outside_b = outer_b_canon.join("outside");
    let sub_b = root_b.join("sub");
    let sub2_b = root_b.join("sub2");
    let ext_dir_b = outside_b.join("ext_dir");
    std::fs::create_dir_all(&sub_b).expect("create root_b/sub");
    std::fs::create_dir_all(&ext_dir_b).expect("create ext_dir_b");
    std::fs::write(root_b.join(".gitignore"), "other/\n").expect("write .gitignore");

    let child_b = PausedWatcherChild::spawn(&root_b, true, true, &[], 25);
    child_b.pause();
    let sub_b_other = sub_b.join("other");
    let sub2_b_other = sub2_b.join("other");
    std::fs::rename(&ext_dir_b, &sub_b_other).expect("ext_dir -> sub/other");
    std::fs::rename(&sub_b, &sub2_b).expect("sub -> sub2");
    std::fs::create_dir(&sub_b).expect("mkdir sub");
    std::fs::write(&sub_b_other, b"plain").expect("write plain sub/other");
    child_b.resume();

    let _ = child_b.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &sub_b_other)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_b1 = child_b.read_events();
    let sub_b_other_str = sub_b_other.to_string_lossy();
    assert!(
        !evs_b1
            .iter()
            .any(|ev| ev.kind == "renamed" && ev.paths.iter().any(|p| p == sub_b_other_str.as_ref())),
        "Variant B must never emit Renamed(root/sub/other): {evs_b1:?}"
    );

    let before_mod = evs_b1.len();
    let sentinel = sub2_b.join("sentinel.txt");
    std::fs::set_permissions(&sub2_b_other, std::fs::Permissions::from_mode(0o750))
        .expect("chmod sub2/other");
    std::fs::write(&sentinel, b"sentinel").expect("write sentinel");
    let _ = child_b.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(&evs[before_mod..], WatchEventKind::Created, &sentinel)
    });
    std::thread::sleep(Duration::from_millis(100));
    let evs_b2 = &child_b.read_events()[before_mod..];
    assert!(
        PausedWatcherChild::has_logged(evs_b2, WatchEventKind::Created, &sentinel),
        "expected Created(sub2/sentinel.txt), got: {evs_b2:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(evs_b2, WatchEventKind::Modified, &sub2_b_other),
        "migrated ignored dir sub2/other must not inherit poisoned plain-file cache: {evs_b2:?}"
    );
    drop(child_b);

    // Control: ext_plain -> root/sub/other, wait >45ms for confirmed Renamed, then rename(sub, sub2)
    // and modify sub2/other: must emit Modified(sub2/other) with NO spurious Rescan(root).
    let outer_c = tempfile::tempdir().expect("outer_c tempdir");
    let outer_c_canon = std::fs::canonicalize(outer_c.path()).expect("canon outer_c");
    let root_c = outer_c_canon.join("watched");
    let outside_c = outer_c_canon.join("outside");
    let sub_c = root_c.join("sub");
    let sub2_c = root_c.join("sub2");
    let ext_plain_c = outside_c.join("ext_plain");
    std::fs::create_dir_all(&sub_c).expect("create root_c/sub");
    std::fs::create_dir(&outside_c).expect("create outside_c");
    std::fs::write(root_c.join(".gitignore"), "other/\n").expect("write .gitignore");
    std::fs::write(&ext_plain_c, b"plain").expect("write ext_plain");

    let root_c_str = root_c.to_string_lossy().into_owned();
    let sys_c = make_system(vec![root_c_str.clone()], None);
    let mut watcher_c = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_c.clone(),
    )
    .expect("new watcher_c");
    let (mut rx_c, _stop_c) = watcher_c
        .watch_channel(&root_c_str, &sys_c)
        .expect("watch root_c");

    let sub_c_other = sub_c.join("other");
    let sub2_c_other = sub2_c.join("other");
    std::fs::rename(&ext_plain_c, &sub_c_other).expect("ext_plain -> sub/other");
    let _ = collect_events_until(&mut rx_c, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &sub_c_other)
    });
    std::thread::sleep(Duration::from_millis(50));
    let _ = drain_quiet(&mut rx_c, Duration::from_millis(40));

    std::fs::rename(&sub_c, &sub2_c).expect("rename sub -> sub2");
    let _ = collect_events_until(&mut rx_c, Duration::from_secs(3), |evs| {
        evs.iter().any(|ev| ev.kind == WatchEventKind::Renamed)
    });
    let _ = drain_quiet(&mut rx_c, Duration::from_millis(60));

    std::fs::write(&sub2_c_other, b"updated plain").expect("modify sub2/other");
    let ctrl_evs = collect_events_until(&mut rx_c, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Modified, &sub2_c_other)
    });
    let ctrl_extra = drain_quiet(&mut rx_c, Duration::from_millis(100));
    let combined_c: Vec<FileEvent> = ctrl_evs.into_iter().chain(ctrl_extra).collect();
    assert!(
        has_exact_path_event(&combined_c, WatchEventKind::Modified, &sub2_c_other),
        "confirmed moved-in plain file migrated via dir rename must emit Modified(sub2/other): {combined_c:?}"
    );
    assert!(
        !has_exact_path_event(&combined_c, WatchEventKind::Rescan, &root_c),
        "confirmed plain file migrated via dir rename must not emit spurious Rescan: {combined_c:?}"
    );
    watcher_c.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_recreated_dir_clears_stale_descendant_types_preventing_ignored_dir_leak() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let sub = root.join("sub");
    let sub_build = sub.join("build");
    let ext_dir = outside.join("ext_dir");
    std::fs::create_dir_all(&sub).expect("create root/sub");
    std::fs::create_dir_all(&ext_dir).expect("create outside/ext_dir");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");
    std::fs::write(&sub_build, b"old plain file").expect("write root/sub/build");

    let child = PausedWatcherChild::spawn(&root, true, true, &[], 25);

    // Move `root/sub` out, recreate empty `root/sub`, and wait >300ms past conflict window.
    std::fs::rename(&sub, outside.join("sub_old")).expect("move root/sub out");
    std::fs::create_dir(&sub).expect("recreate root/sub");
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &sub)
    });
    std::thread::sleep(Duration::from_millis(300));
    let before = child.read_events().len();

    // Pause, move ignored dir `outside/ext_dir -> root/sub/build -> outside/ext_dir_out`, resume.
    child.pause();
    std::fs::rename(&ext_dir, &sub_build).expect("ext_dir -> sub/build");
    std::fs::rename(&sub_build, outside.join("ext_dir_out")).expect("sub/build -> outside");
    child.resume();

    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(&evs[before..], WatchEventKind::Rescan, &root)
    });
    std::thread::sleep(Duration::from_millis(120));
    let tail = &child.read_events()[before..];
    let sub_build_str = sub_build.to_string_lossy();
    assert!(
        PausedWatcherChild::has_logged(tail, WatchEventKind::Rescan, &root),
        "expected Rescan(root) for vanished move-in on dir-rule-sensitive sub/build: {tail:?}"
    );
    assert!(
        !tail
            .iter()
            .any(|ev| ev.kind == "renamed" && ev.paths.iter().any(|p| p == sub_build_str.as_ref())),
        "stale descendant plain-file cache must not survive recreated dir to leak ignored sub/build/: {tail:?}"
    );

    // Control: creating and removing a real plain file `root/sub/build` delivers Created & Removed with NO Rescan.
    let before_ctrl = child.read_events().len();
    std::fs::write(&sub_build, b"legit plain").expect("create plain sub/build");
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(&evs[before_ctrl..], WatchEventKind::Created, &sub_build)
    });
    std::fs::remove_file(&sub_build).expect("remove plain sub/build");
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(&evs[before_ctrl..], WatchEventKind::Removed, &sub_build)
    });
    std::thread::sleep(Duration::from_millis(100));
    let ctrl_tail = &child.read_events()[before_ctrl..];
    assert!(PausedWatcherChild::has_logged(ctrl_tail, WatchEventKind::Created, &sub_build));
    assert!(PausedWatcherChild::has_logged(ctrl_tail, WatchEventKind::Removed, &sub_build));
    assert!(
        !PausedWatcherChild::has_logged(ctrl_tail, WatchEventKind::Rescan, &root),
        "normal plain file create/remove in recreated sub/ must not emit spurious Rescan: {ctrl_tail:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn paused_moved_recreate_and_nested_moved_subdir_never_emit_spurious_created_or_modified() {
    use paused_child_harness::PausedWatcherChild;

    // Trigger A: empty `root/a`, `root/d` containing `d/x.txt`;
    // paused: rename(a, b) -> rename(d, a) -> write(b/x.txt) -> remove_file(b/x.txt).
    // Must emit Rescan(root) and ZERO Created/Modified(a/x.txt).
    let outer_a = tempfile::tempdir().expect("outer_a tempdir");
    let root_a = std::fs::canonicalize(outer_a.path()).expect("canon outer_a");
    let a1 = root_a.join("a");
    let b1 = root_a.join("b");
    let d1 = root_a.join("d");
    std::fs::create_dir(&a1).expect("create empty a1");
    std::fs::create_dir(&d1).expect("create d1");
    std::fs::write(d1.join("x.txt"), b"untouched in d").expect("write d1/x.txt");

    let child_a = PausedWatcherChild::spawn(&root_a, true, false, &[], 25);
    child_a.pause();
    let a1_x = a1.join("x.txt");
    let b1_x = b1.join("x.txt");
    std::fs::rename(&a1, &b1).expect("rename a1 -> b1");
    std::fs::rename(&d1, &a1).expect("rename d1 -> a1");
    std::fs::write(&b1_x, b"created in b").expect("write b1/x.txt");
    std::fs::remove_file(&b1_x).expect("remove b1/x.txt");
    child_a.resume();

    let _ = child_a.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_a)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_a = child_a.read_events();
    assert!(
        PausedWatcherChild::has_logged(&evs_a, WatchEventKind::Rescan, &root_a),
        "Trigger A must emit Rescan(root), got: {evs_a:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&evs_a, WatchEventKind::Created, &a1_x)
            && !PausedWatcherChild::has_logged(&evs_a, WatchEventKind::Modified, &a1_x),
        "Trigger A must never emit Created/Modified(a/x.txt) for untouched d/x.txt: {evs_a:?}"
    );
    drop(child_a);

    // Trigger B: empty `root/a/sub`, `root/d` containing `d/x.txt`;
    // paused: rename(a, b) -> mkdir(a) -> rename(d, a/sub) -> write(b/sub/x.txt) -> remove_file(b/sub/x.txt).
    // Must emit Rescan(root) and ZERO Modified(a/sub/x.txt).
    let outer_b = tempfile::tempdir().expect("outer_b tempdir");
    let root_b = std::fs::canonicalize(outer_b.path()).expect("canon outer_b");
    let a2 = root_b.join("a");
    let a2_sub = a2.join("sub");
    let b2 = root_b.join("b");
    let d2 = root_b.join("d");
    std::fs::create_dir_all(&a2_sub).expect("create empty a2/sub");
    std::fs::create_dir(&d2).expect("create d2");
    std::fs::write(d2.join("x.txt"), b"untouched in d").expect("write d2/x.txt");

    let child_b = PausedWatcherChild::spawn(&root_b, true, false, &[], 25);
    child_b.pause();
    let a2_sub_x = a2_sub.join("x.txt");
    let b2_sub_x = b2.join("sub").join("x.txt");
    std::fs::rename(&a2, &b2).expect("rename a2 -> b2");
    std::fs::create_dir(&a2).expect("mkdir a2");
    std::fs::rename(&d2, &a2_sub).expect("rename d2 -> a2/sub");
    std::fs::write(&b2_sub_x, b"created in b/sub").expect("write b2/sub/x.txt");
    std::fs::remove_file(&b2_sub_x).expect("remove b2/sub/x.txt");
    child_b.resume();

    let _ = child_b.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_b)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_b = child_b.read_events();
    assert!(
        PausedWatcherChild::has_logged(&evs_b, WatchEventKind::Rescan, &root_b),
        "Trigger B must emit Rescan(root), got: {evs_b:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&evs_b, WatchEventKind::Modified, &a2_sub_x),
        "Trigger B must never emit Modified(a/sub/x.txt) for untouched d/x.txt: {evs_b:?}"
    );
    drop(child_b);

    // Control: rename(a, b) -> mkdir(a) -> write(a/legit.txt) emits Created(a/legit.txt) with NO Rescan.
    let outer_c = tempfile::tempdir().expect("outer_c tempdir");
    let root_c = std::fs::canonicalize(outer_c.path()).expect("canon outer_c");
    let a3 = root_c.join("a");
    let b3 = root_c.join("b");
    std::fs::create_dir(&a3).expect("create a3");

    let root_c_str = root_c.to_string_lossy().into_owned();
    let sys_c = make_system(vec![root_c_str.clone()], None);
    let mut watcher_c = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_c.clone(),
    )
    .expect("new watcher_c");
    let (mut rx_c, _stop_c) = watcher_c
        .watch_channel(&root_c_str, &sys_c)
        .expect("watch root_c");

    std::fs::rename(&a3, &b3).expect("rename a3 -> b3");
    std::fs::create_dir(&a3).expect("mkdir a3");
    let _ = collect_events_until(&mut rx_c, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &a3)
    });
    let _ = drain_quiet(&mut rx_c, Duration::from_millis(60));

    let legit_c = a3.join("legit.txt");
    std::fs::write(&legit_c, b"legit").expect("write a3/legit.txt");
    let ctrl_evs = collect_events_until(&mut rx_c, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &legit_c)
    });
    let ctrl_extra = drain_quiet(&mut rx_c, Duration::from_millis(100));
    let combined_c: Vec<FileEvent> = ctrl_evs.into_iter().chain(ctrl_extra).collect();
    assert!(has_exact_path_event(&combined_c, WatchEventKind::Created, &legit_c));
    assert!(
        !has_exact_path_event(&combined_c, WatchEventKind::Rescan, &root_c),
        "mkdir-recreated a/legit.txt must not emit spurious Rescan: {combined_c:?}"
    );
    watcher_c.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_paired_rename_overwriting_speculative_target_retracts_pending_rename() {
    use paused_child_harness::PausedWatcherChild;

    // 1. `.gitignore = "build/\n"`: ext_dir -> build -> dir_src -> build -> rmdir(build) -> write(build, "plain")
    //    Must emit Created(root/build) & Rescan(root), ZERO Renamed(root/build).
    let outer_1 = tempfile::tempdir().expect("outer_1 tempdir");
    let outer_1_canon = std::fs::canonicalize(outer_1.path()).expect("canon outer_1");
    let root_1 = outer_1_canon.join("watched");
    let outside_1 = outer_1_canon.join("outside");
    let dir_src_1 = root_1.join("dir_src");
    let ext_dir_1 = outside_1.join("ext_dir");
    std::fs::create_dir_all(&dir_src_1).expect("create dir_src");
    std::fs::create_dir_all(&ext_dir_1).expect("create ext_dir");
    std::fs::write(root_1.join(".gitignore"), "build/\n").expect("write .gitignore");

    let child_1 = PausedWatcherChild::spawn(&root_1, false, true, &[], 25);
    child_1.pause();
    let build_1 = root_1.join("build");
    std::fs::rename(&ext_dir_1, &build_1).expect("ext_dir -> build");
    std::fs::rename(&dir_src_1, &build_1).expect("dir_src -> build");
    std::fs::remove_dir(&build_1).expect("rmdir build");
    std::fs::write(&build_1, b"plain").expect("write plain build");
    child_1.resume();

    let _ = child_1.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &build_1)
            && PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_1)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_1 = child_1.read_events();
    let build_1_str = build_1.to_string_lossy();
    assert!(
        PausedWatcherChild::has_logged(&evs_1, WatchEventKind::Created, &build_1),
        "expected Created(root/build), got: {evs_1:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&evs_1, WatchEventKind::Rescan, &root_1),
        "expected Rescan(root), got: {evs_1:?}"
    );
    assert!(
        !evs_1
            .iter()
            .any(|ev| ev.kind == "renamed" && ev.paths.iter().any(|p| p == build_1_str.as_ref())),
        "paired dir rename overwriting speculative build/ must retract pending Renamed(build): {evs_1:?}"
    );
    drop(child_1);

    // 2. Symmetric `.gitignore = "/build\n!/build/\n"`:
    //    ext_plain -> build -> file_src -> build -> remove_file(build) -> create_dir(build).
    //    Must emit Created(root/build) & Rescan(root), ZERO Renamed(root/build).
    let outer_2 = tempfile::tempdir().expect("outer_2 tempdir");
    let outer_2_canon = std::fs::canonicalize(outer_2.path()).expect("canon outer_2");
    let root_2 = outer_2_canon.join("watched");
    let outside_2 = outer_2_canon.join("outside");
    let file_src_2 = root_2.join("file_src");
    let ext_plain_2 = outside_2.join("ext_plain");
    std::fs::create_dir(&root_2).expect("create root_2");
    std::fs::create_dir(&outside_2).expect("create outside_2");
    std::fs::write(&file_src_2, b"src file").expect("write file_src");
    std::fs::write(&ext_plain_2, b"ext plain").expect("write ext_plain");
    std::fs::write(root_2.join(".gitignore"), "/build\n!/build/\n").expect("write .gitignore");

    let child_2 = PausedWatcherChild::spawn(&root_2, false, true, &[], 25);
    child_2.pause();
    let build_2 = root_2.join("build");
    std::fs::rename(&ext_plain_2, &build_2).expect("ext_plain -> build");
    std::fs::rename(&file_src_2, &build_2).expect("file_src -> build");
    std::fs::remove_file(&build_2).expect("remove_file build");
    std::fs::create_dir(&build_2).expect("mkdir build");
    child_2.resume();

    let _ = child_2.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &build_2)
            && PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_2)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_2 = child_2.read_events();
    let build_2_str = build_2.to_string_lossy();
    assert!(
        PausedWatcherChild::has_logged(&evs_2, WatchEventKind::Created, &build_2),
        "expected Created(root/build), got: {evs_2:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&evs_2, WatchEventKind::Rescan, &root_2),
        "expected Rescan(root), got: {evs_2:?}"
    );
    assert!(
        !evs_2
            .iter()
            .any(|ev| ev.kind == "renamed" && ev.paths.iter().any(|p| p == build_2_str.as_ref())),
        "paired plain-file rename overwriting speculative build must retract pending Renamed(build): {evs_2:?}"
    );
    drop(child_2);

    // 3. Control: ext_plain -> root/build, wait > SPECULATIVE_RENAME_HOLD to confirm Renamed(build),
    //    then rename(file_src, build): emits paired Renamed([file_src, build]) with ZERO Rescan.
    let outer_3 = tempfile::tempdir().expect("outer_3 tempdir");
    let outer_3_canon = std::fs::canonicalize(outer_3.path()).expect("canon outer_3");
    let root_3 = outer_3_canon.join("watched");
    let outside_3 = outer_3_canon.join("outside");
    let file_src_3 = root_3.join("file_src");
    let ext_plain_3 = outside_3.join("ext_plain");
    std::fs::create_dir(&root_3).expect("create root_3");
    std::fs::create_dir(&outside_3).expect("create outside_3");
    std::fs::write(&file_src_3, b"src file").expect("write file_src");
    std::fs::write(&ext_plain_3, b"ext plain").expect("write ext_plain");
    std::fs::write(root_3.join(".gitignore"), "build/\n").expect("write .gitignore");

    let root_3_str = root_3.to_string_lossy().into_owned();
    let sys_3 = make_system(vec![root_3_str.clone()], None);
    let mut watcher_3 = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_3.clone(),
    )
    .expect("new watcher_3");
    let (mut rx_3, _stop_3) = watcher_3
        .watch_channel(&root_3_str, &sys_3)
        .expect("watch root_3");

    let build_3 = root_3.join("build");
    std::fs::rename(&ext_plain_3, &build_3).expect("ext_plain -> build");
    let confirmed = collect_events_until(&mut rx_3, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &build_3)
    });
    assert!(has_exact_path_event(&confirmed, WatchEventKind::Renamed, &build_3));
    let _ = drain_quiet(&mut rx_3, Duration::from_millis(60));

    std::fs::rename(&file_src_3, &build_3).expect("file_src -> build");
    let file_src_3_str = file_src_3.to_string_lossy();
    let build_3_str = build_3.to_string_lossy();
    let ctrl_evs = collect_events_until(&mut rx_3, Duration::from_secs(3), |evs| {
        evs.iter().any(|ev| {
            ev.kind == WatchEventKind::Renamed
                && ev.paths.iter().any(|p| p == file_src_3_str.as_ref())
                && ev.paths.iter().any(|p| p == build_3_str.as_ref())
        })
    });
    let ctrl_extra = drain_quiet(&mut rx_3, Duration::from_millis(100));
    let combined_3: Vec<FileEvent> = ctrl_evs.into_iter().chain(ctrl_extra).collect();
    assert!(
        combined_3.iter().any(|ev| {
            ev.kind == WatchEventKind::Renamed
                && ev.paths.iter().any(|p| p == file_src_3_str.as_ref())
                && ev.paths.iter().any(|p| p == build_3_str.as_ref())
        }),
        "confirmed build overwritten by file_src must emit paired Renamed([file_src, build]): {combined_3:?}"
    );
    assert!(
        !has_exact_path_event(&combined_3, WatchEventKind::Rescan, &root_3),
        "confirmed build overwritten by file_src must not emit spurious Rescan(root): {combined_3:?}"
    );
    watcher_3.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_evicted_sensitive_entry_modify_suppresses_live_probe_and_never_leaks_ignored_dir() {
    use std::os::unix::fs::PermissionsExt;

    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let ext_dir = outside.join("ext_dir");
    std::fs::create_dir(&root).expect("create root");
    std::fs::create_dir_all(&ext_dir).expect("create outside/ext_dir");
    std::fs::write(root.join(".gitignore"), "item_*/\n").expect("write .gitignore");

    // Prepare 1,024 plain files outside to overflow SpeculativeRenameQueue and evict `item_0000`.
    let mut ext_files = Vec::with_capacity(1024);
    for i in 1..=1024u32 {
        let p = outside.join(format!("item_{i:04}"));
        std::fs::File::create(&p).expect("create outside item");
        ext_files.push((p, root.join(format!("item_{i:04}"))));
    }

    let child = PausedWatcherChild::spawn(&root, false, true, &[], 25);
    child.pause();

    let item_0 = root.join("item_0000");
    std::fs::rename(&ext_dir, &item_0).expect("ext_dir -> item_0000");
    for (src, dst) in &ext_files {
        std::fs::rename(src, dst).expect("move item_0001..1024 into root");
    }
    std::fs::set_permissions(&item_0, std::fs::Permissions::from_mode(0o750)).expect("chmod item_0000");
    std::fs::rename(&item_0, outside.join("ext_dir_out")).expect("item_0000 -> outside");
    std::fs::File::create(&item_0).expect("create plain item_0000");

    child.resume();
    let _ = child.wait_events_until(Duration::from_secs(6), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Created, &item_0)
            && PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();
    let item_0_str = item_0.to_string_lossy();
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Created, &item_0),
        "expected Created(root/item_0000), got: {events:?}"
    );
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &root),
        "expected Rescan(root), got: {events:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&events, WatchEventKind::Modified, &item_0),
        "uncached evicted sensitive dir chmod must never leak Modified(item_0000): {events:?}"
    );
    assert!(
        !events
            .iter()
            .any(|ev| ev.kind == "renamed" && ev.paths.iter().any(|p| p == item_0_str.as_ref())),
        "evicted sensitive dir must never leak Renamed(item_0000): {events:?}"
    );

    // Control: modifying the now-tracked plain file `root/item_0000` delivers Modified with ZERO Rescan.
    let before_ctrl = child.read_events().len();
    std::fs::write(&item_0, b"updated plain").expect("modify tracked item_0000");
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(&evs[before_ctrl..], WatchEventKind::Modified, &item_0)
    });
    std::thread::sleep(Duration::from_millis(100));
    let ctrl_tail = &child.read_events()[before_ctrl..];
    assert!(
        PausedWatcherChild::has_logged(ctrl_tail, WatchEventKind::Modified, &item_0),
        "tracked plain file item_0000 must emit Modified(item_0000), got: {ctrl_tail:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(ctrl_tail, WatchEventKind::Rescan, &root),
        "modifying tracked plain file item_0000 must not emit spurious Rescan(root): {ctrl_tail:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn paused_non_recursive_inotify_overflow_reseeds_path_types_without_gitignore_leak() {
    use std::os::unix::fs::PermissionsExt;

    use paused_child_harness::PausedWatcherChild;

    let max_queued: usize = std::fs::read_to_string("/proc/sys/fs/inotify/max_queued_events")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(16_384);
    const MAX_TESTABLE_INOTIFY_QUEUE: usize = 65_536;
    if max_queued > MAX_TESTABLE_INOTIFY_QUEUE {
        eprintln!(
            "skipping non-recursive inotify overflow reseed test: host max_queued_events={max_queued} exceeds bounded limit {MAX_TESTABLE_INOTIFY_QUEUE}"
        );
        return;
    }

    // 1. Plain file `root/build` replaced by ignored directory `root/build/` during Q_OVERFLOW:
    //    after Rescan(root), chmod(root/build, 0o750) must stay ignored (ZERO Modified(root/build)).
    let outer_1 = tempfile::tempdir().expect("outer_1 tempdir");
    let root_1 = std::fs::canonicalize(outer_1.path()).expect("canon outer_1");
    let build_1 = root_1.join("build");
    let flood_a = root_1.join("flood_a.tmp");
    let flood_b = root_1.join("flood_b.tmp");
    std::fs::write(root_1.join(".gitignore"), "build/\n").expect("write .gitignore");
    std::fs::write(&build_1, b"plain build").expect("write plain build");
    std::fs::write(&flood_a, b"a").expect("write flood_a");
    std::fs::write(&flood_b, b"b").expect("write flood_b");

    let child_1 = PausedWatcherChild::spawn(&root_1, false, true, &[], 25);
    child_1.pause();

    let burst = max_queued + 2_048;
    let mode_a = std::fs::Permissions::from_mode(0o644);
    let mode_b = std::fs::Permissions::from_mode(0o640);
    for i in 0..burst {
        let target = if i % 2 == 0 { &flood_a } else { &flood_b };
        let perms = if (i / 2) % 2 == 0 {
            mode_b.clone()
        } else {
            mode_a.clone()
        };
        std::fs::set_permissions(target, perms).expect("chmod flood target");
    }
    std::fs::remove_file(&build_1).expect("remove plain build during overflow");
    std::fs::create_dir(&build_1).expect("create ignored dir build/ during overflow");
    child_1.resume();

    let rescan_evs = child_1.wait_events_until(Duration::from_secs(6), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_1)
    });
    assert!(
        PausedWatcherChild::has_logged(&rescan_evs, WatchEventKind::Rescan, &root_1),
        "expected Rescan(root) after non-recursive Q_OVERFLOW, got: {rescan_evs:?}"
    );
    std::thread::sleep(Duration::from_millis(120));
    let before_probe = child_1.read_events().len();

    let sentinel_1 = root_1.join("sentinel.txt");
    std::fs::set_permissions(&build_1, std::fs::Permissions::from_mode(0o750)).expect("chmod build/");
    std::fs::write(&sentinel_1, b"sentinel").expect("write sentinel.txt");
    let _ = child_1.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(&evs[before_probe..], WatchEventKind::Created, &sentinel_1)
    });
    std::thread::sleep(Duration::from_millis(100));
    let post_evs = &child_1.read_events()[before_probe..];
    assert!(
        PausedWatcherChild::has_logged(post_evs, WatchEventKind::Created, &sentinel_1),
        "expected Created(sentinel.txt), got: {post_evs:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(post_evs, WatchEventKind::Modified, &build_1),
        "re-seeded PathTypeTracker after non-recursive Q_OVERFLOW must ignore dir build/: {post_evs:?}"
    );
    drop(child_1);

    // 2. Control: `root/build` remains a plain file across Q_OVERFLOW; writing to it after Rescan
    //    emits Modified(root/build) with NO extra Rescan(root).
    let outer_2 = tempfile::tempdir().expect("outer_2 tempdir");
    let root_2 = std::fs::canonicalize(outer_2.path()).expect("canon outer_2");
    let build_2 = root_2.join("build");
    let flood_c = root_2.join("flood_c.tmp");
    let flood_d = root_2.join("flood_d.tmp");
    std::fs::write(root_2.join(".gitignore"), "build/\n").expect("write .gitignore");
    std::fs::write(&build_2, b"plain build").expect("write plain build");
    std::fs::write(&flood_c, b"c").expect("write flood_c");
    std::fs::write(&flood_d, b"d").expect("write flood_d");

    let child_2 = PausedWatcherChild::spawn(&root_2, false, true, &[], 25);
    child_2.pause();
    for i in 0..burst {
        let target = if i % 2 == 0 { &flood_c } else { &flood_d };
        let perms = if (i / 2) % 2 == 0 {
            mode_b.clone()
        } else {
            mode_a.clone()
        };
        std::fs::set_permissions(target, perms).expect("chmod flood control");
    }
    child_2.resume();

    let ctrl_rescan = child_2.wait_events_until(Duration::from_secs(6), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_2)
    });
    assert!(PausedWatcherChild::has_logged(&ctrl_rescan, WatchEventKind::Rescan, &root_2));
    std::thread::sleep(Duration::from_millis(120));
    let before_ctrl = child_2.read_events().len();

    std::fs::write(&build_2, b"updated plain build").expect("modify plain build after overflow");
    let _ = child_2.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(&evs[before_ctrl..], WatchEventKind::Modified, &build_2)
    });
    std::thread::sleep(Duration::from_millis(100));
    let ctrl_tail = &child_2.read_events()[before_ctrl..];
    assert!(
        PausedWatcherChild::has_logged(ctrl_tail, WatchEventKind::Modified, &build_2),
        "plain file `build` surviving overflow must emit Modified(build), got: {ctrl_tail:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(ctrl_tail, WatchEventKind::Rescan, &root_2),
        "plain file `build` modify after overflow must not emit extra Rescan(root): {ctrl_tail:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn speculative_rename_confirmed_by_typed_remove_within_hold_emits_renamed_and_removed_without_rescan() {
    // 1. `.gitignore = "build/\n"`: move external plain file -> root/build, then remove_file within
    //    SPECULATIVE_RENAME_HOLD (20ms): emits BOTH Renamed(root/build) and Removed(root/build), ZERO Rescan.
    let outer_1 = tempfile::tempdir().expect("outer_1 tempdir");
    let outer_1_canon = std::fs::canonicalize(outer_1.path()).expect("canon outer_1");
    let root_1 = outer_1_canon.join("watched");
    let outside_1 = outer_1_canon.join("outside");
    let ext_plain_1 = outside_1.join("ext_plain");
    let build_1 = root_1.join("build");
    std::fs::create_dir(&root_1).expect("create root_1");
    std::fs::create_dir(&outside_1).expect("create outside_1");
    std::fs::write(root_1.join(".gitignore"), "build/\n").expect("write .gitignore");
    std::fs::write(&ext_plain_1, b"plain").expect("write ext_plain");

    let root_1_str = root_1.to_string_lossy().into_owned();
    let sys_1 = make_system(vec![root_1_str.clone()], None);
    let mut watcher_1 = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_1.clone(),
    )
    .expect("new watcher_1");
    let (mut rx_1, _stop_1) = watcher_1
        .watch_channel(&root_1_str, &sys_1)
        .expect("watch root_1");

    std::fs::rename(&ext_plain_1, &build_1).expect("ext_plain -> build");
    std::thread::sleep(Duration::from_millis(6));
    std::fs::remove_file(&build_1).expect("remove_file build inside 20ms hold");

    let evs_1 = collect_events_until(&mut rx_1, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &build_1)
            && has_exact_path_event(evs, WatchEventKind::Removed, &build_1)
    });
    let extra_1 = drain_quiet(&mut rx_1, Duration::from_millis(100));
    let combined_1: Vec<FileEvent> = evs_1.into_iter().chain(extra_1).collect();
    assert!(
        has_exact_path_event(&combined_1, WatchEventKind::Renamed, &build_1),
        "expected Renamed(root/build), got: {combined_1:?}"
    );
    assert!(
        has_exact_path_event(&combined_1, WatchEventKind::Removed, &build_1),
        "expected Removed(root/build), got: {combined_1:?}"
    );
    assert!(
        !has_exact_path_event(&combined_1, WatchEventKind::Rescan, &root_1),
        "typed Remove(File) confirming speculative plain file must not emit Rescan(root): {combined_1:?}"
    );

    // Control under `build/`: move external ignored dir -> root/build, then remove_dir within 20ms:
    // ZERO Renamed, ZERO Removed, ZERO Rescan.
    let ext_dir_ctrl = outside_1.join("ext_dir_ctrl");
    std::fs::create_dir(&ext_dir_ctrl).expect("create ext_dir_ctrl");
    std::fs::rename(&ext_dir_ctrl, &build_1).expect("ext_dir -> build");
    std::thread::sleep(Duration::from_millis(6));
    std::fs::remove_dir(&build_1).expect("remove_dir ignored build inside 20ms hold");
    let ctrl_evs = drain_quiet(&mut rx_1, Duration::from_millis(120));
    assert!(
        !has_exact_path_event(&ctrl_evs, WatchEventKind::Renamed, &build_1)
            && !has_exact_path_event(&ctrl_evs, WatchEventKind::Removed, &build_1)
            && !has_exact_path_event(&ctrl_evs, WatchEventKind::Rescan, &root_1),
        "filtered ignored dir move-in + rmdir inside 20ms hold must emit zero Renamed/Removed/Rescan: {ctrl_evs:?}"
    );
    watcher_1.close();

    // 2. Symmetric `.gitignore = "/build\n!/build/\n"`: move external dir -> root/build, then
    //    remove_dir within 20ms: emits BOTH Renamed(root/build) and Removed(root/build), ZERO Rescan.
    let outer_2 = tempfile::tempdir().expect("outer_2 tempdir");
    let outer_2_canon = std::fs::canonicalize(outer_2.path()).expect("canon outer_2");
    let root_2 = outer_2_canon.join("watched");
    let outside_2 = outer_2_canon.join("outside");
    let ext_dir_2 = outside_2.join("ext_dir");
    let build_2 = root_2.join("build");
    std::fs::create_dir(&root_2).expect("create root_2");
    std::fs::create_dir_all(&ext_dir_2).expect("create ext_dir_2");
    std::fs::write(root_2.join(".gitignore"), "/build\n!/build/\n").expect("write .gitignore");

    let root_2_str = root_2.to_string_lossy().into_owned();
    let sys_2 = make_system(vec![root_2_str.clone()], None);
    let mut watcher_2 = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_2.clone(),
    )
    .expect("new watcher_2");
    let (mut rx_2, _stop_2) = watcher_2
        .watch_channel(&root_2_str, &sys_2)
        .expect("watch root_2");

    std::fs::rename(&ext_dir_2, &build_2).expect("ext_dir -> build");
    std::thread::sleep(Duration::from_millis(6));
    std::fs::remove_dir(&build_2).expect("remove_dir build inside 20ms hold");

    let evs_2 = collect_events_until(&mut rx_2, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Renamed, &build_2)
            && has_exact_path_event(evs, WatchEventKind::Removed, &build_2)
    });
    let extra_2 = drain_quiet(&mut rx_2, Duration::from_millis(100));
    let combined_2: Vec<FileEvent> = evs_2.into_iter().chain(extra_2).collect();
    assert!(
        has_exact_path_event(&combined_2, WatchEventKind::Renamed, &build_2),
        "expected Renamed(root/build) under !/build/, got: {combined_2:?}"
    );
    assert!(
        has_exact_path_event(&combined_2, WatchEventKind::Removed, &build_2),
        "expected Removed(root/build) under !/build/, got: {combined_2:?}"
    );
    assert!(
        !has_exact_path_event(&combined_2, WatchEventKind::Rescan, &root_2),
        "typed Remove(Folder) confirming speculative whitelisted dir must not emit Rescan(root): {combined_2:?}"
    );
    watcher_2.close();
}

#[cfg(target_os = "macos")]
#[test]
fn macos_fsevents_rename_any_clears_stale_descendants_and_suppresses_type_flip() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let sub = root.join("sub");
    let sub_build = sub.join("build");
    let root_build = root.join("build");
    std::fs::create_dir_all(&sub).expect("create root/sub");
    std::fs::create_dir_all(&root_build).expect("create root/build/");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");
    std::fs::write(&sub_build, b"old plain").expect("write root/sub/build");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // 1. Replace `root/sub` with an empty directory so stale `root/sub/build` is purged.
    std::fs::rename(&sub, outside.join("sub_old")).expect("move sub out");
    std::fs::create_dir(&sub).expect("recreate empty sub");
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &sub)
            || has_exact_path_event(evs, WatchEventKind::Renamed, &sub)
    });
    let _ = drain_quiet(&mut rx, Duration::from_millis(120));

    // 2. Replace ignored directory `root/build/` with a plain file `root/build`:
    //    type flip must not leak ignored dir `root/build/` as `Renamed(root/build)`.
    std::fs::rename(&root_build, outside.join("build_dir_out")).expect("move root/build/ out");
    std::fs::write(&root_build, b"plain file").expect("create plain root/build");
    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &root_build)
            || has_exact_path_event(evs, WatchEventKind::Rescan, &root)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(120));
    let combined: Vec<FileEvent> = events.into_iter().chain(extra).collect();
    assert!(
        has_exact_path_event(&combined, WatchEventKind::Created, &root_build)
            || has_exact_path_event(&combined, WatchEventKind::Rescan, &root),
        "expected Created(root/build) or Rescan(root) on type flip, got: {combined:?}"
    );
    assert!(
        !has_exact_path_event(&combined, WatchEventKind::Renamed, &root_build),
        "type flip from ignored dir build/ to plain file must not emit Renamed(root/build): {combined:?}"
    );

    // 3. Coalesced FSEvents type flip under `/build\n!/build/\n`: plain file `build` replaced by dir `build/`
    //    must not emit `Renamed(root/build)`.
    let outer_2 = tempfile::tempdir().expect("outer_2 tempdir");
    let outer_2_canon = std::fs::canonicalize(outer_2.path()).expect("canon outer_2");
    let root_2 = outer_2_canon.join("watched");
    let outside_2 = outer_2_canon.join("outside");
    let build_2 = root_2.join("build");
    std::fs::create_dir(&root_2).expect("create root_2");
    std::fs::create_dir(&outside_2).expect("create outside_2");
    std::fs::write(root_2.join(".gitignore"), "/build\n!/build/\n").expect("write .gitignore");
    std::fs::write(&build_2, b"ignored plain").expect("write plain build_2");

    let root_2_str = root_2.to_string_lossy().into_owned();
    let sys_2 = make_system(vec![root_2_str.clone()], None);
    let mut watcher_2 = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(false),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_2.clone(),
    )
    .expect("new watcher_2");
    let (mut rx_2, _stop_2) = watcher_2
        .watch_channel(&root_2_str, &sys_2)
        .expect("watch root_2");

    std::fs::rename(&build_2, outside_2.join("build_plain_out")).expect("move plain build_2 out");
    std::fs::create_dir(&build_2).expect("create dir build_2/");
    let evs_2 = collect_events_until(&mut rx_2, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &build_2)
            || has_exact_path_event(evs, WatchEventKind::Rescan, &root_2)
    });
    let extra_2 = drain_quiet(&mut rx_2, Duration::from_millis(120));
    let combined_2: Vec<FileEvent> = evs_2.into_iter().chain(extra_2).collect();
    assert!(
        has_exact_path_event(&combined_2, WatchEventKind::Created, &build_2)
            || has_exact_path_event(&combined_2, WatchEventKind::Rescan, &root_2),
        "expected Created(root/build) or Rescan(root), got: {combined_2:?}"
    );
    assert!(
        !has_exact_path_event(&combined_2, WatchEventKind::Renamed, &build_2),
        "coalesced Create+RenameMode::Any from ignored plain file to dir must not emit Renamed(build): {combined_2:?}"
    );

    // 4. Same `/build\n!/build/\n` type flip where replacement dir `build/` is also moved away before
    //    `RenameMode::Any` runs (path missing on disk): must still suppress `Renamed(root/build)`.
    std::fs::remove_dir(&build_2).expect("remove dir build_2");
    std::fs::write(&build_2, b"ignored plain 2").expect("write plain build_2");
    let _ = drain_quiet(&mut rx_2, Duration::from_millis(120));
    std::fs::rename(&build_2, outside_2.join("build_plain_out_2")).expect("move plain build_2 out");
    std::fs::create_dir(&build_2).expect("create dir build_2/");
    std::fs::rename(&build_2, outside_2.join("build_dir_out_2")).expect("move dir build_2/ out");
    let evs_2b = drain_quiet(&mut rx_2, Duration::from_millis(200));
    assert!(
        !has_exact_path_event(&evs_2b, WatchEventKind::Renamed, &build_2),
        "missing-path RenameMode::Any after Create type flip must not emit Renamed(build): {evs_2b:?}"
    );

    // 5. Coalesced `Create -> Remove` type flip under `/build\n!/build/\n`: deleting ignored plain file
    //    `build` and immediately creating whitelisted directory `build/` must not emit bogus `Removed(build)`.
    std::fs::write(&build_2, b"ignored plain 3").expect("write plain build_2");
    let _ = drain_quiet(&mut rx_2, Duration::from_millis(120));
    std::fs::remove_file(&build_2).expect("remove plain build_2");
    std::fs::create_dir(&build_2).expect("create dir build_2/");
    let evs_2c = collect_events_until(&mut rx_2, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &build_2)
            || has_exact_path_event(evs, WatchEventKind::Rescan, &root_2)
    });
    let extra_2c = drain_quiet(&mut rx_2, Duration::from_millis(120));
    let combined_2c: Vec<FileEvent> = evs_2c.into_iter().chain(extra_2c).collect();
    assert!(
        !has_exact_path_event(&combined_2c, WatchEventKind::Removed, &build_2),
        "coalesced Create+Remove from ignored plain file to live dir must not emit Removed(build): {combined_2c:?}"
    );

    // 6. Coalesced `Create -> Modify -> Remove` under `/build\n!/build/\n`: modifying ignored plain
    //    file `build`, deleting it, and immediately creating whitelisted dir `build/` must not leak
    //    `Modified(build)` or `Removed(build)`.
    std::fs::remove_dir(&build_2).expect("rmdir build_2");
    std::fs::write(&build_2, b"ignored plain 4").expect("write plain build_2");
    let _ = drain_quiet(&mut rx_2, Duration::from_millis(120));
    std::fs::write(&build_2, b"secret ignored write").expect("modify plain build_2");
    std::fs::remove_file(&build_2).expect("remove plain build_2");
    std::fs::create_dir(&build_2).expect("create dir build_2/");
    let evs_2d = collect_events_until(&mut rx_2, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &build_2)
            || has_exact_path_event(evs, WatchEventKind::Rescan, &root_2)
    });
    let extra_2d = drain_quiet(&mut rx_2, Duration::from_millis(120));
    let combined_2d: Vec<FileEvent> = evs_2d.into_iter().chain(extra_2d).collect();
    assert!(
        !has_exact_path_event(&combined_2d, WatchEventKind::Modified, &build_2)
            && !has_exact_path_event(&combined_2d, WatchEventKind::Removed, &build_2),
        "coalesced Create+Modify+Remove from ignored plain file to live dir must not emit Modified/Removed(build): {combined_2d:?}"
    );

    // 7. Coalesced `IS_DIR | IS_FILE` directory-to-file replacement under `/build\n!/build/\n`:
    //    replacing whitelisted dir `build/` with ignored plain file `build` and writing to it
    //    must not leak `Modified(build)` or `Removed(build)`.
    let _ = drain_quiet(&mut rx_2, Duration::from_millis(120));
    std::fs::remove_dir(&build_2).expect("rmdir build_2");
    std::fs::write(&build_2, b"ignored plain replacing dir").expect("write plain build_2");
    let evs_2e = drain_quiet(&mut rx_2, Duration::from_millis(200));
    assert!(
        !has_exact_path_event(&evs_2e, WatchEventKind::Modified, &build_2)
            && !has_exact_path_event(&evs_2e, WatchEventKind::Removed, &build_2),
        "coalesced dir-to-file replacement under !/build/ must not leak Modified/Removed(build): {evs_2e:?}"
    );

    // 8. Uncached `/build\n!/build/\n` coalesced `write(build) -> remove_file(build) -> mkdir(build)`
    //    must not leak `Modified(build)` or phantom `Removed(build)`.
    std::fs::remove_file(&build_2).expect("remove plain build_2");
    let _ = drain_quiet(&mut rx_2, Duration::from_millis(120));
    std::fs::write(&build_2, b"ephemeral plain").expect("write ephemeral build_2");
    std::fs::remove_file(&build_2).expect("remove ephemeral build_2");
    std::fs::create_dir(&build_2).expect("mkdir live build_2/");
    let evs_2f = collect_events_until(&mut rx_2, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &build_2)
            || has_exact_path_event(evs, WatchEventKind::Rescan, &root_2)
    });
    let extra_2f = drain_quiet(&mut rx_2, Duration::from_millis(120));
    let combined_2f: Vec<FileEvent> = evs_2f.into_iter().chain(extra_2f).collect();
    assert!(
        !has_exact_path_event(&combined_2f, WatchEventKind::Modified, &build_2)
            && !has_exact_path_event(&combined_2f, WatchEventKind::Removed, &build_2),
        "uncached file-to-dir coalesced sequence under !/build/ must not leak Modified/Removed(build): {combined_2f:?}"
    );

    // 9. Coalesced `RenameMode::Any -> Modify(Data) -> Remove(Folder)` when ignored plain file `build`
    //    is moved away and replaced transiently by dir+file then removed: must not leak phantom `Removed(build)`.
    std::fs::remove_dir(&build_2).expect("rmdir build_2");
    std::fs::write(&build_2, b"ignored plain 5").expect("write plain build_2");
    let _ = drain_quiet(&mut rx_2, Duration::from_millis(120));
    std::fs::rename(&build_2, outside_2.join("build_plain_out_5")).expect("move plain build_2 out");
    std::fs::create_dir(&build_2).expect("mkdir transient build_2/");
    std::fs::remove_dir(&build_2).expect("rmdir transient build_2/");
    std::fs::write(&build_2, b"transient file").expect("write transient file");
    std::fs::remove_file(&build_2).expect("remove transient file");
    let evs_2g = drain_quiet(&mut rx_2, Duration::from_millis(200));
    assert!(
        !has_exact_path_event(&evs_2g, WatchEventKind::Removed, &build_2),
        "coalesced Rename+Modify(Data)+Remove(Folder) under !/build/ must not leak Removed(build): {evs_2g:?}"
    );
    watcher_2.close();

    watcher.close();
}

#[cfg(unix)]
#[test]
fn is_contained_in_root_rejects_external_dangling_and_existing_symlinks_but_allows_in_root_dangling() {
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let allowed = outer_canon.join("allowed");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&allowed).expect("create allowed");
    std::fs::create_dir(&outside).expect("create outside");
    let outside_existing = outside.join("existing.txt");
    std::fs::write(&outside_existing, b"secret").expect("write outside/existing.txt");

    let ext_dangling = allowed.join("ext_dangling");
    let ext_existing = allowed.join("ext_existing");
    let in_dangling = allowed.join("in_dangling");
    std::os::unix::fs::symlink(outside.join("missing.txt"), &ext_dangling).expect("symlink ext_dangling");
    std::os::unix::fs::symlink(&outside_existing, &ext_existing).expect("symlink ext_existing");
    std::os::unix::fs::symlink(allowed.join("missing.txt"), &in_dangling).expect("symlink in_dangling");

    let allowed_str = allowed.to_string_lossy().into_owned();
    let sys = make_system(vec![allowed_str], None);
    let data_dir = sys.data_dir.as_deref().unwrap_or_else(|| Path::new(""));

    assert!(
        !is_contained_in_root(&ext_dangling, &allowed, &sys.paths, data_dir, &sys.access),
        "dangling symlink pointing outside granted root must fail containment"
    );
    assert!(
        !is_contained_in_root(&ext_existing, &allowed, &sys.paths, data_dir, &sys.access),
        "existing symlink pointing outside granted root must fail containment"
    );
    assert!(
        is_contained_in_root(&in_dangling, &allowed, &sys.paths, data_dir, &sys.access),
        "dangling symlink staying inside granted root must pass containment"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn paused_single_file_replaced_by_external_dangling_symlink_emits_rescan_and_eof_without_removed() {
    use paused_child_harness::PausedWatcherChild;

    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let allowed = outer_canon.join("allowed");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&allowed).expect("create allowed");
    std::fs::create_dir(&outside).expect("create outside");
    let target = allowed.join("a.txt");
    std::fs::write(&target, b"original").expect("write allowed/a.txt");

    let child = PausedWatcherChild::spawn_with_grant(&target, &allowed, false, false, &[], 25);
    child.pause();

    std::fs::remove_file(&target).expect("unlink allowed/a.txt");
    std::os::unix::fs::symlink(outside.join("missing.txt"), &target)
        .expect("replace allowed/a.txt with external dangling symlink");
    child.resume();

    let events = child.wait_events_until(Duration::from_secs(4), |evs| evs.iter().any(|ev| ev.kind == "eof"));
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &target),
        "expected terminal Rescan(allowed/a.txt), got: {events:?}"
    );
    assert!(
        events.iter().any(|ev| ev.kind == "eof"),
        "expected EOF after terminal Rescan, got: {events:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&events, WatchEventKind::Removed, &target),
        "file replaced by external dangling symlink must emit Rescan + EOF and ZERO Removed: {events:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn paused_moved_out_recreated_dir_rejects_mismatched_external_create_without_cache_poisoning() {
    use std::os::unix::fs::PermissionsExt;

    use paused_child_harness::PausedWatcherChild;

    // 1. Paused: rename(root/a, outside/a) -> create_dir(root/a) -> create_dir(root/a/build) ->
    //    File::create(outside/a/build) under `.gitignore = "build/\n"`:
    //    Must emit Rescan(root) and ZERO Created(root/a/build), and subsequent chmod(root/a/build, 0o750)
    //    + sentinel.txt must emit Created(sentinel.txt) and ZERO Modified(root/a/build).
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let dir_a = root.join("a");
    let a_build = dir_a.join("build");
    std::fs::create_dir_all(&dir_a).expect("create root/a");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    let child = PausedWatcherChild::spawn(&root, true, true, &[], 25);
    child.pause();
    let outside_a = outside.join("a");
    std::fs::rename(&dir_a, &outside_a).expect("rename root/a -> outside/a");
    std::fs::create_dir(&dir_a).expect("recreate root/a");
    std::fs::create_dir(&a_build).expect("create ignored dir root/a/build");
    std::fs::File::create(outside_a.join("build")).expect("create outside/a/build plain file");
    child.resume();

    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_1 = child.read_events();
    assert!(
        PausedWatcherChild::has_logged(&evs_1, WatchEventKind::Rescan, &root),
        "expected Rescan(root) for mismatched external Create(File) against recreated dir, got: {evs_1:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&evs_1, WatchEventKind::Created, &a_build),
        "external File::create(outside/a/build) must never leak as Created(root/a/build): {evs_1:?}"
    );

    // Wait past the 250ms conflict window and verify `root/a/build` is still treated as an ignored dir.
    std::thread::sleep(Duration::from_millis(200));
    let before_chmod = child.read_events().len();
    let sentinel = dir_a.join("sentinel.txt");
    std::fs::set_permissions(&a_build, std::fs::Permissions::from_mode(0o750)).expect("chmod a/build/");
    std::fs::write(&sentinel, b"sentinel").expect("write a/sentinel.txt");
    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(&evs[before_chmod..], WatchEventKind::Created, &sentinel)
    });
    std::thread::sleep(Duration::from_millis(100));
    let evs_2 = &child.read_events()[before_chmod..];
    assert!(
        PausedWatcherChild::has_logged(evs_2, WatchEventKind::Created, &sentinel),
        "expected Created(root/a/sentinel.txt), got: {evs_2:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(evs_2, WatchEventKind::Modified, &a_build),
        "ignored dir root/a/build must not be cache-poisoned as plain file: {evs_2:?}"
    );
    drop(child);

    // 2. Control: unpaused `rename(root/a, outside/a) -> create_dir(root/a)`, wait for `Created(root/a)`,
    //    then within 250ms create `root/a/legit.txt`: emits `Created(root/a/legit.txt)` with ZERO Rescan.
    let outer_c = tempfile::tempdir().expect("outer_c tempdir");
    let outer_c_canon = std::fs::canonicalize(outer_c.path()).expect("canon outer_c");
    let root_c = outer_c_canon.join("watched");
    let outside_c = outer_c_canon.join("outside");
    let dir_a_c = root_c.join("a");
    std::fs::create_dir_all(&dir_a_c).expect("create root_c/a");
    std::fs::create_dir(&outside_c).expect("create outside_c");

    let root_c_str = root_c.to_string_lossy().into_owned();
    let sys_c = make_system(vec![root_c_str.clone()], None);
    let mut watcher_c = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_c.clone(),
    )
    .expect("new watcher_c");
    let (mut rx_c, _stop_c) = watcher_c
        .watch_channel(&root_c_str, &sys_c)
        .expect("watch root_c");

    std::fs::rename(&dir_a_c, outside_c.join("a")).expect("move root_c/a out");
    std::fs::create_dir(&dir_a_c).expect("recreate root_c/a");
    let _ = collect_events_until(&mut rx_c, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &dir_a_c)
    });
    let _ = drain_quiet(&mut rx_c, Duration::from_millis(40));

    let legit_c = dir_a_c.join("legit.txt");
    std::fs::File::create(&legit_c).expect("create root_c/a/legit.txt inside 250ms conflict window");
    let ctrl_evs = collect_events_until(&mut rx_c, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &legit_c)
    });
    let ctrl_extra = drain_quiet(&mut rx_c, Duration::from_millis(100));
    let combined_c: Vec<FileEvent> = ctrl_evs.into_iter().chain(ctrl_extra).collect();
    assert!(
        has_exact_path_event(&combined_c, WatchEventKind::Created, &legit_c),
        "expected Created(root/a/legit.txt), got: {combined_c:?}"
    );
    assert!(
        !has_exact_path_event(&combined_c, WatchEventKind::Rescan, &root_c),
        "normal Create(File) in recreated dir must not emit spurious Rescan(root): {combined_c:?}"
    );
    watcher_c.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_descendant_conflict_overlapping_dest_and_move_populated_ancestor_never_leak_modified() {
    use paused_child_harness::PausedWatcherChild;

    // Variant A: rename(p/a, b) -> rename(b, outside/b) -> mkdir(b) -> rename(p, outside/p) ->
    //            mkdir(p) -> mkdir(p/a) -> File::create(p/a/x.txt) -> write(outside/b/x.txt)
    // Must emit Rescan(root) and ZERO Modified(root/p/a/x.txt).
    let outer_a = tempfile::tempdir().expect("outer_a tempdir");
    let outer_a_canon = std::fs::canonicalize(outer_a.path()).expect("canon outer_a");
    let root_a = outer_a_canon.join("watched");
    let outside_a = outer_a_canon.join("outside");
    let p_a = root_a.join("p");
    let p_a_sub = p_a.join("a");
    let b_a = root_a.join("b");
    std::fs::create_dir_all(&p_a_sub).expect("create root_a/p/a");
    std::fs::create_dir(&outside_a).expect("create outside_a");
    std::fs::write(p_a_sub.join("x.txt"), b"orig p/a/x").expect("write p/a/x.txt");

    let child_a = PausedWatcherChild::spawn(&root_a, true, false, &[], 25);
    child_a.pause();
    let outside_b = outside_a.join("b");
    let outside_p = outside_a.join("p");
    let p_a_x = p_a_sub.join("x.txt");
    std::fs::rename(&p_a_sub, &b_a).expect("rename p/a -> b");
    std::fs::rename(&b_a, &outside_b).expect("rename b -> outside/b");
    std::fs::create_dir(&b_a).expect("mkdir b");
    std::fs::rename(&p_a, &outside_p).expect("rename p -> outside/p");
    std::fs::create_dir(&p_a).expect("mkdir p");
    std::fs::create_dir(&p_a_sub).expect("mkdir p/a");
    std::fs::File::create(&p_a_x).expect("File::create p/a/x.txt");
    std::fs::write(outside_b.join("x.txt"), b"external write to outside/b/x.txt")
        .expect("write outside/b/x.txt");
    child_a.resume();

    let _ = child_a.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_a)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_a = child_a.read_events();
    assert!(
        PausedWatcherChild::has_logged(&evs_a, WatchEventKind::Rescan, &root_a),
        "Variant A must emit Rescan(root), got: {evs_a:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&evs_a, WatchEventKind::Modified, &p_a_x),
        "Variant A external write to outside/b/x.txt must never leak as Modified(p/a/x.txt): {evs_a:?}"
    );
    drop(child_a);

    // Variant B: rename(p/a, b) -> rename(p, outside/p) -> mkdir(p) -> rename(d, p/a) ->
    //            write(b/x.txt) -> remove_file(b/x.txt)
    // Must emit Rescan(root) and ZERO Modified(root/p/a/x.txt).
    let outer_b = tempfile::tempdir().expect("outer_b tempdir");
    let outer_b_canon = std::fs::canonicalize(outer_b.path()).expect("canon outer_b");
    let root_b = outer_b_canon.join("watched");
    let outside_b_root = outer_b_canon.join("outside");
    let p_b = root_b.join("p");
    let p_b_sub = p_b.join("a");
    let b_b = root_b.join("b");
    let d_b = root_b.join("d");
    std::fs::create_dir_all(&p_b_sub).expect("create root_b/p/a");
    std::fs::create_dir_all(&d_b).expect("create root_b/d");
    std::fs::create_dir(&outside_b_root).expect("create outside_b");
    std::fs::write(d_b.join("x.txt"), b"untouched in d").expect("write d/x.txt");

    let child_b = PausedWatcherChild::spawn(&root_b, true, false, &[], 25);
    child_b.pause();
    let p_b_x = p_b_sub.join("x.txt");
    let b_b_x = b_b.join("x.txt");
    std::fs::rename(&p_b_sub, &b_b).expect("rename p/a -> b");
    std::fs::rename(&p_b, outside_b_root.join("p")).expect("rename p -> outside/p");
    std::fs::create_dir(&p_b).expect("mkdir p");
    std::fs::rename(&d_b, &p_b_sub).expect("rename d -> p/a");
    std::fs::write(&b_b_x, b"ephemeral write in b").expect("write b/x.txt");
    std::fs::remove_file(&b_b_x).expect("remove b/x.txt");
    child_b.resume();

    let _ = child_b.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root_b)
    });
    std::thread::sleep(Duration::from_millis(120));
    let evs_b = child_b.read_events();
    assert!(
        PausedWatcherChild::has_logged(&evs_b, WatchEventKind::Rescan, &root_b),
        "Variant B must emit Rescan(root), got: {evs_b:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&evs_b, WatchEventKind::Modified, &p_b_x),
        "Variant B ephemeral write in b/x.txt must never leak as Modified(p/a/x.txt): {evs_b:?}"
    );
    drop(child_b);

    // Control: rename(p/a, b) -> mkdir(p/a) (empty), wait for Created(p/a), then write p/a/legit.txt ->
    // delivers Created(root/p/a/legit.txt) with ZERO Rescan(root).
    let outer_c = tempfile::tempdir().expect("outer_c tempdir");
    let root_c = std::fs::canonicalize(outer_c.path()).expect("canon outer_c");
    let p_c = root_c.join("p");
    let p_c_sub = p_c.join("a");
    let b_c = root_c.join("b");
    std::fs::create_dir_all(&p_c_sub).expect("create root_c/p/a");

    let root_c_str = root_c.to_string_lossy().into_owned();
    let sys_c = make_system(vec![root_c_str.clone()], None);
    let mut watcher_c = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_c.clone(),
    )
    .expect("new watcher_c");
    let (mut rx_c, _stop_c) = watcher_c
        .watch_channel(&root_c_str, &sys_c)
        .expect("watch root_c");

    std::fs::rename(&p_c_sub, &b_c).expect("rename p/a -> b");
    std::fs::create_dir(&p_c_sub).expect("mkdir empty p/a");
    let _ = collect_events_until(&mut rx_c, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &p_c_sub)
    });
    let _ = drain_quiet(&mut rx_c, Duration::from_millis(60));

    let legit_c = p_c_sub.join("legit.txt");
    std::fs::write(&legit_c, b"legit").expect("write p/a/legit.txt");
    let ctrl_evs = collect_events_until(&mut rx_c, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &legit_c)
    });
    let ctrl_extra = drain_quiet(&mut rx_c, Duration::from_millis(100));
    let combined_c: Vec<FileEvent> = ctrl_evs.into_iter().chain(ctrl_extra).collect();
    assert!(
        has_exact_path_event(&combined_c, WatchEventKind::Created, &legit_c),
        "expected Created(root/p/a/legit.txt), got: {combined_c:?}"
    );
    assert!(
        !has_exact_path_event(&combined_c, WatchEventKind::Rescan, &root_c),
        "untouched empty recreated p/a must not emit spurious Rescan(root): {combined_c:?}"
    );
    watcher_c.close();
}

#[cfg(target_os = "linux")]
#[test]
fn paused_rename_inside_parent_then_move_and_recreate_parent_marks_descendant_conflict_ambiguous() {
    use paused_child_harness::PausedWatcherChild;

    // Sequence: `rename(p/a, p/b) -> rename(p, outside/p) -> mkdir(p) -> mkdir(p/a) ->
    //            File::create(p/a/x.txt) -> write(outside/p/b/x.txt)`
    // Must emit Rescan(root) and NEVER leak external write as Modified(root/p/a/x.txt).
    let outer = tempfile::tempdir().expect("outer tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let root = outer_canon.join("watched");
    let outside = outer_canon.join("outside");
    let p = root.join("p");
    let p_a = p.join("a");
    let p_b = p.join("b");
    std::fs::create_dir_all(&p_a).expect("create root/p/a");
    std::fs::create_dir(&outside).expect("create outside");
    std::fs::write(p_a.join("x.txt"), b"orig in p/a").expect("write p/a/x.txt");

    let child = PausedWatcherChild::spawn(&root, true, false, &[], 25);
    child.pause();
    let outside_p = outside.join("p");
    let p_a_x = p_a.join("x.txt");
    std::fs::rename(&p_a, &p_b).expect("rename p/a -> p/b");
    std::fs::rename(&p, &outside_p).expect("rename p -> outside/p");
    std::fs::create_dir(&p).expect("mkdir p");
    std::fs::create_dir(&p_a).expect("mkdir p/a");
    std::fs::File::create(&p_a_x).expect("create p/a/x.txt");
    std::fs::write(outside_p.join("b").join("x.txt"), b"external write").expect("write outside/p/b/x.txt");
    child.resume();

    let _ = child.wait_events_until(Duration::from_secs(4), |evs| {
        PausedWatcherChild::has_logged(evs, WatchEventKind::Rescan, &root)
    });
    std::thread::sleep(Duration::from_millis(120));
    let events = child.read_events();
    assert!(
        PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &root),
        "expected Rescan(root) when old_dest p/b overlaps recreated ancestor p, got: {events:?}"
    );
    assert!(
        !PausedWatcherChild::has_logged(&events, WatchEventKind::Modified, &p_a_x),
        "external write to outside/p/b/x.txt must never leak as Modified(root/p/a/x.txt): {events:?}"
    );
}

#[cfg(unix)]
#[test]
fn compensating_dir_scan_does_not_follow_in_root_symlink_replacement() {
    let outer = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(outer.path()).expect("canon root");
    let src_dir = root.join("src");
    let src_main = src_dir.join("main.rs");
    std::fs::create_dir(&src_dir).expect("create src");
    std::fs::write(&src_main, b"fn main() {}\n").expect("write src/main.rs");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(80),
            respect_gitignore: Some(false),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // Create `root/sub`, then quickly replace it with an in-root symlink `root/sub -> root/src`
    // within the debounce window so `pending_dir_scans` fires against the symlink.
    let sub = root.join("sub");
    let fabricated_main = sub.join("main.rs");
    std::fs::create_dir(&sub).expect("create root/sub");
    std::thread::sleep(Duration::from_millis(10));
    std::fs::remove_dir(&sub).expect("remove root/sub");
    std::os::unix::fs::symlink(&src_dir, &sub).expect("symlink root/sub -> root/src");

    let events = drain_quiet(&mut rx, Duration::from_millis(260));
    assert!(
        !has_exact_path_event(&events, WatchEventKind::Created, &fabricated_main),
        "compensating dir scan must never traverse symlink root/sub -> root/src to emit Created(root/sub/main.rs): {events:?}"
    );

    // Control: creating a real directory `root/real_sub` and writing `root/real_sub/new.rs` delivers Created.
    let real_sub = root.join("real_sub");
    let real_new = real_sub.join("new.rs");
    std::fs::create_dir(&real_sub).expect("create root/real_sub");
    std::fs::write(&real_new, b"pub fn ok() {}\n").expect("write root/real_sub/new.rs");
    let ctrl_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &real_new)
    });
    assert!(
        has_exact_path_event(&ctrl_events, WatchEventKind::Created, &real_new),
        "expected Created(root/real_sub/new.rs) for real directory control, got: {ctrl_events:?}"
    );

    watcher.close();
}

#[cfg(unix)]
#[test]
fn watch_filter_does_not_apply_directory_only_gitignore_rules_to_symlinks() {
    let outer = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(outer.path()).expect("canon root");
    std::fs::write(root.join(".gitignore"), "build/\ndangling/\nreal_dir/\ndeleted_dir/\n")
        .expect("write .gitignore");

    let real_dir = root.join("real_dir");
    let deleted_dir = root.join("deleted_dir");
    let build_symlink = root.join("build");
    let dangling_symlink = root.join("dangling");
    std::fs::create_dir(&real_dir).expect("create real_dir");
    std::os::unix::fs::symlink(&real_dir, &build_symlink).expect("symlink build -> real_dir");
    std::os::unix::fs::symlink(root.join("missing_target"), &dangling_symlink)
        .expect("symlink dangling -> missing_target");

    let filter = WatchFilter::new(root.clone(), true, &[], &[]).expect("build filter");
    assert!(
        filter.should_emit(&build_symlink),
        "symlink to directory must not be excluded by directory-only `build/` rule"
    );
    assert!(
        filter.should_emit(&dangling_symlink),
        "dangling symlink must not be excluded by directory-only `dangling/` rule"
    );
    assert!(
        !filter.should_emit(&real_dir),
        "real directory must still be excluded by `real_dir/` rule"
    );
    assert!(
        !filter.should_emit(&deleted_dir),
        "non-existent deleted directory path must still fall back to `deleted_dir/` rule"
    );
}

#[cfg(unix)]
#[test]
fn compensating_dir_scan_does_not_follow_intermediate_in_root_symlink() {
    let outer = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(outer.path()).expect("canon root");
    std::fs::write(root.join(".gitignore"), "src/\n").expect("write .gitignore");
    let src_sub = root.join("src").join("sub");
    std::fs::create_dir_all(&src_sub).expect("create root/src/sub");
    std::fs::write(src_sub.join("secret.rs"), b"pub const SECRET: u8 = 1;\n").expect("write secret.rs");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(80),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    // Create `root/p/sub`, then replace intermediate component `root/p` with an in-root symlink
    // `root/p -> root/src` within the debounce window so `pending_dir_scans` runs against `root/p/sub`.
    let dir_p = root.join("p");
    let dir_p_sub = dir_p.join("sub");
    let fabricated_secret = dir_p_sub.join("secret.rs");
    std::fs::create_dir_all(&dir_p_sub).expect("create root/p/sub");
    std::thread::sleep(Duration::from_millis(10));
    std::fs::remove_dir_all(&dir_p).expect("remove root/p");
    std::os::unix::fs::symlink(root.join("src"), &dir_p).expect("symlink root/p -> root/src");

    let events = drain_quiet(&mut rx, Duration::from_millis(260));
    assert!(
        !has_exact_path_event(&events, WatchEventKind::Created, &fabricated_secret),
        "compensating dir scan must never traverse intermediate symlink root/p -> root/src to emit Created(root/p/sub/secret.rs): {events:?}"
    );

    // Control: creating real nested directory `root/real_p/real_sub` and writing `ok.rs` delivers Created.
    let real_sub = root.join("real_p").join("real_sub");
    let real_ok = real_sub.join("ok.rs");
    std::fs::create_dir_all(&real_sub).expect("create root/real_p/real_sub");
    std::fs::write(&real_ok, b"pub fn ok() {}\n").expect("write root/real_p/real_sub/ok.rs");
    let ctrl_events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &real_ok)
    });
    assert!(
        has_exact_path_event(&ctrl_events, WatchEventKind::Created, &real_ok),
        "expected Created(root/real_p/real_sub/ok.rs) for real directory control, got: {ctrl_events:?}"
    );

    watcher.close();
}

#[cfg(unix)]
#[test]
fn symlink_walkers_do_not_pop_dotdot_across_non_directory_or_missing_targets() {
    let outer = tempfile::tempdir().expect("tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let allowed = outer_canon.join("allowed");
    let outside = outer_canon.join("outside");
    std::fs::create_dir(&allowed).expect("create allowed");
    std::fs::create_dir(&outside).expect("create outside");

    let outside_secret = outside.join("secret_file");
    let allowed_real = allowed.join("real.txt");
    std::fs::write(&outside_secret, b"outside secret").expect("write outside/secret_file");
    std::fs::write(&allowed_real, b"allowed real").expect("write allowed/real.txt");

    let allowed_str = allowed.to_string_lossy().into_owned();
    let sys = make_system(vec![allowed_str], None);
    let data_dir = sys.data_dir.as_deref().unwrap_or_else(|| Path::new(""));

    // 1. Symlinks trying to pop `..` across an unauthorized regular file vs missing path must BOTH
    //    return AccessDenied from `authorize_watch_path` and `false` from `is_contained_in_root`.
    let probe_file = allowed.join("probe_file");
    let probe_missing = allowed.join("probe_missing");
    std::os::unix::fs::symlink(format!("{}/../../allowed", outside_secret.display()), &probe_file)
        .expect("symlink probe_file");
    std::os::unix::fs::symlink(format!("{}/no_such_file/../../allowed", outside.display()), &probe_missing)
        .expect("symlink probe_missing");

    let err_file =
        authorize_watch_path(&probe_file.to_string_lossy(), &sys).expect_err("probe_file must be denied");
    assert_eq!(
        err_file.code(),
        codes::ACCESS_DENIED,
        "probe_file must return ERR_ACCESS_DENIED, got: {err_file:?}"
    );
    let err_missing = authorize_watch_path(&probe_missing.to_string_lossy(), &sys)
        .expect_err("probe_missing must be denied");
    assert_eq!(
        err_missing.code(),
        codes::ACCESS_DENIED,
        "probe_missing must return ERR_ACCESS_DENIED, got: {err_missing:?}"
    );
    assert!(
        !is_contained_in_root(&probe_file, &allowed, &sys.paths, data_dir, &sys.access),
        "probe_file must fail containment check"
    );
    assert!(
        !is_contained_in_root(&probe_missing, &allowed, &sys.paths, data_dir, &sys.access),
        "probe_missing must fail containment check"
    );

    // 2. Relative dangling symlink escaping via `missing/../../outside/secret` must fail closed
    //    with AccessDenied (never leaking ENOENT).
    let escape = allowed.join("escape");
    std::os::unix::fs::symlink("missing/../../outside/secret", &escape).expect("symlink escape");
    let err_escape =
        authorize_watch_path(&escape.to_string_lossy(), &sys).expect_err("escape must be denied");
    assert_eq!(
        err_escape.code(),
        codes::ACCESS_DENIED,
        "escape must return ERR_ACCESS_DENIED, got: {err_escape:?}"
    );
    assert!(
        !is_contained_in_root(&escape, &allowed, &sys.paths, data_dir, &sys.access),
        "escape must fail containment check"
    );

    // 3. Adjacent valid controls:
    //    (a) In-root symlink to regular file succeeds single-file watch authorization and is contained.
    let link_real = allowed.join("link");
    std::os::unix::fs::symlink(&allowed_real, &link_real).expect("symlink link -> real.txt");
    let target = authorize_watch_path(&link_real.to_string_lossy(), &sys)
        .expect("in-root symlink to regular file must authorize");
    assert_eq!(target.canonical_path, allowed_real);
    assert!(is_contained_in_root(&link_real, &allowed, &sys.paths, data_dir, &sys.access));

    //    (b) In-root symlink traversing through an authorized regular file returns ENOTDIR (not AccessDenied).
    let file_child = allowed.join("file_child");
    std::os::unix::fs::symlink(format!("{}/child", allowed_real.display()), &file_child)
        .expect("symlink file_child -> real.txt/child");
    let err_file_child =
        authorize_watch_path(&file_child.to_string_lossy(), &sys).expect_err("file_child must fail");
    assert_eq!(
        err_file_child.code(),
        "ENOTDIR",
        "authorized parent with non-dir intermediate must return ENOTDIR, got: {err_file_child:?}"
    );
    assert!(
        !is_contained_in_root(&file_child, &allowed, &sys.paths, data_dir, &sys.access),
        "non-dir intermediate symlink must fail containment check"
    );

    //    (c) In-root dangling symlinks (including `./` segments) return ENOENT and are contained.
    let dangling = allowed.join("dangling");
    let dangling_dot = allowed.join("dangling_dot");
    std::os::unix::fs::symlink(allowed.join("missing.txt"), &dangling).expect("symlink dangling");
    std::os::unix::fs::symlink(format!("{}/missing/./child", allowed.display()), &dangling_dot)
        .expect("symlink dangling_dot");

    let err_dangling =
        authorize_watch_path(&dangling.to_string_lossy(), &sys).expect_err("dangling must return ENOENT");
    assert_eq!(err_dangling.code(), "ENOENT", "got: {err_dangling:?}");
    assert!(is_contained_in_root(&dangling, &allowed, &sys.paths, data_dir, &sys.access));

    let err_dangling_dot = authorize_watch_path(&dangling_dot.to_string_lossy(), &sys)
        .expect_err("dangling_dot must return ENOENT");
    assert_eq!(err_dangling_dot.code(), "ENOENT", "got: {err_dangling_dot:?}");
    assert!(is_contained_in_root(&dangling_dot, &allowed, &sys.paths, data_dir, &sys.access));
}

#[cfg(unix)]
#[test]
fn symlink_walkers_enforce_os_traversal_permission_before_popping_dotdot() {
    use std::os::unix::fs::PermissionsExt;

    struct RestorePerms(std::path::PathBuf);
    impl Drop for RestorePerms {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let outer = tempfile::tempdir().expect("tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let allowed = outer_canon.join("allowed");
    let outside = outer_canon.join("outside");
    let outside_locked = outside.join("locked_dir");
    let allowed_locked = allowed.join("in_locked");
    let allowed_sub = allowed.join("sub");
    std::fs::create_dir_all(&outside_locked).expect("create outside/locked_dir");
    std::fs::create_dir_all(&allowed_locked).expect("create allowed/in_locked");
    std::fs::create_dir_all(&allowed_sub).expect("create allowed/sub");

    let allowed_real = allowed.join("real.txt");
    std::fs::write(&allowed_real, b"real").expect("write allowed/real.txt");

    std::fs::set_permissions(&outside_locked, std::fs::Permissions::from_mode(0o000))
        .expect("chmod 000 outside/locked_dir");
    let _restore_outside = RestorePerms(outside_locked.clone());
    std::fs::set_permissions(&allowed_locked, std::fs::Permissions::from_mode(0o000))
        .expect("chmod 000 allowed/in_locked");
    let _restore_allowed = RestorePerms(allowed_locked.clone());

    // Skip cleanly when running as root / with CAP_DAC_OVERRIDE where 0o000 remains searchable.
    if std::fs::symlink_metadata(outside_locked.join("..")).is_ok() {
        return;
    }

    let allowed_str = allowed.to_string_lossy().into_owned();
    let sys = make_system(vec![allowed_str], None);
    let data_dir = sys.data_dir.as_deref().unwrap_or_else(|| Path::new(""));

    // 1. Unauthorized unsearchable directory `..` probes must both return AccessDenied & `false`.
    let probe_locked = allowed.join("probe_locked");
    let probe_locked_missing = allowed.join("probe_locked_missing");
    std::os::unix::fs::symlink(format!("{}/../../allowed", outside_locked.display()), &probe_locked)
        .expect("symlink probe_locked");
    std::os::unix::fs::symlink(
        format!("{}/../../allowed/no_such", outside_locked.display()),
        &probe_locked_missing,
    )
    .expect("symlink probe_locked_missing");

    let err_locked =
        authorize_watch_path(&probe_locked.to_string_lossy(), &sys).expect_err("probe_locked must be denied");
    assert_eq!(
        err_locked.code(),
        codes::ACCESS_DENIED,
        "probe_locked must return ERR_ACCESS_DENIED, got: {err_locked:?}"
    );
    let err_locked_missing = authorize_watch_path(&probe_locked_missing.to_string_lossy(), &sys)
        .expect_err("probe_locked_missing must be denied");
    assert_eq!(
        err_locked_missing.code(),
        codes::ACCESS_DENIED,
        "probe_locked_missing must return ERR_ACCESS_DENIED, got: {err_locked_missing:?}"
    );
    assert!(
        !is_contained_in_root(&probe_locked, &allowed, &sys.paths, data_dir, &sys.access),
        "probe_locked must fail containment check"
    );
    assert!(
        !is_contained_in_root(&probe_locked_missing, &allowed, &sys.paths, data_dir, &sys.access),
        "probe_locked_missing must fail containment check"
    );

    // 2. Authorized unsearchable directory `..` must return EACCES (not EINVAL) and `false`.
    let via_in_locked = allowed.join("via_in_locked");
    std::os::unix::fs::symlink("in_locked/../real.txt", &via_in_locked).expect("symlink via_in_locked");
    let err_in_locked = authorize_watch_path(&via_in_locked.to_string_lossy(), &sys)
        .expect_err("via_in_locked must fail with EACCES");
    assert_eq!(
        err_in_locked.code(),
        "EACCES",
        "authorized unsearchable dir `..` must return EACCES, got: {err_in_locked:?}"
    );
    assert!(
        !is_contained_in_root(&via_in_locked, &allowed, &sys.paths, data_dir, &sys.access),
        "via_in_locked must fail containment check"
    );

    // 3. Controls through searchable `allowed/sub`: existing target authorizes and missing returns ENOENT.
    let via_sub = allowed.join("via_sub");
    let via_sub_missing = allowed.join("via_sub_missing");
    std::os::unix::fs::symlink("sub/../real.txt", &via_sub).expect("symlink via_sub");
    std::os::unix::fs::symlink("sub/../missing.txt", &via_sub_missing).expect("symlink via_sub_missing");

    let target = authorize_watch_path(&via_sub.to_string_lossy(), &sys)
        .expect("via_sub to allowed/real.txt must authorize");
    assert_eq!(target.canonical_path, allowed_real);
    assert!(is_contained_in_root(&via_sub, &allowed, &sys.paths, data_dir, &sys.access));

    let err_sub_missing = authorize_watch_path(&via_sub_missing.to_string_lossy(), &sys)
        .expect_err("via_sub_missing must return ENOENT");
    assert_eq!(
        err_sub_missing.code(),
        "ENOENT",
        "via_sub_missing must return ENOENT, got: {err_sub_missing:?}"
    );
    assert!(is_contained_in_root(
        &via_sub_missing,
        &allowed,
        &sys.paths,
        data_dir,
        &sys.access
    ));
}

#[test]
fn relative_dangling_symlink_with_parent_segment_stays_contained_and_returns_enoent() {
    let outer = tempfile::tempdir().expect("tempdir");
    let allowed = std::fs::canonicalize(outer.path()).expect("canon allowed");
    let sub = allowed.join("sub");
    std::fs::create_dir(&sub).expect("create allowed/sub");
    let link = sub.join("link");

    #[cfg(unix)]
    std::os::unix::fs::symlink("../missing.txt", &link).expect("create relative dangling symlink");

    #[cfg(windows)]
    if let Err(err) = std::os::windows::fs::symlink_file(r"..\missing.txt", &link) {
        if err.kind() == std::io::ErrorKind::PermissionDenied {
            return;
        }
        panic!("create relative dangling symlink on Windows: {err}");
    }

    let allowed_str = allowed.to_string_lossy().into_owned();
    let sys = make_system(vec![allowed_str], None);
    let data_dir = sys.data_dir.as_deref().unwrap_or_else(|| Path::new(""));

    assert!(
        is_contained_in_root(&link, &allowed, &sys.paths, data_dir, &sys.access),
        "in-root relative dangling symlink `allowed/sub/link -> ../missing.txt` must be contained"
    );
    let err = authorize_watch_path(&link.to_string_lossy(), &sys)
        .expect_err("relative dangling symlink must fail with ENOENT");
    assert_eq!(
        err.code(),
        "ENOENT",
        "in-root relative dangling symlink must return ENOENT, got: {err:?}"
    );
}

#[cfg(unix)]
#[test]
fn unix_trailing_slash_and_dot_dir_probes_classify_eacces_enotdir_and_containment() {
    use std::os::unix::fs::PermissionsExt;

    struct RestorePerms(std::path::PathBuf);
    impl Drop for RestorePerms {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let outer = tempfile::tempdir().expect("tempdir");
    let outer_canon = std::fs::canonicalize(outer.path()).expect("canon outer");
    let allowed = outer_canon.join("allowed");
    let outside = outer_canon.join("outside");
    let outside_locked = outside.join("locked_dir");
    let outside_secret = outside.join("secret_file");
    let allowed_locked = allowed.join("in_locked");
    let allowed_real_dir = allowed.join("real_dir");
    let allowed_real_file = allowed.join("real.txt");
    std::fs::create_dir_all(&outside_locked).expect("create outside/locked_dir");
    std::fs::create_dir_all(&allowed_locked).expect("create allowed/in_locked");
    std::fs::create_dir_all(&allowed_real_dir).expect("create allowed/real_dir");
    std::fs::write(&outside_secret, b"outside").expect("write outside/secret_file");
    std::fs::write(&allowed_real_file, b"real").expect("write allowed/real.txt");

    std::fs::set_permissions(&outside_locked, std::fs::Permissions::from_mode(0o000))
        .expect("chmod 000 outside/locked_dir");
    let _restore_outside = RestorePerms(outside_locked.clone());
    std::fs::set_permissions(&allowed_locked, std::fs::Permissions::from_mode(0o000))
        .expect("chmod 000 allowed/in_locked");
    let _restore_allowed = RestorePerms(allowed_locked.clone());

    let enforce_dac = std::fs::symlink_metadata(allowed_locked.join(".")).is_err();

    let allowed_str = allowed.to_string_lossy().into_owned();
    let sys = make_system(vec![allowed_str], None);
    let data_dir = sys.data_dir.as_deref().unwrap_or_else(|| Path::new(""));

    // 1. Authorized unsearchable dir with trailing `/.` and symlink to `in_locked/.` -> EACCES + false.
    if enforce_dac {
        let locked_dot = allowed_locked.join(".");
        let err_locked_dot = authorize_watch_path(&locked_dot.to_string_lossy(), &sys)
            .expect_err("allowed/in_locked/. must fail with EACCES");
        assert_eq!(
            err_locked_dot.code(),
            "EACCES",
            "allowed/in_locked/. must return EACCES, got: {err_locked_dot:?}"
        );
        assert!(
            !is_contained_in_root(&locked_dot, &allowed, &sys.paths, data_dir, &sys.access),
            "allowed/in_locked/. must fail containment"
        );

        let link_locked_dot = allowed.join("link_locked_dot");
        std::os::unix::fs::symlink("in_locked/.", &link_locked_dot).expect("symlink link_locked_dot");
        let err_link_locked_dot = authorize_watch_path(&link_locked_dot.to_string_lossy(), &sys)
            .expect_err("link_locked_dot must fail with EACCES");
        assert_eq!(
            err_link_locked_dot.code(),
            "EACCES",
            "link_locked_dot must return EACCES, got: {err_link_locked_dot:?}"
        );
        assert!(
            !is_contained_in_root(&link_locked_dot, &allowed, &sys.paths, data_dir, &sys.access),
            "link_locked_dot must fail containment"
        );

        // Unauthorized `outside/locked_dir/.` via symlink -> ERR_ACCESS_DENIED + false.
        let ext_locked_dot = allowed.join("ext_locked_dot");
        std::os::unix::fs::symlink(format!("{}/.", outside_locked.display()), &ext_locked_dot)
            .expect("symlink ext_locked_dot");
        let err_ext_locked = authorize_watch_path(&ext_locked_dot.to_string_lossy(), &sys)
            .expect_err("ext_locked_dot must be denied");
        assert_eq!(
            err_ext_locked.code(),
            codes::ACCESS_DENIED,
            "ext_locked_dot must return ERR_ACCESS_DENIED, got: {err_ext_locked:?}"
        );
        assert!(
            !is_contained_in_root(&ext_locked_dot, &allowed, &sys.paths, data_dir, &sys.access),
            "ext_locked_dot must fail containment"
        );
    }

    // 2. Authorized regular file with trailing `/` or `/.` and symlinks -> ENOTDIR + false.
    let file_slash_path = std::path::PathBuf::from(format!("{}/", allowed_real_file.display()));
    let file_dot_path = std::path::PathBuf::from(format!("{}/.", allowed_real_file.display()));
    let sym_file_dot = allowed.join("file_dot");
    let sym_file_slash = allowed.join("file_slash");
    std::os::unix::fs::symlink("real.txt/.", &sym_file_dot).expect("symlink file_dot");
    std::os::unix::fs::symlink("real.txt/", &sym_file_slash).expect("symlink file_slash");

    for p in [&file_slash_path, &file_dot_path, &sym_file_dot, &sym_file_slash] {
        let err = authorize_watch_path(&p.to_string_lossy(), &sys)
            .expect_err("trailing dir probe on regular file must fail");
        assert_eq!(
            err.code(),
            "ENOTDIR",
            "path `{}` must return ENOTDIR, got: {err:?}",
            p.display()
        );
        assert!(
            !is_contained_in_root(p, &allowed, &sys.paths, data_dir, &sys.access),
            "path `{}` must fail containment",
            p.display()
        );
    }

    // 3. Unauthorized `outside/secret_file/.` via symlink -> ERR_ACCESS_DENIED + false.
    let ext_file_dot = allowed.join("ext_file_dot");
    std::os::unix::fs::symlink(format!("{}/.", outside_secret.display()), &ext_file_dot)
        .expect("symlink ext_file_dot");
    let err_ext_file =
        authorize_watch_path(&ext_file_dot.to_string_lossy(), &sys).expect_err("ext_file_dot must be denied");
    assert_eq!(
        err_ext_file.code(),
        codes::ACCESS_DENIED,
        "ext_file_dot must return ERR_ACCESS_DENIED, got: {err_ext_file:?}"
    );
    assert!(
        !is_contained_in_root(&ext_file_dot, &allowed, &sys.paths, data_dir, &sys.access),
        "ext_file_dot must fail containment"
    );

    // 4. In-root dangling symlinks with trailing `/.` and `/` -> ENOENT + true.
    let dangling_dot = allowed.join("dangling_trailing_dot");
    let dangling_slash = allowed.join("dangling_trailing_slash");
    std::os::unix::fs::symlink("missing/.", &dangling_dot).expect("symlink dangling_dot");
    std::os::unix::fs::symlink("missing/", &dangling_slash).expect("symlink dangling_slash");
    for p in [&dangling_dot, &dangling_slash] {
        let err = authorize_watch_path(&p.to_string_lossy(), &sys)
            .expect_err("in-root dangling dir probe must return ENOENT");
        assert_eq!(err.code(), "ENOENT", "path `{}` must return ENOENT, got: {err:?}", p.display());
        assert!(
            is_contained_in_root(p, &allowed, &sys.paths, data_dir, &sys.access),
            "path `{}` must remain contained",
            p.display()
        );
    }

    // 5. Controls: real authorized directory with trailing `/` and `/.` -> Ok + true.
    let dir_slash = std::path::PathBuf::from(format!("{}/", allowed_real_dir.display()));
    let dir_dot = std::path::PathBuf::from(format!("{}/.", allowed_real_dir.display()));
    for p in [&dir_slash, &dir_dot] {
        let target = authorize_watch_path(&p.to_string_lossy(), &sys)
            .expect("real authorized directory with trailing slash/dot must authorize");
        assert_eq!(target.canonical_path, allowed_real_dir);
        assert!(
            is_contained_in_root(p, &allowed, &sys.paths, data_dir, &sys.access),
            "real authorized directory `{}` must be contained",
            p.display()
        );
    }

    // 6. Escaping dangling symlinks with trailing `/`, `/.`, `/./`, `/./.` must ALL return
    //    `false` from `is_contained_in_root` AND `ERR_ACCESS_DENIED` from `authorize_watch_path`.
    let escape_dangling = allowed.join("escape_dangling");
    let probe_missing = allowed.join("probe_missing_trailing");
    let rel_escape = allowed.join("rel_escape_trailing");
    std::os::unix::fs::symlink(outside.join("missing"), &escape_dangling).expect("symlink escape_dangling");
    std::os::unix::fs::symlink(format!("{}/no_such/../../allowed", outside.display()), &probe_missing)
        .expect("symlink probe_missing");
    std::os::unix::fs::symlink("missing/../../outside/secret", &rel_escape).expect("symlink rel_escape");

    for base in [&escape_dangling, &probe_missing, &rel_escape] {
        for suffix in ["/", "/.", "/./", "/./."] {
            let candidate = std::path::PathBuf::from(format!("{}{}", base.display(), suffix));
            assert!(
                !is_contained_in_root(&candidate, &allowed, &sys.paths, data_dir, &sys.access),
                "escaping dangling symlink `{}` must fail containment",
                candidate.display()
            );
            let err = authorize_watch_path(&candidate.to_string_lossy(), &sys)
                .expect_err("escaping dangling symlink with trailing slash/dot must be denied");
            assert_eq!(
                err.code(),
                codes::ACCESS_DENIED,
                "escaping dangling symlink `{}` must return ERR_ACCESS_DENIED, got: {err:?}",
                candidate.display()
            );
        }
    }

    // 7. Adjacent valid controls with trailing `/` and `/.`:
    //    in-root dangling symlink -> `true` + `ENOENT`; deleted non-symlink dir -> `true`.
    let in_dangling = allowed.join("in_dangling_trailing");
    std::os::unix::fs::symlink(allowed.join("missing"), &in_dangling).expect("symlink in_dangling");
    for suffix in ["/", "/."] {
        let candidate = std::path::PathBuf::from(format!("{}{}", in_dangling.display(), suffix));
        assert!(
            is_contained_in_root(&candidate, &allowed, &sys.paths, data_dir, &sys.access),
            "in-root dangling symlink `{}` must stay contained",
            candidate.display()
        );
        let err = authorize_watch_path(&candidate.to_string_lossy(), &sys)
            .expect_err("in-root dangling symlink with trailing slash/dot must fail with ENOENT");
        assert_eq!(
            err.code(),
            "ENOENT",
            "in-root dangling symlink `{}` must return ENOENT, got: {err:?}",
            candidate.display()
        );
    }

    let deleted_dir_slash = std::path::PathBuf::from(format!("{}/deleted_dir/", allowed.display()));
    assert!(
        is_contained_in_root(&deleted_dir_slash, &allowed, &sys.paths, data_dir, &sys.access),
        "deleted non-symlink dir with trailing `/` must stay contained"
    );
}

#[cfg(windows)]
#[test]
fn windows_ntfs_junction_respects_directory_only_gitignore_rules() {
    use std::process::Command;

    fn create_junction(link: &Path, target: &Path) {
        let status = Command::new("cmd")
            .args(["/C", "mklink", "/J"])
            .arg(link)
            .arg(target)
            .status()
            .expect("spawn cmd /C mklink /J");
        assert!(status.success(), "mklink /J failed with {status:?}");
    }

    // 1. Directory-only exclude (`build/\n`):
    //    NTFS junction `root\build -> root\target_dir` must be emitted on Create & Remove,
    //    while real directory `root\build` is excluded.
    let outer_a = tempfile::tempdir().expect("tempdir a");
    let root_a = std::fs::canonicalize(outer_a.path()).expect("canon root_a");
    let target_a = root_a.join("target_dir");
    let build_a = root_a.join("build");
    std::fs::create_dir(&target_a).expect("create target_dir a");
    std::fs::write(root_a.join(".gitignore"), "build/\n").expect("write .gitignore a");

    let root_a_str = root_a.to_string_lossy().into_owned();
    let sys_a = make_system(vec![root_a_str.clone()], None);
    let mut watcher_a = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(30),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_a.clone(),
    )
    .expect("new watcher_a");
    let (mut rx_a, _stop_a) = watcher_a
        .watch_channel(&root_a_str, &sys_a)
        .expect("watch root_a");

    create_junction(&build_a, &target_a);
    let created_j = collect_events_until(&mut rx_a, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &build_a)
    });
    assert!(
        has_exact_path_event(&created_j, WatchEventKind::Created, &build_a),
        "NTFS junction `build` must emit Created under `build/` rule, got: {created_j:?}"
    );

    std::fs::remove_dir(&build_a).expect("remove junction build_a");
    let removed_j = collect_events_until(&mut rx_a, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Removed, &build_a)
    });
    assert!(
        has_exact_path_event(&removed_j, WatchEventKind::Removed, &build_a),
        "removing NTFS junction `build` must emit Removed under `build/` rule, got: {removed_j:?}"
    );

    // Control: real directory `root\build` must stay ignored under `build/\n`.
    std::fs::create_dir(&build_a).expect("create real dir build_a");
    let sentinel_a = root_a.join("sentinel_a.txt");
    std::fs::write(&sentinel_a, b"ok").expect("write sentinel_a");
    let ctrl_a = collect_events_until(&mut rx_a, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &sentinel_a)
    });
    let extra_a = drain_quiet(&mut rx_a, Duration::from_millis(120));
    let combined_a: Vec<FileEvent> = ctrl_a.into_iter().chain(extra_a).collect();
    assert!(has_exact_path_event(&combined_a, WatchEventKind::Created, &sentinel_a));
    assert!(
        !has_exact_path_event(&combined_a, WatchEventKind::Created, &build_a),
        "real dir `build/` must stay excluded under `build/` rule, got: {combined_a:?}"
    );
    watcher_a.close();

    // 2. Directory-only whitelist (`/build\n!/build/\n`):
    //    NTFS junction `root\build -> root\target_dir` must be suppressed on Create & Remove,
    //    while real directory `root\build` IS emitted.
    let outer_b = tempfile::tempdir().expect("tempdir b");
    let root_b = std::fs::canonicalize(outer_b.path()).expect("canon root_b");
    let target_b = root_b.join("target_dir");
    let build_b = root_b.join("build");
    std::fs::create_dir(&target_b).expect("create target_dir b");
    std::fs::write(root_b.join(".gitignore"), "/build\n!/build/\n").expect("write .gitignore b");

    let root_b_str = root_b.to_string_lossy().into_owned();
    let sys_b = make_system(vec![root_b_str.clone()], None);
    let mut watcher_b = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(30),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_b.clone(),
    )
    .expect("new watcher_b");
    let (mut rx_b, _stop_b) = watcher_b
        .watch_channel(&root_b_str, &sys_b)
        .expect("watch root_b");

    create_junction(&build_b, &target_b);
    std::fs::remove_dir(&build_b).expect("remove junction build_b");
    let sentinel_b = root_b.join("sentinel_b.txt");
    std::fs::write(&sentinel_b, b"ok").expect("write sentinel_b");
    let evs_b = collect_events_until(&mut rx_b, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &sentinel_b)
    });
    let extra_b = drain_quiet(&mut rx_b, Duration::from_millis(120));
    let combined_b: Vec<FileEvent> = evs_b.into_iter().chain(extra_b).collect();
    assert!(has_exact_path_event(&combined_b, WatchEventKind::Created, &sentinel_b));
    let build_b_str = build_b.to_string_lossy();
    assert!(
        !combined_b
            .iter()
            .any(|ev| ev.paths.iter().any(|p| p == build_b_str.as_ref())),
        "NTFS junction `build` must be excluded under `/build\\n!/build/\\n`, got: {combined_b:?}"
    );

    // Control: real directory `root\build` IS emitted under `/build\n!/build/\n`.
    std::fs::create_dir(&build_b).expect("create real dir build_b");
    let dir_b_evs = collect_events_until(&mut rx_b, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &build_b)
    });
    assert!(
        has_exact_path_event(&dir_b_evs, WatchEventKind::Created, &build_b),
        "real dir `build/` must be emitted under `/build\\n!/build/\\n`, got: {dir_b_evs:?}"
    );
    watcher_b.close();
}

#[cfg(windows)]
#[test]
fn windows_dir_replaced_by_plain_file_never_emits_spurious_removed_without_rescan() {
    let outer = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(outer.path()).expect("canon root");
    let build = root.join("build");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("write .gitignore");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(30),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    std::fs::create_dir(&build).expect("create dir build");
    std::fs::remove_dir(&build).expect("remove dir build");
    std::fs::write(&build, b"plain replacement").expect("write plain build");
    let sentinel = root.join("sentinel.txt");
    std::fs::write(&sentinel, b"ok").expect("write sentinel");

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &sentinel)
    });
    let extra = drain_quiet(&mut rx, Duration::from_millis(120));
    let combined: Vec<FileEvent> = events.into_iter().chain(extra).collect();
    assert!(has_exact_path_event(&combined, WatchEventKind::Created, &sentinel));

    let emitted_removed_build = has_exact_path_event(&combined, WatchEventKind::Removed, &build);
    let emitted_rescan = has_exact_path_event(&combined, WatchEventKind::Rescan, &root);
    assert!(
        !emitted_removed_build || emitted_rescan,
        "dir `build/` replaced by plain file must never emit Removed(build) without Rescan(root): {combined:?}"
    );
    watcher.close();
}

#[cfg(windows)]
#[test]
fn windows_rapid_dir_and_junction_rename_replacement_never_leaks_ignored_renamed_without_rescan() {
    use std::process::Command;

    fn create_junction(link: &Path, target: &Path) {
        let status = Command::new("cmd")
            .args(["/C", "mklink", "/J"])
            .arg(link)
            .arg(target)
            .status()
            .expect("spawn cmd /C mklink /J");
        assert!(status.success(), "mklink /J failed with {status:?}");
    }

    // 1. Under `build/\n`: `create_dir(build) -> rename(build, build_old) -> mklink /J build target_dir`
    //    must never emit `Renamed(build)` for the ignored directory without `Rescan(root)`.
    let outer_a = tempfile::tempdir().expect("tempdir a");
    let root_a = std::fs::canonicalize(outer_a.path()).expect("canon root_a");
    let target_a = root_a.join("target_dir");
    let build_a = root_a.join("build");
    let build_old_a = root_a.join("build_old");
    std::fs::create_dir(&target_a).expect("create target_dir a");
    std::fs::write(root_a.join(".gitignore"), "build/\n").expect("write .gitignore a");

    let root_a_str = root_a.to_string_lossy().into_owned();
    let sys_a = make_system(vec![root_a_str.clone()], None);
    let mut watcher_a = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(30),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_a.clone(),
    )
    .expect("new watcher_a");
    let (mut rx_a, _stop_a) = watcher_a
        .watch_channel(&root_a_str, &sys_a)
        .expect("watch root_a");

    std::fs::create_dir(&build_a).expect("mkdir build_a");
    std::fs::rename(&build_a, &build_old_a).expect("rename build_a -> build_old_a");
    create_junction(&build_a, &target_a);
    let sentinel_a = root_a.join("sentinel_a.txt");
    std::fs::write(&sentinel_a, b"ok").expect("write sentinel_a");

    let evs_a = collect_events_until(&mut rx_a, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &sentinel_a)
    });
    let extra_a = drain_quiet(&mut rx_a, Duration::from_millis(120));
    let combined_a: Vec<FileEvent> = evs_a.into_iter().chain(extra_a).collect();
    assert!(has_exact_path_event(&combined_a, WatchEventKind::Created, &sentinel_a));
    let build_a_str = build_a.to_string_lossy();
    let leaked_renamed_a = combined_a
        .iter()
        .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == build_a_str.as_ref()));
    assert!(
        !leaked_renamed_a || has_exact_path_event(&combined_a, WatchEventKind::Rescan, &root_a),
        "ignored dir `build/` renamed and replaced by junction must not leak Renamed(build) without Rescan: {combined_a:?}"
    );
    watcher_a.close();

    // 2. Under `/build\n!/build/\n`: `mklink /J build target_dir -> rename(build, build_old) -> create_dir(build)`
    //    must never leak `Renamed(build)` for the ignored junction without `Rescan(root)`.
    let outer_b = tempfile::tempdir().expect("tempdir b");
    let root_b = std::fs::canonicalize(outer_b.path()).expect("canon root_b");
    let target_b = root_b.join("target_dir");
    let build_b = root_b.join("build");
    let build_old_b = root_b.join("build_old");
    std::fs::create_dir(&target_b).expect("create target_dir b");
    std::fs::write(root_b.join(".gitignore"), "/build\n!/build/\n").expect("write .gitignore b");

    let root_b_str = root_b.to_string_lossy().into_owned();
    let sys_b = make_system(vec![root_b_str.clone()], None);
    let mut watcher_b = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(30),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys_b.clone(),
    )
    .expect("new watcher_b");
    let (mut rx_b, _stop_b) = watcher_b
        .watch_channel(&root_b_str, &sys_b)
        .expect("watch root_b");

    create_junction(&build_b, &target_b);
    std::fs::rename(&build_b, &build_old_b).expect("rename junction build_b -> build_old_b");
    std::fs::create_dir(&build_b).expect("mkdir build_b");
    let sentinel_b = root_b.join("sentinel_b.txt");
    std::fs::write(&sentinel_b, b"ok").expect("write sentinel_b");

    let evs_b = collect_events_until(&mut rx_b, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &sentinel_b)
    });
    let extra_b = drain_quiet(&mut rx_b, Duration::from_millis(120));
    let combined_b: Vec<FileEvent> = evs_b.into_iter().chain(extra_b).collect();
    assert!(has_exact_path_event(&combined_b, WatchEventKind::Created, &sentinel_b));
    let build_b_str = build_b.to_string_lossy();
    let leaked_renamed_b = combined_b
        .iter()
        .any(|ev| ev.kind == WatchEventKind::Renamed && ev.paths.iter().any(|p| p == build_b_str.as_ref()));
    assert!(
        !leaked_renamed_b || has_exact_path_event(&combined_b, WatchEventKind::Rescan, &root_b),
        "ignored junction `build` renamed and replaced by dir must not leak Renamed(build) without Rescan: {combined_b:?}"
    );
    watcher_b.close();
}

#[cfg(unix)]
#[test]
fn single_file_watch_idle_parent_replacement_emits_rescan_and_closes_channel() {
    // 1. `rename(parent, parent_moved) + mkdir(parent) + write(parent/target.txt)` -> Rescan, zero Removed.
    {
        let outer = tempfile::tempdir().expect("tempdir r67_e2e_1");
        let root = std::fs::canonicalize(outer.path()).expect("canon root");
        let parent = root.join("parent");
        let parent_moved = root.join("parent_moved");
        let target = parent.join("target.txt");
        std::fs::create_dir(&parent).expect("mkdir parent");
        std::fs::write(&target, b"original").expect("write target.txt");

        let root_str = root.to_string_lossy().into_owned();
        let target_str = target.to_string_lossy().into_owned();
        let sys = make_system(vec![root_str], None);
        let mut watcher = FileWatcher::new(
            Some(WatchOptions {
                recursive: Some(false),
                debounce_ms: Some(25),
                respect_gitignore: Some(false),
                ignore_patterns: None,
                include_patterns: None,
            }),
            sys.clone(),
        )
        .expect("new FileWatcher");
        let (mut rx, _stop) = watcher
            .watch_channel(&target_str, &sys)
            .expect("watch target.txt");

        std::fs::rename(&parent, &parent_moved).expect("rename parent -> parent_moved");
        std::fs::create_dir(&parent).expect("recreate parent");
        std::fs::write(&target, b"recreated").expect("write recreated target.txt");

        let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
            has_exact_path_event(evs, WatchEventKind::Rescan, &target)
                || has_exact_path_event(evs, WatchEventKind::Removed, &target)
        });
        assert!(
            has_exact_path_event(&events, WatchEventKind::Rescan, &target),
            "replaced parent directory must emit Rescan: {events:?}"
        );
        assert!(
            !has_exact_path_event(&events, WatchEventKind::Removed, &target),
            "replaced parent directory must emit zero Removed: {events:?}"
        );
        watcher.close();
    }

    // 2. Unix hard-link back into recreated parent: `rename(parent, parent_moved) + mkdir(parent) +
    //    hard_link(parent_moved/target.txt, parent/target.txt)` -> Rescan and channel closes.
    #[cfg(unix)]
    {
        let outer = tempfile::tempdir().expect("tempdir r67_e2e_2");
        let root = std::fs::canonicalize(outer.path()).expect("canon root");
        let parent = root.join("parent");
        let parent_moved = root.join("parent_moved");
        let target = parent.join("target.txt");
        let moved_target = parent_moved.join("target.txt");
        std::fs::create_dir(&parent).expect("mkdir parent");
        std::fs::write(&target, b"original").expect("write target.txt");

        let root_str = root.to_string_lossy().into_owned();
        let target_str = target.to_string_lossy().into_owned();
        let sys = make_system(vec![root_str], None);
        let mut watcher = FileWatcher::new(
            Some(WatchOptions {
                recursive: Some(false),
                debounce_ms: Some(25),
                respect_gitignore: Some(false),
                ignore_patterns: None,
                include_patterns: None,
            }),
            sys.clone(),
        )
        .expect("new FileWatcher");
        let (mut rx, _stop) = watcher
            .watch_channel(&target_str, &sys)
            .expect("watch target.txt");

        std::fs::rename(&parent, &parent_moved).expect("rename parent -> parent_moved");
        std::fs::create_dir(&parent).expect("recreate parent");
        std::fs::hard_link(&moved_target, &target).expect("hard_link back into recreated parent");

        let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
            has_exact_path_event(evs, WatchEventKind::Rescan, &target)
        });
        assert!(
            has_exact_path_event(&events, WatchEventKind::Rescan, &target),
            "hard-link back into replaced parent must emit Rescan: {events:?}"
        );
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("tokio runtime");
        let closed = rt.block_on(async {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                if rem.is_zero() {
                    break false;
                }
                match tokio::time::timeout(rem, rx.recv()).await {
                    Ok(None) => break true,
                    Ok(Some(_)) => continue,
                    Err(_) => break false,
                }
            }
        });
        assert!(closed, "channel must close after replaced-parent Rescan");
        watcher.close();
    }

    // 3. Control: without moving `parent`, `rename(other, target.txt)` still emits `Removed` with zero `Rescan`.
    {
        let outer = tempfile::tempdir().expect("tempdir r67_e2e_3");
        let root = std::fs::canonicalize(outer.path()).expect("canon root");
        let parent = root.join("parent");
        let target = parent.join("target.txt");
        let other = parent.join("other.txt");
        std::fs::create_dir(&parent).expect("mkdir parent");
        std::fs::write(&target, b"original").expect("write target.txt");
        std::fs::write(&other, b"replacement").expect("write other.txt");

        let root_str = root.to_string_lossy().into_owned();
        let target_str = target.to_string_lossy().into_owned();
        let sys = make_system(vec![root_str], None);
        let mut watcher = FileWatcher::new(
            Some(WatchOptions {
                recursive: Some(false),
                debounce_ms: Some(25),
                respect_gitignore: Some(false),
                ignore_patterns: None,
                include_patterns: None,
            }),
            sys.clone(),
        )
        .expect("new FileWatcher");
        let (mut rx, _stop) = watcher
            .watch_channel(&target_str, &sys)
            .expect("watch target.txt");

        std::fs::rename(&other, &target).expect("rename other -> target.txt");
        let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
            has_exact_path_event(evs, WatchEventKind::Removed, &target)
                || has_exact_path_event(evs, WatchEventKind::Rescan, &target)
        });
        #[cfg(not(target_os = "macos"))]
        {
            assert!(
                has_exact_path_event(&events, WatchEventKind::Removed, &target),
                "in-place file replacement with intact parent must emit Removed: {events:?}"
            );
            assert!(
                !has_exact_path_event(&events, WatchEventKind::Rescan, &target),
                "in-place file replacement with intact parent must emit zero Rescan: {events:?}"
            );
        }
        #[cfg(target_os = "macos")]
        assert!(
            has_exact_path_event(&events, WatchEventKind::Removed, &target)
                || has_exact_path_event(&events, WatchEventKind::Rescan, &target),
            "in-place file replacement on macOS FSEvents must emit Removed or Rescan: {events:?}"
        );
        watcher.close();
    }
}

#[cfg(unix)]
#[test]
fn is_contained_in_root_rejects_dangling_escaping_symlink_with_curdir_and_missing_child() {
    let outer = tempfile::tempdir().expect("tempdir r67_4");
    let root = std::fs::canonicalize(outer.path()).expect("canon root");
    let allowed = root.join("allowed");
    let outside = root.join("outside");
    std::fs::create_dir(&allowed).expect("mkdir allowed");
    std::fs::create_dir(&outside).expect("mkdir outside");

    let escape_dangling = allowed.join("escape_dangling");
    std::os::unix::fs::symlink(outside.join("nonexistent"), &escape_dangling)
        .expect("symlink escape_dangling");

    let mut caps = nsh_engine::Capabilities::default();
    caps.fs.read.push(allowed.to_string_lossy().into_owned());
    let access = std::sync::Arc::new(nsh_core::access::Access {
        declared: caps,
        granted: None,
    });
    let paths = nsh_core::access::TrustedPaths::default();

    let p1 = std::path::PathBuf::from(format!("{}/escape_dangling/./missing.txt", allowed.display()));
    let p2 = std::path::PathBuf::from(format!("{}/escape_dangling/./sub/missing.txt", allowed.display()));
    let ctrl = std::path::PathBuf::from(format!("{}/deleted_dir/./missing.txt", allowed.display()));

    assert!(
        !is_contained_in_root(&p1, &allowed, &paths, std::path::Path::new(""), &access),
        "escape_dangling/./missing.txt must be rejected"
    );
    assert!(
        !is_contained_in_root(&p2, &allowed, &paths, std::path::Path::new(""), &access),
        "escape_dangling/./sub/missing.txt must be rejected"
    );
    assert!(
        is_contained_in_root(&ctrl, &allowed, &paths, std::path::Path::new(""), &access),
        "deleted_dir/./missing.txt control inside allowed must be accepted"
    );
}

#[cfg(unix)]
#[test]
fn directory_watch_parent_swap_recreate_and_remove_old_emits_rescan_without_removed() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");

    // 1. Watched `parent/watched` (both empty and with a child file):
    //    `rename(parent, parent_moved) + create_dir_all(watched) + remove_dir_all(parent_moved)`
    //    must emit `Rescan([watched])`, zero `Removed`/`Renamed`, and reach EOF.
    for with_child in [false, true] {
        let outer = tempfile::tempdir().expect("tempdir r70_1");
        let root = std::fs::canonicalize(outer.path()).expect("canon root");
        let parent = root.join("parent");
        let parent_moved = root.join("parent_moved");
        let watched = parent.join("watched");
        std::fs::create_dir_all(&watched).expect("mkdir parent/watched");
        if with_child {
            std::fs::write(watched.join("child.txt"), b"child").expect("write child.txt");
        }

        let root_str = root.to_string_lossy().into_owned();
        let watched_str = watched.to_string_lossy().into_owned();
        let sys = make_system(vec![root_str], None);
        let mut watcher = FileWatcher::new(
            Some(WatchOptions {
                recursive: Some(true),
                debounce_ms: Some(25),
                respect_gitignore: Some(false),
                ignore_patterns: None,
                include_patterns: None,
            }),
            sys.clone(),
        )
        .expect("new FileWatcher");
        let (mut rx, _stop) = watcher.watch_channel(&watched_str, &sys).expect("watch watched");

        std::fs::rename(&parent, &parent_moved).expect("rename parent -> parent_moved");
        std::fs::create_dir_all(&watched).expect("recreate parent/watched");
        std::fs::remove_dir_all(&parent_moved).expect("rm -rf parent_moved");

        let (events, reached_eof) = rt.block_on(async {
            let mut collected = Vec::new();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            let mut eof = false;
            while tokio::time::Instant::now() < deadline {
                let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                match tokio::time::timeout(rem, rx.recv()).await {
                    Ok(Some(batch)) => collected.extend(batch),
                    Ok(None) => {
                        eof = true;
                        break;
                    },
                    Err(_) => break,
                }
            }
            (collected, eof)
        });
        assert!(reached_eof, "with_child={with_child}: channel must reach EOF: {events:?}");
        assert!(
            has_exact_path_event(&events, WatchEventKind::Rescan, &watched),
            "with_child={with_child}: parent swap+recreate+rm old must emit Rescan([watched]): {events:?}"
        );
        assert!(
            !has_exact_path_event(&events, WatchEventKind::Removed, &watched)
                && !has_exact_path_event(&events, WatchEventKind::Renamed, &watched),
            "with_child={with_child}: must not emit Removed/Renamed([watched]): {events:?}"
        );
        watcher.close();
    }

    // 2. Controls: `remove_dir(watched)`, `remove_dir_all(parent)`, and `rename(watched, moved)`
    //    continue emitting `Removed`/`Renamed` with zero `Rescan`.
    for mode in ["rmdir_watched", "rm_parent", "rename_watched"] {
        let outer = tempfile::tempdir().expect("tempdir r70_ctrl");
        let root = std::fs::canonicalize(outer.path()).expect("canon root");
        let parent = root.join("parent");
        let watched = parent.join("watched");
        let moved = root.join("watched_moved");
        std::fs::create_dir_all(&watched).expect("mkdir parent/watched");

        let root_str = root.to_string_lossy().into_owned();
        let watched_str = watched.to_string_lossy().into_owned();
        let sys = make_system(vec![root_str], None);
        let mut watcher = FileWatcher::new(
            Some(WatchOptions {
                recursive: Some(true),
                debounce_ms: Some(25),
                respect_gitignore: Some(false),
                ignore_patterns: None,
                include_patterns: None,
            }),
            sys.clone(),
        )
        .expect("new FileWatcher");
        let (mut rx, _stop) = watcher.watch_channel(&watched_str, &sys).expect("watch watched");

        match mode {
            "rmdir_watched" => std::fs::remove_dir(&watched).expect("rmdir watched"),
            "rm_parent" => std::fs::remove_dir_all(&parent).expect("rm -rf parent"),
            "rename_watched" => std::fs::rename(&watched, &moved).expect("rename watched -> moved"),
            _ => unreachable!(),
        }

        let expected_kind = if mode == "rename_watched" {
            WatchEventKind::Renamed
        } else {
            WatchEventKind::Removed
        };
        let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
            has_exact_path_event(evs, expected_kind, &watched)
                || has_exact_path_event(evs, WatchEventKind::Rescan, &watched)
        });
        #[cfg(not(target_os = "macos"))]
        {
            assert!(
                has_exact_path_event(&events, expected_kind, &watched),
                "mode={mode}: must emit {expected_kind:?}([watched]): {events:?}"
            );
            assert!(
                !has_exact_path_event(&events, WatchEventKind::Rescan, &watched),
                "mode={mode}: must emit zero Rescan: {events:?}"
            );
        }
        #[cfg(target_os = "macos")]
        assert!(
            has_exact_path_event(&events, expected_kind, &watched)
                || has_exact_path_event(&events, WatchEventKind::Rescan, &watched),
            "mode={mode}: macOS FSEvents must emit {expected_kind:?} or Rescan([watched]): {events:?}"
        );
        watcher.close();
    }
}

#[cfg(unix)]
#[test]
fn single_file_watch_parent_swap_hardlink_move_emits_rescan_while_intact_hardlink_stays_alive() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");

    // 1. Parent swap + hard_link back + rename old link triggers immediate Rescan + EOF.
    {
        let outer = tempfile::tempdir().expect("tempdir r70_hl_1");
        let root = std::fs::canonicalize(outer.path()).expect("canon root");
        let parent = root.join("parent");
        let parent_moved = root.join("parent_moved");
        let target = parent.join("target.txt");
        let moved_target = parent_moved.join("target.txt");
        let moved_other = parent_moved.join("other.txt");
        std::fs::create_dir(&parent).expect("mkdir parent");
        std::fs::write(&target, b"original").expect("write target.txt");

        let root_str = root.to_string_lossy().into_owned();
        let target_str = target.to_string_lossy().into_owned();
        let sys = make_system(vec![root_str], None);
        let mut watcher = FileWatcher::new(
            Some(WatchOptions {
                recursive: Some(false),
                debounce_ms: Some(25),
                respect_gitignore: Some(false),
                ignore_patterns: None,
                include_patterns: None,
            }),
            sys.clone(),
        )
        .expect("new FileWatcher");
        let (mut rx, _stop) = watcher
            .watch_channel(&target_str, &sys)
            .expect("watch target.txt");

        std::fs::rename(&parent, &parent_moved).expect("rename parent -> parent_moved");
        std::fs::create_dir(&parent).expect("recreate parent");
        std::fs::hard_link(&moved_target, &target).expect("hard_link back");
        std::fs::rename(&moved_target, &moved_other).expect("rename old hardlink");

        let (events, reached_eof) = rt.block_on(async {
            let mut collected = Vec::new();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            let mut eof = false;
            while tokio::time::Instant::now() < deadline {
                let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                match tokio::time::timeout(rem, rx.recv()).await {
                    Ok(Some(batch)) => collected.extend(batch),
                    Ok(None) => {
                        eof = true;
                        break;
                    },
                    Err(_) => break,
                }
            }
            (collected, eof)
        });
        assert!(reached_eof, "parent swap + hardlink rename must reach EOF: {events:?}");
        assert!(
            has_exact_path_event(&events, WatchEventKind::Rescan, &target),
            "parent swap + hardlink rename must emit Rescan([target]): {events:?}"
        );
        assert!(
            !has_exact_path_event(&events, WatchEventKind::Renamed, &target)
                && !has_exact_path_event(&events, WatchEventKind::Removed, &target),
            "parent swap + hardlink rename must not emit Renamed/Removed: {events:?}"
        );
        watcher.close();
    }

    // 2. Control: intact parent, renaming sibling hard link keeps watching and delivers subsequent Modify.
    {
        let outer = tempfile::tempdir().expect("tempdir r70_hl_2");
        let root = std::fs::canonicalize(outer.path()).expect("canon root");
        let parent = root.join("parent");
        let target = parent.join("target.txt");
        let sibling = parent.join("sibling.txt");
        let sibling2 = parent.join("sibling2.txt");
        std::fs::create_dir(&parent).expect("mkdir parent");
        std::fs::write(&target, b"original").expect("write target.txt");
        std::fs::hard_link(&target, &sibling).expect("hard_link sibling");

        let root_str = root.to_string_lossy().into_owned();
        let target_str = target.to_string_lossy().into_owned();
        let sys = make_system(vec![root_str], None);
        let mut watcher = FileWatcher::new(
            Some(WatchOptions {
                recursive: Some(false),
                debounce_ms: Some(25),
                respect_gitignore: Some(false),
                ignore_patterns: None,
                include_patterns: None,
            }),
            sys.clone(),
        )
        .expect("new FileWatcher");
        let (mut rx, _stop) = watcher
            .watch_channel(&target_str, &sys)
            .expect("watch target.txt");

        std::fs::rename(&sibling, &sibling2).expect("rename sibling -> sibling2");
        std::thread::sleep(Duration::from_millis(80));
        std::fs::write(&target, b"modified").expect("modify target.txt");

        let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
            has_exact_path_event(evs, WatchEventKind::Modified, &target)
                || (cfg!(target_os = "macos") && has_exact_path_event(evs, WatchEventKind::Rescan, &target))
        });
        #[cfg(not(target_os = "macos"))]
        {
            assert!(
                has_exact_path_event(&events, WatchEventKind::Modified, &target),
                "intact parent sibling hardlink rename must keep watching and deliver Modified: {events:?}"
            );
            assert!(
                !has_exact_path_event(&events, WatchEventKind::Rescan, &target)
                    && !has_exact_path_event(&events, WatchEventKind::Renamed, &target),
                "intact parent sibling hardlink rename must not emit Rescan/Renamed: {events:?}"
            );
        }
        #[cfg(target_os = "macos")]
        assert!(
            has_exact_path_event(&events, WatchEventKind::Modified, &target)
                || has_exact_path_event(&events, WatchEventKind::Rescan, &target),
            "macOS FSEvents sibling hardlink rename must emit Modified or Rescan: {events:?}"
        );
        watcher.close();
    }
}

#[cfg(target_os = "linux")]
#[test]
fn directory_watch_move_out_and_back_emits_rescan_and_closes_channel() {
    use crate::paused_child_harness::PausedWatcherChild;

    for include_patterns in [&["*.rs"][..], &[][..]] {
        let outer = tempfile::tempdir().expect("tempdir r71_e2e");
        let root = std::fs::canonicalize(outer.path()).expect("canon root");
        let watched = root.join("watched");
        let watched_tmp = root.join("watched_tmp");
        std::fs::create_dir(&watched).expect("mkdir watched");

        let child = PausedWatcherChild::spawn_with_grant(&watched, &root, true, false, include_patterns, 25);
        child.pause();

        std::fs::rename(&watched, &watched_tmp).expect("rename watched -> watched_tmp");
        std::fs::write(watched_tmp.join("missed.rs"), b"fn x() {}").expect("write missed.rs");
        std::fs::rename(&watched_tmp, &watched).expect("rename watched_tmp -> watched");

        child.resume();
        let events =
            child.wait_events_until(Duration::from_secs(4), |evs| evs.iter().any(|ev| ev.kind == "eof"));
        assert!(
            events.iter().any(|ev| ev.kind == "eof"),
            "include={include_patterns:?}: move-out-and-back must reach EOF: {events:?}"
        );
        assert!(
            PausedWatcherChild::has_logged(&events, WatchEventKind::Rescan, &watched),
            "include={include_patterns:?}: move-out-and-back must emit Rescan([watched]): {events:?}"
        );
        assert!(
            !PausedWatcherChild::has_logged(&events, WatchEventKind::Renamed, &watched),
            "include={include_patterns:?}: move-out-and-back must not emit Renamed([watched]): {events:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn continuous_writes_in_moved_away_target_do_not_starve_rescan_termination() {
    struct WriterGuard {
        stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
        handle: Option<std::thread::JoinHandle<()>>,
    }
    impl Drop for WriterGuard {
        fn drop(&mut self) {
            self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
        }
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");

    // 1. Directory watch: continuous alternating writes in moved-away `parent_moved/watched/{a,b}.txt`.
    {
        let outer = tempfile::tempdir().expect("tempdir r74_e2e_dir");
        let root = std::fs::canonicalize(outer.path()).expect("canon root");
        let parent = root.join("parent");
        let parent_moved = root.join("parent_moved");
        let watched = parent.join("watched");
        std::fs::create_dir_all(&watched).expect("mkdir parent/watched");
        std::fs::write(watched.join("a.txt"), b"0").expect("write a.txt");
        std::fs::write(watched.join("b.txt"), b"0").expect("write b.txt");

        let root_str = root.to_string_lossy().into_owned();
        let watched_str = watched.to_string_lossy().into_owned();
        let sys = make_system(vec![root_str], None);
        let mut watcher = FileWatcher::new(
            Some(WatchOptions {
                recursive: Some(true),
                debounce_ms: Some(25),
                respect_gitignore: Some(false),
                ignore_patterns: None,
                include_patterns: None,
            }),
            sys.clone(),
        )
        .expect("new FileWatcher");
        let (mut rx, _stop) = watcher.watch_channel(&watched_str, &sys).expect("watch watched");

        std::fs::rename(&parent, &parent_moved).expect("rename parent -> parent_moved");

        let writer_stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let moved_a = parent_moved.join("watched").join("a.txt");
        let moved_b = parent_moved.join("watched").join("b.txt");
        let _writer = WriterGuard {
            stop: std::sync::Arc::clone(&writer_stop),
            handle: Some(std::thread::spawn(move || {
                let mut i = 0u64;
                while !writer_stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let target = if i.is_multiple_of(2) { &moved_a } else { &moved_b };
                    let _ = std::fs::write(target, i.to_string());
                    i = i.wrapping_add(1);
                }
            })),
        };

        let (events, reached_eof) = rt.block_on(async {
            let mut collected = Vec::new();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            let mut eof = false;
            while tokio::time::Instant::now() < deadline {
                let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                match tokio::time::timeout(rem, rx.recv()).await {
                    Ok(Some(batch)) => collected.extend(batch),
                    Ok(None) => {
                        eof = true;
                        break;
                    },
                    Err(_) => break,
                }
            }
            (collected, eof)
        });
        assert!(
            reached_eof,
            "directory watch must reach EOF despite continuous writes in moved-away dir: {events:?}"
        );
        assert!(
            has_exact_path_event(&events, WatchEventKind::Rescan, &watched),
            "directory watch must emit Rescan([watched]) despite continuous writes: {events:?}"
        );
        watcher.close();
    }

    // 2. Single-file watch: continuous writes to moved-away `parent_moved/target.txt`.
    {
        let outer = tempfile::tempdir().expect("tempdir r74_e2e_file");
        let root = std::fs::canonicalize(outer.path()).expect("canon root");
        let parent = root.join("parent");
        let parent_moved = root.join("parent_moved");
        let target = parent.join("target.txt");
        std::fs::create_dir(&parent).expect("mkdir parent");
        std::fs::write(&target, b"0").expect("write target.txt");

        let root_str = root.to_string_lossy().into_owned();
        let target_str = target.to_string_lossy().into_owned();
        let sys = make_system(vec![root_str], None);
        let mut watcher = FileWatcher::new(
            Some(WatchOptions {
                recursive: Some(false),
                debounce_ms: Some(25),
                respect_gitignore: Some(false),
                ignore_patterns: None,
                include_patterns: None,
            }),
            sys.clone(),
        )
        .expect("new FileWatcher");
        let (mut rx, _stop) = watcher
            .watch_channel(&target_str, &sys)
            .expect("watch target.txt");

        std::fs::rename(&parent, &parent_moved).expect("rename parent -> parent_moved");

        let writer_stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let moved_target = parent_moved.join("target.txt");
        let _writer = WriterGuard {
            stop: std::sync::Arc::clone(&writer_stop),
            handle: Some(std::thread::spawn(move || {
                let mut i = 0u64;
                while !writer_stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let _ = std::fs::write(&moved_target, i.to_string());
                    i = i.wrapping_add(1);
                }
            })),
        };

        let (events, reached_eof) = rt.block_on(async {
            let mut collected = Vec::new();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            let mut eof = false;
            while tokio::time::Instant::now() < deadline {
                let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                match tokio::time::timeout(rem, rx.recv()).await {
                    Ok(Some(batch)) => collected.extend(batch),
                    Ok(None) => {
                        eof = true;
                        break;
                    },
                    Err(_) => break,
                }
            }
            (collected, eof)
        });
        assert!(
            reached_eof,
            "single-file watch must reach EOF despite continuous writes in moved-away file: {events:?}"
        );
        assert!(
            has_exact_path_event(&events, WatchEventKind::Rescan, &target),
            "single-file watch must emit Rescan([target]) despite continuous writes: {events:?}"
        );
        watcher.close();
    }
}

#[test]
fn sustained_ignored_file_writes_do_not_starve_speculative_rename_flush() {
    struct WriterGuard {
        stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
        handle: Option<std::thread::JoinHandle<()>>,
    }
    impl Drop for WriterGuard {
        fn drop(&mut self) {
            self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
        }
    }

    let outer = tempfile::tempdir().expect("tempdir r75_e2e");
    let base = std::fs::canonicalize(outer.path()).expect("canon base");
    let root = base.join("root");
    let outside = base.join("outside");
    let ext_build = outside.join("build");
    let in_build = root.join("build");
    let noise_log = root.join("noise.log");
    let main_rs = root.join("main.rs");
    std::fs::create_dir(&root).expect("mkdir root");
    std::fs::create_dir_all(&ext_build).expect("mkdir outside/build");
    std::fs::write(root.join(".gitignore"), "build/\n*.log\n").expect("write .gitignore");
    std::fs::write(&noise_log, b"0").expect("write noise.log");

    let root_str = root.to_string_lossy().into_owned();
    let sys = make_system(vec![root_str.clone()], None);
    let mut watcher = FileWatcher::new(
        Some(WatchOptions {
            recursive: Some(true),
            debounce_ms: Some(25),
            respect_gitignore: Some(true),
            ignore_patterns: None,
            include_patterns: None,
        }),
        sys.clone(),
    )
    .expect("new FileWatcher");
    let (mut rx, _stop) = watcher.watch_channel(&root_str, &sys).expect("watch root");

    let writer_stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let noise_writer_path = noise_log.clone();
    let _writer = WriterGuard {
        stop: std::sync::Arc::clone(&writer_stop),
        handle: Some(std::thread::spawn(move || {
            let mut i = 0u64;
            while !writer_stop.load(std::sync::atomic::Ordering::Relaxed) {
                let _ = std::fs::write(&noise_writer_path, i.to_string());
                i = i.wrapping_add(1);
            }
        })),
    };

    std::thread::sleep(Duration::from_millis(30));
    std::fs::rename(&ext_build, &in_build).expect("rename outside/build -> root/build");
    std::fs::write(&main_rs, b"fn main() {}").expect("write root/main.rs");

    let events = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_exact_path_event(evs, WatchEventKind::Created, &main_rs)
    });
    assert!(
        has_exact_path_event(&events, WatchEventKind::Created, &main_rs),
        "Created([root/main.rs]) must flush while ignored-file writer is still running: {events:?}"
    );
    assert!(
        !has_exact_path_event(&events, WatchEventKind::Renamed, &in_build),
        "ignored dir root/build must never leak Renamed: {events:?}"
    );
    watcher.close();
}
