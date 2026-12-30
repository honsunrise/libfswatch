//! Pure-Rust integration tests for `libfswatch` (zero `nsh-*` dependencies, real OS watcher).

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use libfswatch::{
    AllowedRootsPolicy, EventCoalescer, FileEvent, ResolvedWatchOptions, WatchEngine, WatchEventKind,
    WatchFilter, WatchOptions, WatchTarget, is_contained_in_root_with_policy, is_path_contained_in_root,
};
use tokio::sync::mpsc;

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
        match rt.block_on(async { tokio::time::timeout(step, rx.recv()).await }) {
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
fn pure_rust_watch_engine_delivers_create_modify_rename_delete() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canonicalize tempdir");
    let target = WatchTarget::resolve(&root).expect("resolve watch target");
    let options = ResolvedWatchOptions::from_options(Some(WatchOptions {
        recursive: Some(true),
        debounce_ms: Some(40),
        respect_gitignore: Some(false),
        ignore_patterns: None,
        include_patterns: None,
    }));

    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut engine = WatchEngine::start(target, options, tx).expect("start pure-Rust WatchEngine");

    let file_a = root.join("alpha.txt");
    let file_b = root.join("beta.txt");

    std::fs::write(&file_a, b"hello").expect("write alpha");
    let created = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Created, &file_a)
    });
    assert!(
        has_event_for(&created, WatchEventKind::Created, &file_a),
        "expected Created for alpha.txt, got: {created:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    std::fs::write(&file_a, b"hello updated").expect("modify alpha");
    let modified = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Modified, &file_a)
    });
    assert!(
        has_event_for(&modified, WatchEventKind::Modified, &file_a),
        "expected Modified for alpha.txt, got: {modified:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    std::fs::rename(&file_a, &file_b).expect("rename alpha -> beta");
    let renamed = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Renamed, &file_a)
            || has_event_for(evs, WatchEventKind::Renamed, &file_b)
    });
    assert!(
        has_event_for(&renamed, WatchEventKind::Renamed, &file_a)
            || has_event_for(&renamed, WatchEventKind::Renamed, &file_b),
        "expected Renamed for alpha->beta, got: {renamed:?}"
    );
    let _ = drain_quiet(&mut rx, Duration::from_millis(80));

    std::fs::remove_file(&file_b).expect("remove beta");
    let removed = collect_events_until(&mut rx, Duration::from_secs(3), |evs| {
        has_event_for(evs, WatchEventKind::Removed, &file_b)
    });
    assert!(
        has_event_for(&removed, WatchEventKind::Removed, &file_b),
        "expected Removed for beta.txt, got: {removed:?}"
    );

    engine.stop();
}

#[test]
fn pure_rust_gitignore_and_policy_filter_ignored_and_escaped_paths() {
    let dir = tempfile::tempdir().expect("tempdir");
    let outside_dir = tempfile::tempdir().expect("outside tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon root");
    let outside = std::fs::canonicalize(outside_dir.path()).expect("canon outside");

    std::fs::write(root.join(".gitignore"), "target/\n*.tmp\n").expect("write .gitignore");
    std::fs::create_dir_all(root.join("target")).expect("mkdir target");
    std::fs::create_dir_all(root.join("src")).expect("mkdir src");

    let policy = Arc::new(AllowedRootsPolicy::new(vec![root.clone()]));
    let filter = WatchFilter::new(root.clone(), true, &["*.log".to_owned()], &[])
        .expect("build filter")
        .with_policy(policy.clone());

    assert!(!filter.should_emit(&root.join("debug.log")));
    assert!(!filter.should_emit(&root.join("target").join("foo.rs")));
    assert!(!filter.should_emit(&root.join("scratch.tmp")));
    assert!(filter.should_emit(&root.join("src").join("main.rs")));

    assert!(is_path_contained_in_root(&root.join("src").join("main.rs"), &root));
    assert!(!is_path_contained_in_root(&root.join("..").join("escape.txt"), &root));
    assert!(!is_contained_in_root_with_policy(
        &outside.join("secret.txt"),
        &root,
        policy.as_ref()
    ));

    #[cfg(unix)]
    {
        let escape_link = root.join("escape");
        std::os::unix::fs::symlink(&outside, &escape_link).expect("symlink escape");
        assert!(!is_path_contained_in_root(&escape_link, &root));
        assert!(!is_contained_in_root_with_policy(&escape_link, &root, policy.as_ref()));
    }
}

#[test]
fn pure_rust_event_coalescer_merges_bursts_and_preserves_renames() {
    let mut coalescer = EventCoalescer::new(Duration::from_millis(50));
    let now = Instant::now();
    let p1 = std::path::PathBuf::from("/tmp/a.rs");
    let p2 = std::path::PathBuf::from("/tmp/b.rs");

    coalescer.push(WatchEventKind::Modified, vec![p1.clone()], now);
    coalescer.push(WatchEventKind::Modified, vec![p1.clone()], now + Duration::from_millis(10));
    coalescer.push(
        WatchEventKind::Renamed,
        vec![p1.clone(), p2.clone()],
        now + Duration::from_millis(20),
    );

    assert!(coalescer.has_pending());
    assert!(!coalescer.should_flush(now + Duration::from_millis(40)));
    assert!(coalescer.should_flush(now + Duration::from_millis(80)));

    let flushed = coalescer.flush();
    assert_eq!(flushed.len(), 2);
    assert!(
        flushed
            .iter()
            .any(|e| e.kind == WatchEventKind::Modified && e.paths == vec!["/tmp/a.rs"])
    );
    assert!(
        flushed
            .iter()
            .any(|e| e.kind == WatchEventKind::Renamed && e.paths == vec!["/tmp/a.rs", "/tmp/b.rs"])
    );
}
