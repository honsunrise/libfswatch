//! Integration tests for `WatchFilter` with single-component relative roots.

use std::path::PathBuf;

use nsh_file_watcher::WatchFilter;

struct CwdGuard(PathBuf);

impl Drop for CwdGuard {
    fn drop(&mut self) {
        let _ = std::env::set_current_dir(&self.0);
    }
}

#[test]
fn single_component_relative_roots_load_ignore_files_and_reject_symlink_replacement() {
    let orig_cwd = std::env::current_dir().expect("orig cwd");
    let _cwd_guard = CwdGuard(orig_cwd);

    let tmp = tempfile::tempdir().expect("tempdir relative root");
    let base = std::fs::canonicalize(tmp.path()).expect("canon base");
    let workspace = base.join("workspace");
    let nested = workspace.join("nested");
    std::fs::create_dir_all(&nested).expect("mkdir workspace/nested");
    std::fs::write(workspace.join(".gitignore"), "*.log\n").expect("write root .gitignore");
    std::fs::write(nested.join(".ignore"), "secret.tmp\n").expect("write nested .ignore");
    std::fs::write(workspace.join("app.log"), b"ignored").expect("write app.log");
    std::fs::write(workspace.join("main.rs"), b"keep").expect("write main.rs");
    std::fs::write(nested.join("secret.tmp"), b"ignored").expect("write secret.tmp");
    std::fs::write(nested.join("ok.rs"), b"keep").expect("write ok.rs");

    // 1. Single-component relative root `"workspace"`.
    std::env::set_current_dir(&base).expect("chdir base");
    let ws_filter = WatchFilter::new(PathBuf::from("workspace"), true, &[], &[]).expect("ws filter");
    assert!(
        !ws_filter.should_emit(&PathBuf::from("workspace/app.log")),
        "relative root `workspace` must apply root .gitignore"
    );
    assert!(
        ws_filter.should_emit(&PathBuf::from("workspace/main.rs")),
        "relative root `workspace` must allow non-ignored files"
    );
    assert!(
        !ws_filter.should_emit(&PathBuf::from("workspace/nested/secret.tmp")),
        "relative root `workspace` must apply nested .ignore"
    );
    assert!(
        ws_filter.should_emit(&PathBuf::from("workspace/nested/ok.rs")),
        "relative root `workspace` must allow non-ignored nested files"
    );

    // 2. Single-component relative root `"."`.
    std::env::set_current_dir(&workspace).expect("chdir workspace");
    let dot_filter = WatchFilter::new(PathBuf::from("."), true, &[], &[]).expect("dot filter");
    assert!(
        !dot_filter.should_emit(&PathBuf::from("./app.log")),
        "relative root `.` must apply root .gitignore"
    );
    assert!(
        dot_filter.should_emit(&PathBuf::from("./main.rs")),
        "relative root `.` must allow non-ignored files"
    );
    assert!(
        !dot_filter.should_emit(&PathBuf::from("./nested/secret.tmp")),
        "relative root `.` must apply nested .ignore"
    );
    assert!(
        dot_filter.should_emit(&PathBuf::from("./nested/ok.rs")),
        "relative root `.` must allow non-ignored nested files"
    );

    // 3. Replacing `workspace` with a symlink to `outside` refuses to load `outside/.gitignore`.
    #[cfg(unix)]
    {
        std::env::set_current_dir(&base).expect("chdir base");
        let outside = base.join("outside");
        std::fs::create_dir(&outside).expect("mkdir outside");
        std::fs::write(outside.join(".gitignore"), "main.rs\n").expect("write outside .gitignore");
        let moved = base.join("workspace_moved");
        std::fs::rename(&workspace, &moved).expect("rename workspace -> workspace_moved");
        std::os::unix::fs::symlink(&outside, &workspace).expect("symlink workspace -> outside");

        assert!(
            ws_filter.should_emit(&PathBuf::from("workspace/main.rs")),
            "replaced relative root symlink must not load outside/.gitignore"
        );
    }
}
