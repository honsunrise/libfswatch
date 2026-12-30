# libfswatch

Cross-platform pure-Rust filesystem watcher built on [`notify`](https://crates.io/crates/notify) (`RecommendedWatcher`), [`ignore`](https://crates.io/crates/ignore), and [`globset`](https://crates.io/crates/globset), shipped with its Native Shell (`nsh`) module wrapper (`nsh-file-watcher`).

Repository: <https://github.com/honsunrise/libfswatch>

## Workspace Layout

- Root crate (`libfswatch`): Pure-Rust filesystem watcher engine (`#![forbid(unsafe_code)]`, `#![deny(missing_docs)]`) with zero `nsh-core` dependency by default (`default = []`), providing debouncing/coalescing, `.gitignore`/`.ignore`/glob filtering, symlink-safe root containment, and pluggable `PathPolicy` hooks (plus an optional `nsh` feature for `JsObject`/`PropEnum`/`JsError` conversions).
- `crates/nsh-file-watcher` (`nsh-file-watcher`): Native Shell module (`#![forbid(unsafe_code)]`, `#![deny(missing_docs)]`) re-exporting all public types/errors/functions from `libfswatch` and adding NSH `capabilities.fs.read` authorization, placeholder expansion (`${dataDir}`, etc.), and `FileWatcher` / `watch` JS/TSX bindings.
- `crates/nsh-file-watcher/examples/workspace-watcher`: Standalone TSX Workspace File Watcher application verified headless via `nsh-testing`.

## Features

- **Cross-platform native backends**: inotify on Linux, FSEvents/kqueue on macOS, ReadDirectoryChangesW on Windows.
- **Event debouncing and coalescing**: merges duplicate `(kind, path)` bursts within a configurable `debounceMs` window (default `100` ms) using native OS paths so distinct non-UTF-8 filenames never collapse, surfacing reversible `rawPaths` bytes when non-UTF-8 paths occur.
- **`.gitignore`, `.ignore`, and glob filtering**: respects `.ignore` over `.gitignore` precedence, nested ignore hierarchies, partial-invalid ignore files, directory-only rules vs regular file removals, and custom `ignorePatterns` / `includePatterns`.
- **Rescan & watch error signaling**: emits `rescan` events when the OS backend signals queue overflow (`need_rescan`) and `error` events with `error` / `errorCode` when recursive subdirectory watches fail partially.
- **NSH capability sandbox (`nsh-file-watcher`)**: enforces `capabilities.fs.read` via `System::access::authorize_file_with_paths`, resolves NSH placeholders (`${dataDir}`, etc.) in both `watch` and `unwatch`, and rejects symlink escapes outside granted roots (`ERR_ACCESS_DENIED`).
- **Cancellation-safe engine-thread callback delivery**: background watcher events cross a `Send` channel into a cancellation-checked `WatchStream` handed off from `CallCx::start` to `spawn` with serial `Callback::call_async` delivery so the engine stays idle between events and `stop()`, `unwatch()`, and `close()` suppress queued stale batches.

## NSH Capabilities Required

Watching a directory or file via `nsh-file-watcher` requires `capabilities.fs.read` in `nsh.json`:

```json
{
  "capabilities": {
    "fs": {
      "read": ["${dataDir}", "/path/to/workspace"]
    }
  }
}
```

## Usage

### Pure Rust (`libfswatch`)

```rust
use libfswatch::{ResolvedWatchOptions, WatchEngine, WatchOptions, WatchTarget};
use tokio::sync::mpsc;

let target = WatchTarget::resolve("/path/to/workspace")?;
let options = ResolvedWatchOptions::from_options(Some(WatchOptions {
    recursive: Some(true),
    debounce_ms: Some(100),
    respect_gitignore: Some(true),
    ignore_patterns: Some(vec!["*.log".to_owned()]),
    include_patterns: None,
}));
let (tx, mut rx) = mpsc::unbounded_channel();
let mut engine = WatchEngine::start(target, options, tx)?;
```

### Native Shell TSX (`nsh-file-watcher`)

```tsx
import { FileWatcher, watch } from "nsh-file-watcher";

const stop = watch(
  "/path/to/workspace",
  { recursive: true, debounceMs: 100, respectGitignore: true },
  (events) => {
    for (const ev of events) {
      if (ev.kind === "rescan") {
        console.log("rescan required for", ev.paths);
      } else if (ev.kind === "error") {
        console.error("watch error", ev.errorCode, ev.error, ev.paths);
      } else {
        console.log(ev.kind, ev.paths, ev.rawPaths, ev.timestampMs);
      }
    }
  },
);

// Or manage multiple watches via FileWatcher:
const watcher = new FileWatcher({ debounceMs: 150, ignorePatterns: ["*.log"] });
const stopOne = watcher.watch("/path/to/workspace", (events) => {
  console.log(events);
});
```

## Examples

A complete, standalone Native Shell (`0.12.0`) TSX example application lives under [`crates/nsh-file-watcher/examples/`](crates/nsh-file-watcher/examples/README.md):

- [`crates/nsh-file-watcher/examples/workspace-watcher`](crates/nsh-file-watcher/examples/workspace-watcher): Interactive Workspace File Watcher demonstrating `watch` / `FileWatcher`, debounced native OS filesystem event streaming, live file creation and modification via `fs/promises`, and cleanup cancellation.

## Platform Support

| Platform | Backend | Status |
| --- | --- | --- |
| Linux | inotify (`notify::RecommendedWatcher`) | Supported |
| macOS | FSEvents / kqueue (`notify::RecommendedWatcher`) | Supported |
| Windows | ReadDirectoryChangesW (`notify::RecommendedWatcher`) | Supported |

## Known Upstream Limitations

- **Windows long paths (`>= 260` bytes) and unpaired UTF-16 surrogate filenames under short granted roots (`nsh-core 0.12.0`)**: `nsh_core::access::Access::authorize_file_with_paths` strips the Windows verbatim `\\?\` prefix for short UTF-8 paths (`< 260` bytes) while retaining `\\?\` for paths `>= 260` bytes or containing unpaired UTF-16 surrogates, then compares them via `Path::starts_with`. Because `nsh-file-watcher` strictly delegates all capability authorization to `nsh_core::access::Access`, events for such child paths under a short granted root are rejected until `nsh-core` normalizes verbatim prefixes uniformly during root comparison.

## Development

This repository uses [devenv](https://devenv.sh/) (native 2.x workflow) with:

- Pinned Rust toolchain in `rust-toolchain.toml` (`1.99.1`, MSRV `1.97`) via `oxalica/rust-overlay`
- Nightly `rustfmt` (`RUSTFMT`) and `taplo` for Rust and TOML formatting
- Native Shell CLI (`nsh 0.12.0`) via [`honsunrise/nsh-nix`](https://github.com/honsunrise/nsh-nix)

```sh
devenv shell -- bash -lc '
  export CARGO_BUILD_JOBS=2
  taplo format --check
  cargo fmt --all -- --check
  cargo clippy --workspace --all-targets -- -D warnings
  cargo clippy -p libfswatch --no-default-features --all-targets -- -D warnings
  cargo test --workspace
  cargo test -p libfswatch --no-default-features
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
'
```

## License

Apache-2.0
