# nsh-file-watcher

Cross-platform filesystem watcher module (`nshm`) for [Native Shell](https://nsh.dev) (`0.11.1`), built on [`notify`](https://crates.io/crates/notify) (`RecommendedWatcher`), [`ignore`](https://crates.io/crates/ignore), and [`globset`](https://crates.io/crates/globset).

## Features

- **Cross-platform native backends**: inotify on Linux, FSEvents/kqueue on macOS, ReadDirectoryChangesW on Windows.
- **Event debouncing and coalescing**: merges duplicate `(kind, path)` bursts within a configurable `debounceMs` window (default `100` ms) using native OS paths so distinct non-UTF-8 filenames never collapse, surfacing reversible `rawPaths` bytes when non-UTF-8 paths occur.
- **`.gitignore`, `.ignore`, and glob filtering**: respects `.ignore` over `.gitignore` precedence, nested ignore hierarchies, partial-invalid ignore files, directory-only rules vs regular file removals, and custom `ignorePatterns` / `includePatterns`.
- **Rescan & watch error signaling**: emits `rescan` events when the OS backend signals queue overflow (`need_rescan`) and `error` events with `error` / `errorCode` when recursive subdirectory watches fail partially.
- **NSH capability sandbox**: enforces `capabilities.fs.read` via `System::access::authorize_file_with_paths`, resolves NSH placeholders (`${dataDir}`, etc.) in both `watch` and `unwatch`, and rejects symlink escapes outside granted roots (`ERR_ACCESS_DENIED`).
- **Cancellation-safe engine-thread callback delivery**: background watcher events cross a `Send` channel into a cancellation-checked `WatchStream` handed off from `CallCx::start` to `spawn` with serial `Callback::call_async` delivery so the engine stays idle between events and `stop()`, `unwatch()`, and `close()` suppress queued stale batches.

## NSH Capabilities Required

Watching a directory or file requires `capabilities.fs.read` in `nsh.json`:

```json
{
  "capabilities": {
    "fs": {
      "read": ["${dataDir}", "/path/to/workspace"]
    }
  }
}
```

## TSX Usage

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

## Rust Usage

```rust
use nsh_file_watcher::{
    authorize_watch_path, FileEvent, ResolvedWatchOptions, WatchEngine, WatchOptions,
};
```

## Examples

A complete, standalone Native Shell (`0.11.1`) TSX example application lives under [`examples/`](examples/README.md):

- [`examples/workspace-watcher`](examples/workspace-watcher): Interactive Workspace File Watcher demonstrating `watch` / `FileWatcher`, debounced native OS filesystem event streaming, live file creation and modification via `fs/promises`, and cleanup cancellation.

## Platform Support

| Platform | Backend | Status |
|---|---|---|
| Linux | inotify (`notify::RecommendedWatcher`) | Supported |
| macOS | FSEvents / kqueue (`notify::RecommendedWatcher`) | Supported |
| Windows | ReadDirectoryChangesW (`notify::RecommendedWatcher`) | Supported |

## Known Upstream Limitations

- **Windows long paths (`>= 260` bytes) and unpaired UTF-16 surrogate filenames under short granted roots (`nsh-core 0.11.1`)**: `nsh_core::access::Access::authorize_file_with_paths` strips the Windows verbatim `\\?\` prefix for short UTF-8 paths (`< 260` bytes) while retaining `\\?\` for paths `>= 260` bytes or containing unpaired UTF-16 surrogates, then compares them via `Path::starts_with`. Because this module strictly delegates all capability authorization to `nsh_core::access::Access`, events for such child paths under a short granted root are rejected until `nsh-core` normalizes verbatim prefixes uniformly during root comparison.

## Development

This repository uses [devenv](https://devenv.sh/) (native 2.x workflow) with:

- Pinned Rust toolchain in `rust-toolchain.toml` (`1.99.1`, MSRV `1.97`) via `oxalica/rust-overlay`
- Nightly `rustfmt` (`RUSTFMT`) and `taplo` for Rust and TOML formatting
- Native Shell CLI (`nsh 0.11.1`) via [`honsunrise/nsh-nix`](https://github.com/honsunrise/nsh-nix)

Enter the shell or run project commands directly (works identically in CI without direnv):

```sh
# Enter interactive development shell
devenv shell

# Verify tools provided by the environment
devenv shell -- nsh --version

# Format TOML and Rust sources
devenv shell -- taplo format
devenv shell -- cargo fmt --all

# Run the full check suite (taplo, rustfmt, clippy, and tests)
devenv shell rust-check
```

## Verification

```bash
nix-shell -p gcc --run "cargo fmt --all -- --check && cargo clippy --all-targets -- -D warnings && cargo test --all-targets"
```
