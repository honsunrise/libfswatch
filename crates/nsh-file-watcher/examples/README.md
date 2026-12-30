# nsh-file-watcher Examples

Standalone [Native Shell (NSH)](https://nsh.dev) (`0.12.0`) TSX application demonstrating cross-platform filesystem watching with `nsh-file-watcher` (backed by [`libfswatch`](https://github.com/honsunrise/libfswatch)).

| Example | APIs Demonstrated | Capabilities |
| --- | --- | --- |
| [`workspace-watcher`](./workspace-watcher) | `FileWatcher`, `watcher.watch`, `watcher.watchedPaths`, `watcher.close`, debounced `FileEvent` delivery, `fs/promises` (`mkdir`, `writeFile`) | `windows`, `fs.read`, `fs.write` |

## Integrating `nsh-file-watcher` into Your NSH App

Add `nsh-file-watcher` to your app's `nsh.json`:

```sh
nsh add --path /path/to/libfswatch/crates/nsh-file-watcher
```

Declare `capabilities.fs.read` for watched roots (and `capabilities.fs.write` if the app creates or edits files in the watched directory):

```json
{
  "capabilities": {
    "windows": true,
    "fs": {
      "read": ["${dataDir}"],
      "write": ["${dataDir}"]
    }
  },
  "dependencies": {
    "nsh-file-watcher": {
      "path": "../.."
    }
  }
}
```

## Running the Example

```sh
devenv shell -- nsh run crates/nsh-file-watcher/examples/workspace-watcher
```

## Automated Headless Verification

The example (`App.tsx` and `App.test.tsx`) is verified end-to-end against real OS filesystem notifications by the integration test suite:

```sh
devenv shell -- cargo test -p nsh-file-watcher --test examples_e2e
```
