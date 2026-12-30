//! Native Shell (`nshm`) `FileWatcher` class, module bindings, and NSH-authorized [`WatchEngine`].

use std::cell::RefCell;
use std::collections::HashMap;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

pub use libfswatch::watcher::{ResolvedWatchOptions, WatchOptions, WatchStream};
use libfswatch::{
    BatchSink, CancelSignal, FileEvent, JS_DELIVERY_QUEUE_CAPACITY, WatchFilter, WatcherError,
    WeakCancelSignal,
};
use nsh_core::access::{Access, TrustedPaths};
use nsh_core::element::{
    CallCx, Callback, CallbackArgs, ClassDef, JsError, JsHost, JsOwned, PropError, Spawned, Stop, System,
    TsTypes, class, module, spawn,
};
use tokio::sync::mpsc;

use crate::auth::{
    AuthorizedWatchTarget, NshPathPolicy, authorize_watch_path, resolve_lexical_watch_path,
    resolve_watch_path, resolve_without_following_leaf,
};

/// Cancellation-checked [`CallbackArgs`] wrapper for delivering [`FileEvent`] batches to JS.
///
/// Preserves the exact `(value: FileEvent[]) => void` TypeScript callback signature while
/// re-checking the subscription's cancellation flag immediately before JS invocation so calls
/// already queued in NSH's JS batch are skipped after `stop()`, `unwatch()`, or `close()`.
pub struct WatchCallbackBatch {
    events: Vec<FileEvent>,
    cancelled: Arc<AtomicBool>,
}

impl WatchCallbackBatch {
    /// Wraps `events` with the subscription's cancellation flag.
    pub fn new(events: Vec<FileEvent>, cancelled: Arc<AtomicBool>) -> Self {
        Self { events, cancelled }
    }
}

impl CallbackArgs for WatchCallbackBatch {
    const ARITY: usize = <Vec<FileEvent> as CallbackArgs>::ARITY;

    fn ts_params(types: &mut TsTypes, names: &[&str]) -> String {
        <Vec<FileEvent> as CallbackArgs>::ts_params(types, names)
    }

    fn into_js_args<'a>(self, host: &'a dyn JsHost) -> Result<Vec<JsOwned<'a>>, PropError> {
        if self.cancelled.load(Ordering::SeqCst) {
            return Err(PropError("file watch cancelled".to_owned()));
        }
        self.events.into_js_args(host)
    }

    fn classes(out: &mut Vec<&'static ClassDef>) {
        <Vec<FileEvent> as CallbackArgs>::classes(out);
    }
}

/// Running OS watcher + debouncing worker for a single NSH-authorized target.
pub struct WatchEngine {
    inner: libfswatch::WatchEngine,
}

impl WatchEngine {
    /// Starts watching `target` with explicit configuration and NSH capability enforcement,
    /// forwarding debounced batches to `tx`.
    pub fn start(
        target: AuthorizedWatchTarget,
        options: ResolvedWatchOptions,
        paths: TrustedPaths,
        data_dir: PathBuf,
        access: Arc<Access>,
        tx: mpsc::UnboundedSender<Vec<FileEvent>>,
    ) -> Result<Self, WatcherError> {
        let policy = Arc::new(NshPathPolicy::new(paths, data_dir, access));
        let inner = libfswatch::WatchEngine::start_with_policy(target, options, policy, tx)?;
        Ok(Self { inner })
    }

    /// Returns the authorized target being watched.
    pub fn target(&self) -> &AuthorizedWatchTarget {
        self.inner.target()
    }

    /// Returns the shared cancellation flag set when this engine is stopped.
    pub fn cancel_flag(&self) -> Arc<AtomicBool> {
        self.inner.cancel_flag()
    }

    /// Stops watching, drops the OS watcher immediately, and joins the background debouncer thread.
    pub fn stop(&mut self) {
        self.inner.stop();
    }
}

#[derive(Clone)]
struct WatchIdentity {
    requested: String,
    lexical: PathBuf,
    expanded: PathBuf,
    canonical: PathBuf,
}

impl WatchIdentity {
    fn matches(
        &self,
        raw: &str,
        lexical: Option<&PathBuf>,
        expanded: Option<&PathBuf>,
        canonical: Option<&PathBuf>,
    ) -> bool {
        self.requested == raw
            || lexical.is_some_and(|l| &self.lexical == l || &self.expanded == l || &self.canonical == l)
            || expanded.is_some_and(|e| &self.expanded == e || &self.lexical == e || &self.canonical == e)
            || canonical.is_some_and(|c| &self.canonical == c || &self.expanded == c || &self.lexical == c)
    }
}

struct ActiveWatch {
    identity: WatchIdentity,
    engine: libfswatch::WatchEngine,
}

struct DrainingWatch {
    identity: WatchIdentity,
    cancel: WeakCancelSignal,
}

#[derive(Default)]
struct WatcherState {
    closed: bool,
    next_id: u64,
    watches: HashMap<u64, ActiveWatch>,
    /// Weak cancellation handles for subscriptions whose OS watcher already terminated
    /// while a `WatchStream` or JS callback pump may still hold unread batches or pending calls.
    draining: HashMap<u64, DrainingWatch>,
}

impl WatcherState {
    fn prune_draining(&mut self) {
        self.draining.retain(|_, entry| entry.cancel.is_alive());
    }
}

/// Cross-platform filesystem watcher with debouncing, `.gitignore` filtering,
/// and NSH `capabilities.fs.read` enforcement.
#[class]
pub struct FileWatcher {
    options: ResolvedWatchOptions,
    state: Arc<Mutex<WatcherState>>,
}

impl FileWatcher {
    fn start_watch_with_sink(
        &mut self,
        path: &str,
        sys: &System,
        sink: BatchSink,
    ) -> Result<(PathBuf, Stop, CancelSignal), WatcherError> {
        let watch_id = {
            let mut guard = self.state.lock().map_err(|_| WatcherError::Io {
                message: "watcher state lock poisoned".to_owned(),
                code: "EIO",
            })?;
            if guard.closed {
                return Err(WatcherError::Closed);
            }
            guard.prune_draining();
            guard.next_id += 1;
            guard.next_id
        };

        let target = authorize_watch_path(path, sys)?;
        let canonical_path = target.canonical_path.clone();
        let identity = WatchIdentity {
            requested: target.requested.clone(),
            lexical: target.lexical_path.clone(),
            expanded: target.expanded_path.clone(),
            canonical: target.canonical_path.clone(),
        };
        let policy = Arc::new(NshPathPolicy::from_system(sys));
        let cancel = CancelSignal::new();

        let term_state = self.state.clone();
        let term_cancel = cancel.downgrade();
        let on_terminated: Box<dyn FnOnce() + Send> = Box::new(move || {
            let removed = term_state.lock().ok().and_then(|mut guard| {
                let active = guard.watches.remove(&watch_id)?;
                if term_cancel.has_other_holders() {
                    guard.draining.insert(
                        watch_id,
                        DrainingWatch {
                            identity: active.identity.clone(),
                            cancel: term_cancel.clone(),
                        },
                    );
                }
                Some(active)
            });
            if let Some(active) = removed {
                active.engine.mark_terminated();
                drop(active);
            }
        });

        let engine = libfswatch::WatchEngine::start_with_callbacks(
            target,
            self.options.clone(),
            policy,
            sink,
            cancel.clone(),
            Some(on_terminated),
        )?;

        {
            let mut guard = self.state.lock().map_err(|_| WatcherError::Io {
                message: "watcher state lock poisoned".to_owned(),
                code: "EIO",
            })?;
            if guard.closed {
                drop(guard);
                drop(engine);
                return Err(WatcherError::Closed);
            }
            if engine.is_terminated() {
                if cancel.downgrade().is_alive() {
                    guard.draining.insert(
                        watch_id,
                        DrainingWatch {
                            identity,
                            cancel: cancel.downgrade(),
                        },
                    );
                }
            } else {
                guard.watches.insert(watch_id, ActiveWatch { identity, engine });
            }
        }

        let state = self.state.clone();
        let stop_cancel = cancel.downgrade();
        let stop = Stop::new(move || {
            stop_cancel.cancel();
            let removed = state.lock().ok().and_then(|mut guard| {
                guard.draining.remove(&watch_id);
                guard.watches.remove(&watch_id)
            });
            if let Some(mut active) = removed {
                active.engine.stop();
            }
        });
        Ok((canonical_path, stop, cancel))
    }

    /// Starts watching `path` and returns a Rust channel receiver paired with its [`Stop`] handle.
    pub fn watch_channel(
        &mut self,
        path: &str,
        sys: &System,
    ) -> Result<(mpsc::UnboundedReceiver<Vec<FileEvent>>, Stop), WatcherError> {
        let (tx, rx) = mpsc::unbounded_channel::<Vec<FileEvent>>();
        let (_, stop, _) = self.start_watch_with_sink(path, sys, BatchSink::Unbounded(tx))?;
        Ok((rx, stop))
    }

    /// Starts watching `path` and returns a cancellation-aware bounded [`WatchStream`] paired with
    /// its [`Stop`] handle so stopping, unwatching, or closing suppresses queued batches and slow
    /// consumers coalesce overflowed batches into a single [`libfswatch::WatchEventKind::Rescan`].
    pub fn watch_stream(&mut self, path: &str, sys: &System) -> Result<(WatchStream, Stop), WatcherError> {
        let (tx, rx) = mpsc::channel::<Vec<FileEvent>>(JS_DELIVERY_QUEUE_CAPACITY);
        let overflow_rescan = Arc::new(AtomicBool::new(false));
        let sink = BatchSink::Bounded {
            tx,
            overflow_rescan: overflow_rescan.clone(),
        };
        let (canonical_path, stop, cancel) = self.start_watch_with_sink(path, sys, sink)?;
        Ok((WatchStream::from_parts(rx, overflow_rescan, canonical_path, cancel), stop))
    }
}

#[class]
impl FileWatcher {
    /// Creates a new `FileWatcher` with optional configuration.
    pub fn new(options: Option<WatchOptions>, _sys: System) -> Result<Self, JsError> {
        let resolved = ResolvedWatchOptions::from_options(options);
        // Validate globs eagerly so malformed patterns fail at construction.
        WatchFilter::new(
            PathBuf::new(),
            resolved.respect_gitignore,
            &resolved.ignore_patterns,
            &resolved.include_patterns,
        )
        .map_err(JsError::from)?;

        Ok(Self {
            options: resolved,
            state: Arc::new(Mutex::new(WatcherState::default())),
        })
    }

    /// Starts watching `path` and invokes `listener` on the engine thread with debounced event batches.
    pub fn watch(
        &mut self,
        path: String,
        listener: Callback<WatchCallbackBatch>,
        cx: CallCx<'_>,
        sys: System,
    ) -> Result<Stop, JsError> {
        let (mut stream, base_stop) = self.watch_stream(&path, &sys).map_err(JsError::from)?;
        let cancel_flag = stream.cancel_flag();
        let task_slot: Rc<RefCell<Option<Spawned<()>>>> = Rc::new(RefCell::new(None));
        let setup_slot = Rc::clone(&task_slot);
        // Hand the long-lived delivery loop off from `CallCx::start` to `nsh_core::element::spawn`
        // so `cx.start` completes immediately and `EngineControl::flush` can report `idle = true`.
        cx.start(async move {
            if cancel_flag.load(Ordering::SeqCst) {
                return;
            }
            let clear_slot = Rc::clone(&setup_slot);
            let spawned = spawn(async move {
                while let Some(batch) = stream.recv().await {
                    let call = listener.call_async(WatchCallbackBatch::new(batch, cancel_flag.clone()));
                    if stream.race_cancel(call).await.is_none() {
                        break;
                    }
                }
                let _ = clear_slot.borrow_mut().take();
            });
            *setup_slot.borrow_mut() = Some(spawned);
        });
        Ok(Stop::new(move || {
            drop(base_stop);
            if let Some(spawned) = task_slot.borrow_mut().take() {
                spawned.cancel();
            }
        }))
    }

    /// Stops all active watches matching `path`, resolving NSH path placeholders such as `${dataDir}`.
    pub fn unwatch(&mut self, path: String, sys: System) -> Result<(), JsError> {
        let lexical = resolve_lexical_watch_path(&path, &sys);
        let expanded = resolve_without_following_leaf(&path, &sys);
        let canonical = resolve_watch_path(&path, &sys);
        let mut removed = Vec::new();
        {
            let mut guard = self
                .state
                .lock()
                .map_err(|_| JsError::Error("watcher state lock poisoned".to_owned()))?;
            guard.prune_draining();

            let active_ids: Vec<u64> = guard
                .watches
                .iter()
                .filter(|(_, w)| {
                    w.identity
                        .matches(&path, lexical.as_ref(), expanded.as_ref(), canonical.as_ref())
                })
                .map(|(id, _)| *id)
                .collect();
            for id in active_ids {
                if let Some(active) = guard.watches.remove(&id) {
                    active.engine.mark_stopped();
                    removed.push(active);
                }
            }

            let draining_ids: Vec<u64> = guard
                .draining
                .iter()
                .filter(|(_, d)| {
                    d.identity
                        .matches(&path, lexical.as_ref(), expanded.as_ref(), canonical.as_ref())
                })
                .map(|(id, _)| *id)
                .collect();
            for id in draining_ids {
                if let Some(draining) = guard.draining.remove(&id) {
                    draining.cancel.cancel();
                }
            }
        }
        for mut active in removed {
            active.engine.stop();
        }
        Ok(())
    }

    /// Stops all active watches and closes this watcher permanently.
    pub fn close(&mut self) {
        let removed: Vec<ActiveWatch> = {
            let Ok(mut guard) = self.state.lock() else {
                return;
            };
            guard.closed = true;
            for (_, draining) in guard.draining.drain() {
                draining.cancel.cancel();
            }
            guard
                .watches
                .drain()
                .map(|(_, w)| {
                    w.engine.mark_stopped();
                    w
                })
                .collect()
        };
        for mut active in removed {
            active.engine.stop();
        }
    }

    /// Returns whether this watcher has been closed.
    #[getter]
    pub fn is_closed(&self) -> bool {
        self.state.lock().map(|g| g.closed).unwrap_or(true)
    }

    /// Returns the list of currently watched paths.
    #[getter]
    pub fn watched_paths(&self) -> Vec<String> {
        let Ok(guard) = self.state.lock() else {
            return Vec::new();
        };
        guard
            .watches
            .values()
            .map(|w| w.identity.requested.clone())
            .collect()
    }
}

impl Drop for FileWatcher {
    fn drop(&mut self) {
        self.close();
    }
}

/// Convenience module exports for `nsh-file-watcher`.
#[module]
pub struct FileWatcherModule;

#[module(flat)]
impl FileWatcherModule {
    /// Watches `path` with optional configuration and invokes `listener` with debounced event batches.
    pub fn watch(
        path: String,
        options: Option<WatchOptions>,
        listener: Callback<WatchCallbackBatch>,
        cx: CallCx<'_>,
        sys: System,
    ) -> Result<Stop, JsError> {
        let mut watcher = FileWatcher::new(options, sys.clone())?;
        let inner_stop = watcher.watch(path, listener, cx, sys)?;
        let watcher_holder = Arc::new(Mutex::new(Some(watcher)));
        Ok(Stop::new(move || {
            drop(inner_stop);
            if let Ok(mut guard) = watcher_holder.lock()
                && let Some(mut w) = guard.take()
            {
                w.close();
            }
        }))
    }
}
