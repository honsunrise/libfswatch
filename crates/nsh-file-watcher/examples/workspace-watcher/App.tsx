import { mkdir, writeFile } from "fs/promises";
import process from "process";
import { cleanup, mount, Scroll, signal, Text, View } from "nsh";
import { Window } from "nsh/desktop";
import { type FileEvent, FileWatcher } from "nsh-file-watcher";

const WATCH_ROOT = process.dataDir ? "${dataDir}" : "${pluginDir}/workspace";
const SAMPLE_FILE = `${WATCH_ROOT}/demo.txt`;
const MAX_LOG_ENTRIES = 12;

function basenameOf(filePath: string): string {
  const parts = filePath.split(/[\\/]/);
  return parts[parts.length - 1] || filePath;
}

function formatError(err: unknown): string {
  if (err && typeof err === "object") {
    const code = "code" in err ? String((err as { code?: unknown }).code ?? "") : "";
    const message = "message" in err ? String((err as { message?: unknown }).message ?? err) : String(err);
    return code ? `[${code}] ${message}` : message;
  }
  return String(err);
}

function ActionButton(props: { label: string; primary?: boolean; onPress: () => void }) {
  const baseClass = props.primary
    ? "rounded-md bg-primary px-4 py-2 active:bg-primary/90"
    : "rounded-md border border-border bg-secondary px-4 py-2";
  const textClass = props.primary ? "text-primary-foreground" : "text-secondary-foreground";
  return (
    <View role="button" onPress={props.onPress} class={baseClass}>
      <Text class={textClass}>{props.label}</Text>
    </View>
  );
}

function App() {
  const status = signal("Idle — start watching to receive live filesystem events");
  const watching = signal(false);
  const eventCount = signal(0);
  const lastDemoEvent = signal("No demo.txt events yet");
  const recentEvents = signal<string[]>([]);
  const revision = signal(0);

  let activeWatcher: FileWatcher | null = null;
  let stopWatch: (() => void) | null = null;

  const stopActiveWatch = () => {
    const stop = stopWatch;
    stopWatch = null;
    stop?.();

    const watcher = activeWatcher;
    activeWatcher = null;
    watcher?.close();
  };

  cleanup(() => {
    stopActiveWatch();
  });

  const ensureWatchDir = async () => {
    try {
      await mkdir(WATCH_ROOT, { recursive: true });
    } catch (err) {
      const code = err && typeof err === "object" && "code" in err ? String((err as { code?: unknown }).code) : "";
      if (code !== "EEXIST") {
        throw err;
      }
    }
  };

  const startWatching = async () => {
    try {
      stopActiveWatch();
      await ensureWatchDir();

      const watcher = new FileWatcher({
        recursive: true,
        debounceMs: 50,
        respectGitignore: true,
      });

      const stop = watcher.watch(WATCH_ROOT, (events: FileEvent[]) => {
        if (events.length === 0) {
          return;
        }
        const formatted: string[] = [];
        for (const ev of events) {
          const joinedPaths = ev.paths.join(", ");
          formatted.push(`[${ev.kind}] ${joinedPaths}`);
          if (ev.paths.some((p) => basenameOf(p) === "demo.txt")) {
            lastDemoEvent.set(`Observed demo.txt (${ev.kind})`);
          }
        }
        eventCount.set(eventCount() + events.length);
        recentEvents.set([...formatted, ...recentEvents()].slice(0, MAX_LOG_ENTRIES));
      });

      activeWatcher = watcher;
      stopWatch = stop;
      watching.set(true);
      status.set(`Watching: ${WATCH_ROOT} (${watcher.watchedPaths.length} active)`);
    } catch (err) {
      watching.set(false);
      status.set(`Watch failed: ${formatError(err)}`);
    }
  };

  const createSampleFile = async () => {
    try {
      await ensureWatchDir();
      revision.set(1);
      await writeFile(SAMPLE_FILE, "Created by nsh-file-watcher example (rev 1)\n");
      status.set(`Created sample file: ${SAMPLE_FILE}`);
    } catch (err) {
      status.set(`Create failed: ${formatError(err)}`);
    }
  };

  const modifySampleFile = async () => {
    try {
      await ensureWatchDir();
      const nextRev = revision() + 1;
      revision.set(nextRev);
      await writeFile(SAMPLE_FILE, `Modified by nsh-file-watcher example (rev ${nextRev})\n`);
      status.set(`Modified sample file (rev ${nextRev})`);
    } catch (err) {
      status.set(`Modify failed: ${formatError(err)}`);
    }
  };

  const stopWatching = () => {
    stopActiveWatch();
    watching.set(false);
    status.set("Watcher stopped");
  };

  return (
    <Scroll class="flex-1 bg-background">
      <View class="p-6 gap-4">
        <Text class="text-2xl font-semibold text-foreground">Workspace File Watcher</Text>
        <Text class="text-sm text-muted-foreground">
          {`Target root: ${WATCH_ROOT} · Active: ${String(watching())} · Total events: ${eventCount()}`}
        </Text>

        <View class="flex-row flex-wrap gap-3">
          <ActionButton label="Start Watching" primary onPress={() => void startWatching()} />
          <ActionButton label="Create Sample File" onPress={() => void createSampleFile()} />
          <ActionButton label="Modify Sample File" onPress={() => void modifySampleFile()} />
          <ActionButton label="Stop Watching" onPress={stopWatching} />
        </View>

        <View class="gap-1 rounded-md border border-border bg-card p-4">
          <Text class="text-sm font-medium text-foreground">{status()}</Text>
          <Text class="text-sm font-semibold text-foreground">{lastDemoEvent()}</Text>
        </View>

        <View class="gap-1 rounded-md border border-border bg-card p-4">
          <Text class="text-sm font-medium text-foreground">Recent Events</Text>
          {recentEvents().length === 0 ? (
            <Text class="text-xs text-muted-foreground">No filesystem events recorded yet</Text>
          ) : (
            recentEvents().map((line) => <Text class="text-xs text-muted-foreground">{line}</Text>)
          )}
        </View>
      </View>
    </Scroll>
  );
}

mount(() => (
  <Window id="main" title="nsh-file-watcher Example" width={720} height={540}>
    {App}
  </Window>
));
