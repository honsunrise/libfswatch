import process from "process";
import { expect, open, test } from "nsh/test";

const hostPlatform =
  process.platform === "macos" || process.platform === "windows" || process.platform === "linux"
    ? process.platform
    : "linux";

test("watches workspace directory, receives live create/modify events, and stops cleanly", async () => {
  const app = await open("./App.tsx", { platform: hostPlatform });

  try {
    await app.press("Start Watching");
    await app.waitUntil(() => app.texts().some((line) => line.startsWith("Watching:")), {
      timeout: 10_000,
    });

    await app.press("Create Sample File");
    await app.waitUntil(
      () => app.texts().some((line) => line.startsWith("Observed demo.txt (")),
      { timeout: 10_000 },
    );
    expect(app.texts().some((line) => line.includes("demo.txt"))).toBe(true);

    const countBeforeModify = Number(
      app
        .texts()
        .find((line) => line.includes("Total events:"))
        ?.match(/Total events:\s*(\d+)/)?.[1] ?? "0",
    );

    await app.press("Modify Sample File");
    await app.waitFor("text:Modified sample file (rev 2)", { timeout: 10_000 });
    await app.waitUntil(
      () => {
        const line = app.texts().find((t) => t.includes("Total events:"));
        const count = Number(line?.match(/Total events:\s*(\d+)/)?.[1] ?? "0");
        return count > countBeforeModify;
      },
      { timeout: 10_000 },
    );
  } finally {
    await app.press("Stop Watching");
    await app.waitFor("text:Watcher stopped", { timeout: 5_000 });
  }
});
