import { resolve, join } from "node:path";
import { readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { defineConfig } from "@playwright/test";
// Complete synthetic utterance followed by silence; avoid Chrome looping a
// truncated second utterance into the seven-second microphone qualification.
const source = readFileSync(resolve("../tests/fixtures/speech/english.wav"));
let dataHeader = 12;
while (
  dataHeader + 8 <= source.length &&
  source.toString("ascii", dataHeader, dataHeader + 4) !== "data"
) {
  const size = source.readUInt32LE(dataHeader + 4);
  dataHeader += 8 + size + (size % 2);
}
if (dataHeader + 8 > source.length)
  throw new Error("PCM fixture lacks data chunk");
const samples = source.readUInt32LE(dataHeader + 4);
const silence = Buffer.alloc(16000 * 2 * 10);
const end = dataHeader + 8 + samples;
const microphone = Buffer.concat([
  source.subarray(0, end),
  silence,
  source.subarray(end),
]);
microphone.writeUInt32LE(microphone.length - 8, 4);
microphone.writeUInt32LE(samples + silence.length, dataHeader + 4);
const microphonePath = join(
  tmpdir(),
  `remnexa-synthetic-microphone-${process.pid}.wav`,
);
writeFileSync(microphonePath, microphone, { mode: 0o600 });
export default defineConfig({
  testDir: "./tests",
  timeout: 45000,
  fullyParallel: false,
  workers: 1,
  use: {
    baseURL: "http://127.0.0.1:8823",
    channel: "chrome",
    headless: true,
    launchOptions: {
      args: [
        "--use-fake-device-for-media-stream",
        `--use-file-for-fake-audio-capture=${microphonePath}`,
      ],
    },
    trace: "retain-on-failure",
    screenshot: "only-on-failure",
  },
  webServer: {
    command: "uv run --frozen --project .. python ../tests/capture_server.py",
    url: "http://127.0.0.1:8823/api/bootstrap",
    reuseExistingServer: false,
    timeout: 30000,
    gracefulShutdown: { signal: "SIGTERM", timeout: 5000 },
  },
});
