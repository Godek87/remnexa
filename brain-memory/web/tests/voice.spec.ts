import { test, expect, type BrowserContext, type Page } from "@playwright/test";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";

const origin = "http://127.0.0.1:8823";
async function signIn(context: BrowserContext, member = "alice") {
  const response = await context.request.post("/api/session", {
    headers: { Origin: origin },
    data: { member },
  });
  expect(response.ok()).toBeTruthy();
  return response.json() as Promise<{ epoch: string; csrf: string }>;
}
async function voice(page: Page) {
  await page.goto("/");
  await page.getByRole("button", { name: "Voice notes", exact: true }).click();
}
async function submit(page: Page) {
  await page
    .getByRole("button", { name: "Save original & queue transcript" })
    .click();
  await expect(page.getByText("ASR: queued", { exact: true })).toBeVisible();
}
async function process(page: Page) {
  await page.getByRole("button", { name: "Process queued audio" }).click();
  await expect(page.getByText("ASR: completed", { exact: true })).toBeVisible({
    timeout: 25000,
  });
  await expect(
    page.getByRole("heading", { name: "Transcript · revision 1" }),
  ).toBeVisible();
}

test("V06 uploaded audio runs real ASR, plays exact original, corrects, searches and reloads", async ({
  page,
  context,
}) => {
  const session = await signIn(context);
  const errors: string[] = [];
  page.on("pageerror", (e) => errors.push(e.message));
  let identifier = "",
    lose = true;
  await page.route("**/api/voice/*/chunks/*", async (route) => {
    identifier = new URL(route.request().url()).pathname.split("/")[3]!;
    if (lose) {
      lose = false;
      await route.fetch();
      return route.abort();
    }
    return route.continue();
  });
  await voice(page);
  const fixture = resolve("../tests/fixtures/speech/english.wav");
  await page.getByLabel("Audio file").setInputFiles(fixture);
  await page
    .getByRole("button", { name: "Save original & queue transcript" })
    .click();
  await expect(page.getByRole("alert")).toBeVisible();
  await page.getByRole("button", { name: "Retry original upload" }).click();
  await expect(page.getByText("ASR: queued", { exact: true })).toBeVisible();
  await process(page);
  await expect(page.locator(".voice-segment")).toContainText([
    /customer approved/i,
  ]);
  const original = await context.request.get(
    `/api/voice/${identifier}/audio?epoch=${session.epoch}`,
  );
  expect(original.ok()).toBeTruthy();
  expect(await original.body()).toEqual(readFileSync(fixture));
  await page
    .getByRole("button", { name: "Play segment 1", exact: true })
    .click();
  await expect
    .poll(() =>
      page.locator("audio").evaluate((a: HTMLAudioElement) => a.currentTime),
    )
    .toBeGreaterThan(0.1);
  await page
    .getByRole("button", { name: "Correct transcript", exact: true })
    .click();
  await page
    .getByLabel("Correct segment 1", { exact: true })
    .fill("Customer correction: delivery moved to Saturday.");
  await page
    .getByRole("button", { name: "Save correction as new revision" })
    .click();
  await expect(
    page.getByRole("heading", { name: "Transcript · revision 2" }),
  ).toBeVisible();
  await page.getByLabel("Words to find").fill("Saturday");
  await page.getByRole("button", { name: "Search words" }).click();
  await expect(page.locator(".voice-search-hit")).toHaveCount(1);
  await page.locator(".voice-search-hit").click();
  await expect(
    page.getByRole("heading", { name: "Transcript · revision 2" }),
  ).toBeVisible();
  await page.reload();
  await page.getByRole("button", { name: "Voice notes", exact: true }).click();
  await page.locator(".voice-library button").last().click();
  await expect(
    page.getByRole("heading", { name: "Transcript · revision 2" }),
  ).toBeVisible();
  await page.getByLabel("Read version").fill("1");
  await page.getByRole("button", { name: "Open revision" }).click();
  await expect(page.locator(".voice-transcript")).not.toContainText("Saturday");
  const bob = await signIn(context, "bob");
  expect(
    (
      await context.request.get(
        `/api/voice/${identifier}/audio?epoch=${bob.epoch}`,
      )
    ).status(),
  ).toBe(403);
  expect(
    (
      await context.request.get(
        `/api/voice/${identifier}/audio?epoch=${session.epoch}`,
      )
    ).status(),
  ).toBe(403);
  await voice(page);
  await expect(page.getByText("No saved recordings yet.")).toBeVisible();
  expect(errors).toEqual([]);
  await page.setViewportSize({ width: 390, height: 844 });
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(390);
});

test("V06 explicit browser microphone produces real WebM and local transcript", async ({
  page,
  context,
}, testInfo) => {
  await signIn(context);
  await context.grantPermissions(["microphone"]);
  await voice(page);
  await page.getByRole("button", { name: "Record voice", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Stop recording" }),
  ).toBeVisible();
  // Real recording wall time, using a synthetic WAV as Chrome's microphone device.
  await expect(page.getByText(/Recording · [7-9]s/)).toBeVisible({
    timeout: 12000,
  });
  await page.getByRole("button", { name: "Stop recording" }).click();
  await expect(
    page.getByText("Microphone recording.webm", { exact: true }),
  ).toBeVisible();
  await submit(page);
  await process(page);
  await expect(page.locator(".voice-transcript")).toContainText(
    /customer|delivery|report/i,
  );
  const body = await page.locator(".voice-transcript").innerText();
  await testInfo.attach("real-browser-webm-transcript.txt", {
    body,
    contentType: "text/plain",
  });
  await page
    .getByRole("button", { name: "Play segment 1", exact: true })
    .click();
  await expect
    .poll(() =>
      page.locator("audio").evaluate((a: HTMLAudioElement) => a.currentTime),
    )
    .toBeGreaterThan(0.1);
});

test("V07 actual denied microphone permission and malformed media stay explicit", async ({
  page,
  context,
}) => {
  await signIn(context);
  await context.grantPermissions([]);
  await voice(page);
  await page.getByRole("button", { name: "Record voice", exact: true }).click();
  await expect(page.getByRole("alert")).toContainText(
    "Microphone permission denied",
  );
  await expect(
    page.getByRole("button", { name: "Save original & queue transcript" }),
  ).toBeDisabled();
  await page.getByLabel("Audio file").setInputFiles({
    name: "invalid.wav",
    mimeType: "audio/wav",
    buffer: Buffer.from("RIFF-invalid-audio-container"),
  });
  await submit(page);
  await page.getByRole("button", { name: "Process queued audio" }).click();
  await expect(page.getByText("ASR: failed", { exact: true })).toBeVisible({
    timeout: 15000,
  });
  await expect(
    page.getByRole("heading", { name: /Transcript · revision/ }),
  ).toHaveCount(0);
  await expect(page.getByText(/Original bytes verified/)).toBeVisible();
});

test("V07 interruption and session logout release microphone and discard unsubmitted capture", async ({
  page,
  context,
}) => {
  await signIn(context);
  await context.grantPermissions(["microphone"]);
  await page.addInitScript(() => {
    const original = navigator.mediaDevices.getUserMedia.bind(
      navigator.mediaDevices,
    );
    navigator.mediaDevices.getUserMedia = async (constraints) => {
      const stream = await original(constraints);
      (window as unknown as { voiceStream: MediaStream }).voiceStream = stream;
      return stream;
    };
  });
  await voice(page);
  await page.getByRole("button", { name: "Record voice", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Stop recording" }),
  ).toBeVisible();
  await page.evaluate(() => {
    const stream = (window as unknown as { voiceStream: MediaStream })
      .voiceStream;
    const track = stream.getTracks()[0]!;
    track.stop();
    track.dispatchEvent(new Event("ended"));
  });
  await expect(page.getByRole("alert")).toContainText("interrupted");
  await expect(
    page.getByRole("button", { name: "Save original & queue transcript" }),
  ).toBeDisabled();
  await page.getByRole("button", { name: "Record voice", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Stop recording" }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Sign out", exact: true }).click();
  await expect
    .poll(() =>
      page.evaluate(() =>
        (window as unknown as { voiceStream: MediaStream }).voiceStream
          .getTracks()
          .every((t) => t.readyState === "ended"),
      ),
    )
    .toBeTruthy();
  await expect(page.getByRole("region", { name: "Voice memory" })).toHaveCount(
    0,
  );
});
