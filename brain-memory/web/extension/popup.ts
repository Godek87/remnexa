import { object, origins } from "./protocol";
const host = document.querySelector<HTMLSelectElement>("#origin")!;
const enabled = document.querySelector<HTMLInputElement>("#enabled")!;
const report = document.querySelector<HTMLElement>("#status")!;
for (const value of origins) {
  const option = document.createElement("option");
  option.value = value;
  option.textContent = value;
  host.append(option);
}
async function run(type: string): Promise<void> {
  try {
    const result = object(
      await chrome.runtime.sendMessage({
        type,
        enabled: enabled.checked,
        origin: host.value,
      }),
    );
    if (result.error) {
      report.textContent = String(result.error);
      return;
    }
    host.value = String(result.origin);
    enabled.checked = result.enabled === true;
    report.textContent = `${enabled.checked ? "Enabled" : "Paused"} · ${result.pending} waiting · ${result.accepted} acknowledged · ${result.dropped} discarded\n${result.problem ?? "Current host permissions apply."}`;
  } catch {
    report.textContent = "Worker unavailable. Reload the extension and retry.";
  }
}
document.querySelector("#apply")!.addEventListener("click", () => {
  void run("configure");
});
document.querySelector("#sync")!.addEventListener("click", () => {
  void run("sync");
});
document.querySelector("#refresh")!.addEventListener("click", () => {
  void run("status");
});
void run("status");
