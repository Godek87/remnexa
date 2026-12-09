import { build } from "vite";
import { mkdir, copyFile } from "node:fs/promises";
import { resolve } from "node:path";
const out = resolve("dist/extension");
await mkdir(out, { recursive: true });
for (const name of ["worker", "content", "popup"]) {
  await build({
    configFile: false,
    build: {
      outDir: out,
      emptyOutDir: false,
      lib: {
        entry: `extension/${name}.ts`,
        formats: [name === "content" ? "iife" : "es"],
        name: "BrainMemoryExtension",
        fileName: () => `${name}.js`,
      },
      minify: true,
    },
  });
}
for (const name of ["manifest.json", "popup.html", "popup.css"])
  await copyFile(resolve("extension", name), resolve(out, name));
