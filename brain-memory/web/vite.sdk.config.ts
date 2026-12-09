import { defineConfig } from "vite";
export default defineConfig({
  build: {
    outDir: "dist/sdk",
    emptyOutDir: true,
    lib: {
      entry: "sdk/index.ts",
      formats: ["es"],
      fileName: () => "capture.js",
    },
    minify: true,
  },
});
