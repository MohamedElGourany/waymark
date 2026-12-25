import { fileURLToPath } from "node:url";
import { defineConfig } from "vitest/config";

export default defineConfig({
  // The examples import the package by its name. In tests that means the source.
  resolve: { alias: { waymark: fileURLToPath(new URL("src/index.ts", import.meta.url)) } },
});
