import { cloudflare } from "@cloudflare/vite-plugin";
import { defineConfig } from "vite";

export default defineConfig({
  publicDir: "dist-site",
  plugins: [cloudflare()],
  build: {
    sourcemap: true,
    emptyOutDir: true,
  },
});
