import { defineConfig } from "vite-plus";

export default defineConfig({
  fmt: {
    ignorePatterns: ["packages/*/dist/**", "worker/.cloudflare/**"],
  },
  lint: {
    ignorePatterns: ["packages/*/dist/**", "worker/.cloudflare/**"],
    options: {
      typeAware: true,
      typeCheck: true,
    },
  },
});
