import { defineConfig } from "vite-plus";

export default defineConfig({
  fmt: {
    ignorePatterns: ["packages/*/dist/**", "worker/.cloudflare/**", "sites/**"],
  },
  lint: {
    ignorePatterns: ["packages/*/dist/**", "worker/.cloudflare/**", "sites/**"],
    options: {
      typeAware: true,
      typeCheck: true,
    },
  },
});
