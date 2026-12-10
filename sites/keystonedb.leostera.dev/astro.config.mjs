import mdx from "@astrojs/mdx";
import react from "@astrojs/react";
import starlight from "@astrojs/starlight";
import { defineConfig } from "astro/config";

export default defineConfig({
  site: "https://keystonedb.leostera.dev",
  outDir: "./dist-site",
  integrations: [
    starlight({
      title: "KeystoneDB",
      description:
        "An edge database built on Cloudflare Durable Objects. Instant per-tenant databases, live sharding, and zero idle compute.",
      logo: {
        src: "./public/keystonedb.svg",
        alt: "KeystoneDB",
      },
      favicon: "/keystonedb.svg",
      social: [
        {
          icon: "github",
          label: "GitHub",
          href: "https://github.com/leostera/keystonedb",
        },
      ],
      editLink: {
        baseUrl:
          "https://github.com/leostera/keystonedb/edit/main/sites/keystonedb.leostera.dev/",
      },
      customCss: [
        "@fontsource/inter/400.css",
        "@fontsource/inter/500.css",
        "@fontsource/inter/600.css",
        "@fontsource/inter/700.css",
        "@fontsource/jetbrains-mono/400.css",
        "@fontsource/jetbrains-mono/500.css",
        "./src/styles/starlight-keystone.css",
      ],
      sidebar: [
        {
          label: "Get Started",
          items: [
            { slug: "docs/get-started/introduction" },
            { slug: "docs/get-started/quickstart" },
            { slug: "docs/get-started/faq" },
          ],
        },
        {
          label: "Design",
          items: [
            { slug: "docs/design/overview" },
            { slug: "docs/design/data-model" },
            { slug: "docs/design/splits-and-routing" },
            { slug: "docs/design/consistency-and-scans" },
            { slug: "docs/design/secondary-indexes" },
            { slug: "docs/design/caching" },
            { slug: "docs/design/jurisdictions" },
            { slug: "docs/design/formal-verification" },
          ],
        },
        {
          label: "Operations",
          items: [
            { slug: "docs/operations/configuration" },
            { slug: "docs/operations/errors" },
            { slug: "docs/operations/benchmarks" },
          ],
        },
      ],
    }),
    mdx(),
    react(),
  ],
});
