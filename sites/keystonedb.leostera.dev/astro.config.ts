import { defineConfig } from 'astro/config';
import tailwindcss from '@tailwindcss/vite';
import nimbus, {
  defineConfig as defineNimbusConfig,
} from '@cloudflare/nimbus-docs';
import { tableScroll } from '@cloudflare/nimbus-docs/markdown';
import react from '@astrojs/react';

const nimbusConfig = defineNimbusConfig({
  site: 'https://keystonedb.leostera.dev',
  title: 'KeystoneDB',
  description:
    'An edge database built on Cloudflare Durable Objects. Instant per-tenant databases, live sharding, and zero idle compute.',
  locale: 'en',
  github: 'https://github.com/leostera/keystonedb',
  editPattern:
    'https://github.com/leostera/keystonedb/edit/main/sites/keystonedb.leostera.dev/{path}',
  socialImageAlt: 'KeystoneDB documentation preview',
  sidebar: {
    items: [
      {
        label: 'Get Started',
        items: [
          'docs/get-started/introduction',
          'docs/get-started/quickstart',
          'docs/get-started/faq',
        ],
      },
      {
        label: 'Architecture & Guides',
        items: [
          'docs/design/overview',
          'docs/design/splits-and-routing',
          'docs/design/ttl-and-watch',
          'docs/design/secondary-indexes',
          'docs/design/consistency-and-scans',
          'docs/design/data-model',
          'docs/design/caching',
          'docs/design/jurisdictions',
          'docs/design/formal-verification',
        ],
      },
      {
        label: 'Operations',
        items: [
          'docs/operations/configuration',
          'docs/operations/errors',
          'docs/operations/benchmarks',
          'docs/operations/changelog',
        ],
      },
    ],
  },
});

export default defineConfig({
  output: 'static',
  outDir: './dist-site',
  vite: {
    plugins: [tailwindcss()],
  },
  prefetch: {
    prefetchAll: true,
    defaultStrategy: 'hover',
  },
  integrations: [
    // The walkthrough renders the diagram from a plain client script, outside
    // an island, where fast refresh has no preamble to attach to.
    react({ exclude: ['**/src/kit/architecture/**'] }),
    nimbus(nimbusConfig, {
      rules: {
        'nimbus/frontmatter-shape': 'error',
        'nimbus/internal-link': 'error',
      },
      markdown: {
        hastPlugins: [tableScroll()],
        componentMap: {
          ArchitectureWalkthrough: {
            revision: 'architecture-walkthrough-v2',
            render: ({ children }) => children,
          },
        },
        features: { headingAttributes: true },
      },
    }),
  ],
});
