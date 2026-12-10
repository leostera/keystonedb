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
        label: 'Start here',
        items: [
          'index',
          'get-started/introduction',
          'get-started/quickstart',
          'get-started/faq',
        ],
      },
      {
        label: 'Architecture & guides',
        items: [
          'design/overview',
          'design/splits-and-routing',
          'design/secondary-indexes',
          'design/consistency-and-scans',
          'design/data-model',
          'design/caching',
          'design/jurisdictions',
          'design/formal-verification',
        ],
      },
      {
        label: 'Operations',
        items: [
          'operations/configuration',
          'operations/errors',
          'operations/benchmarks',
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
