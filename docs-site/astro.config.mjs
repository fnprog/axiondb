import { defineConfig } from "astro/config";
import starlight from "@astrojs/starlight";

const base = "/axiondb/docs";

export default defineConfig({
  site: "https://fnprog.github.io",
  base,
  integrations: [
    starlight({
      title: "AxionDB Docs",
      description:
        "One database instead of six. Start embedded and add Postgres wire serving, search and vectors, offline-first sync, graph, analytics, and HA — zero migrations.",
      logo: {
        src: "./src/assets/logo.svg",
        alt: "AxionDB",
        replacesTitle: true,
      },
      social: [
        {
          icon: "github",
          label: "GitHub",
          href: "https://github.com/fnprog/axiondb",
        },
      ],
      editLink: {
        baseUrl: "https://github.com/fnprog/axiondb/edit/main/docs-site/",
      },
      customCss: ["./src/styles/custom.css"],
      head: [
        {
          tag: "link",
          attrs: {
            rel: "icon",
            type: "image/svg+xml",
            href: `${base}/favicon.svg`,
          },
        },
        {
          tag: "meta",
          attrs: { name: "theme-color", content: "#050505" },
        },
        {
          tag: "script",
          content:
            "try{localStorage.setItem('starlight-theme','dark')}catch{};document.documentElement.dataset.theme='dark';",
        },
      ],
      sidebar: [
        {
          label: "Start here",
          items: [
            { label: "Quickstart", slug: "start/quickstart" },
            { label: "Installation & deployment", slug: "start/install" },
          ],
        },
        {
          label: "Guides",
          items: [
            { label: "SQL & protocols", slug: "guides/sql" },
            { label: "Server & security", slug: "guides/server" },
            { label: "Search, vectors & hybrid queries", slug: "guides/search" },
            { label: "Graph & SQL/PGQ", slug: "guides/graph" },
            { label: "Analytics, hybrid & lakehouse", slug: "guides/analytics" },
            { label: "Local-first sync", slug: "guides/sync" },
            { label: "HA, backup & DR", slug: "guides/ha-backup" },
            { label: "Compiler, manifest & advisor", slug: "guides/compiler" },
          ],
        },
        {
          label: "Reference",
          items: [
            { label: "Status & limitations", slug: "reference/status" },
            { label: "Architecture", slug: "reference/architecture" },
            { label: "CLI & configuration", slug: "reference/cli" },
            { label: "Security, community & license", slug: "reference/security" },
          ],
        },
      ],
    }),
  ],
});
