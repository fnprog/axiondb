# AxionDB documentation

Astro Starlight documentation site for AxionDB. The built site is served under
`/axiondb/docs/` and merged into the landing website artifact by the GitHub Pages workflow.

```sh
npm install
npm run dev      # http://localhost:4321/axiondb/docs/
npm run build    # outputs static site to dist/
npm run preview
```

## Source layout

- `src/content/docs/index.mdx` — splash landing page
- `src/content/docs/start/` — quickstart and installation/deployment
- `src/content/docs/guides/` — feature guides
- `src/content/docs/reference/` — status, architecture, CLI, security/license
- `src/styles/custom.css` — Starlight theme overrides (warm paper / moss palette)
- `src/assets/logo.svg`, `public/favicon.svg` — brand mark

The exhaustive engineering reference lives in `../docs/*.md` and is linked from the
guides. Keep this site user-facing and keep the alpha positioning and limitations honest.
