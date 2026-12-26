# AxionDB website

Landing site for AxionDB, built with Astro, Tailwind CSS v4, and React islands.

```sh
npm install
npm run dev      # http://localhost:4321/axiondb/
npm run build    # outputs static site to dist/
npm run preview  # preview the production build
```

The documentation site lives separately in `../docs-site/` (Astro Starlight, base
`/axiondb/docs`). The GitHub Pages workflow builds both apps, then copies the docs
build into `website/dist/docs/` so they deploy as one site. If Actions is unavailable,
`../scripts/deploy_pages.sh` builds both and force-pushes the combined output to the
`gh-pages` branch (which Pages is currently configured to serve):

- Landing page: <https://fnprog.github.io/axiondb/>
- Documentation: <https://fnprog.github.io/axiondb/docs/>

Source layout:

- `src/pages/index.astro` — one-page landing/editorial layout
- `src/components/` — header/footer plus React islands (`SimTerminal`,
  `CommandDeck`, `ProfileComposer`)
- `src/styles/global.css` — Tailwind v4 theme, fonts, paper/grid/ink styling
- `public/` — favicon, social image, `.nojekyll`

Keep claims honest: AxionDB is alpha / developer-preview software. Copy changes should
match the repository README, `docs-site`, and `docs/*.md` limitations.
