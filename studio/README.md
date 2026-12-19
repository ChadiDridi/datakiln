# Datakiln Studio

The web UI of Datakiln: a pipeline editor (React Flow canvas), runs, schedules, the lakehouse
catalog, a SQL console and admin screens. It talks only to the server's REST API
([docs/api.md](../docs/api.md)), same origin, with a bearer token kept in `localStorage`.

Stack: Vite, React 18, TypeScript, [@xyflow/react](https://reactflow.dev). Plain CSS, system
fonts, no CDN: everything is bundled, so it runs under the server's Content Security Policy.

## Build into the server

```sh
cd studio
npm ci
npm run build            # type-checks, then writes dist/ (index.html + assets/)
cd ..
cargo build --release -p datakiln --features studio   # embeds studio/dist
```

The server serves `dist/` at `/` and falls back to `index.html` for unknown paths, so the
client-side routes (`/pipelines/load_orders`, `/runs/42`, ...) work on reload.

## Develop

```sh
DATAKILN_ADMIN_PASSWORD=dev-pass datakiln serve --data-dir ./dev-data --bind 127.0.0.1:17071
cd studio && npm run dev  # http://localhost:5173, /api is proxied to 127.0.0.1:17071
```

| Script | |
|---|---|
| `npm run dev` | Vite dev server with the `/api` proxy |
| `npm run build` | `tsc --noEmit`, then the production bundle in `dist/` |
| `npm run typecheck` | `tsc --noEmit` |
| `npm run screenshots -- <out-dir>` | PNGs of every screen against a running server (below) |

## Screenshots

`scripts/screenshots.mjs` logs in with headless Chrome (puppeteer-core) and saves a PNG of
each screen, including the editor after Validate and a port preview:

```sh
DATAKILN_URL=http://127.0.0.1:17071 DATAKILN_USER=admin DATAKILN_PASSWORD=dev-pass \
DATAKILN_PIPELINE=load_orders node scripts/screenshots.mjs ./screenshots
```

Other variables: `CHROME` (default `/usr/bin/google-chrome`), `SHOT_WIDTH` / `SHOT_HEIGHT`
(default 1440x900), `SHOT_SCALE` (device pixel ratio), `SHOT_MUTATE=1` to also save and run
the pipeline from the editor. The script exits with 1 if the browser logged an error.

## Layout of the code

| Path | |
|---|---|
| `src/api.ts` | typed API client, session storage, role checks |
| `src/spec.ts` | pure pipeline-spec helpers: ports per step type, input references, rename/delete propagation, auto-layout |
| `src/editor/` | canvas, step node, palette, side panel, preview drawer |
| `src/pages/` | one file per screen |
| `src/router.tsx` | a tiny history router with an unsaved-changes guard |

Notes:

- Saving from the editor sends the spec as JSON (`{"spec": ...}`); the server stores it as
  YAML again, so comments of a pipeline written by hand in YAML are not kept.
- Saving also pins every step's canvas position in `layout`, so the graph reopens as it was.
