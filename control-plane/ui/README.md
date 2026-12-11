# FalkorDB Migrate Control Plane UI

This is the web UI for the control plane (see `../server`). It’s a Vite + React + TypeScript app.

## Features

- Tools list/details
- Configs management
  - Create/edit YAML or JSON configs
  - Syntax-highlighted config editor (Auto/YAML/JSON selector)
  - Four config viewer tabs: Config file, Extracted schema, Generated template, Graph visualization
  - Graph preview rendering using FalkorDB Canvas (derived from selected config mappings), with a 2D/3D toggle
  - Load config from a local `.yaml`/`.yml`/`.json` file
- Runs management (start/stop, history)
- Live log streaming (SSE)
- View run logs for completed runs (persisted)
- Metrics dashboard (overall + per-mapping counters per tool, from persisted snapshots)
- Metrics API integration (`/api/metrics` and `/api/metrics/:tool_id`)

## Development

From this directory:

```bash
npm install
npm run dev
```

Vite will print the local URL it picked (usually `http://localhost:5173`, but it may choose another port if it’s already in use).

## Build

```bash
npm run build
```

The production build outputs to `dist/`. The control plane server can be configured to serve that directory.

## Notes

- The UI has an “API key” button that stores the control plane API key in browser localStorage.
- The config editor uses CodeMirror for syntax highlighting.
- Graph visualization uses `@falkordb/canvas` and prefers config-derived mapping topology.
- Canvas is updated to `^0.4.1`, matching the canvas source in `FalkorDB/falkordb-ui` at the time of integration. The application imports the published package and its API types, rather than depending on a local checkout.
- The graph visualization tab has a 2D/3D toggle (`setDimension`); if 3D fails to load (e.g. no WebGL), the canvas falls back to 2D and the toggle reflects that automatically via `onDimensionChange`.

## Canvas integration tests

Install Chromium once with `npx playwright install chromium`, then run `npm run test:canvas`.
The tests build and serve the production UI, mock only the API responses, and exercise
the real canvas: graph data, node/edge pointer clicks and mapping popups, theme changes,
tab remounts, clearing/reloading, lazy-loaded 3D rendering, and fallback without WebGL.
