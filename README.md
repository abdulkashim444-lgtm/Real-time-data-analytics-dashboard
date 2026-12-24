# Real-Time Data Analytics Dashboard (learning prototype)

> **Status: runnable learning prototype — simulated data only.** This is
> not an enterprise or production-ready analytics product. The backend
> generates fake streaming data in memory; no metric shown reflects a real
> system, dataset, or measured throughput.

## What is actually in this repo

- `src/` — a minimal committed React frontend (`src/main.tsx`,
  `src/App.tsx`, `src/index.css`), recreated to match the endpoints in
  `server.ts` and labelled "SIMULATED DATA" in the UI. `index.html` loads
  `/src/main.tsx`, which now exists, so a fresh clone can build and run.
- `server.ts` — a single Express server with **in-memory state and random
  data generators** (`Math.random()` throughout). Endpoints:
  `/api/stream/data`, `/api/stream/status`, `/api/stream/toggle`,
  `/api/etl/raw-dataset`, `/api/etl/run`, `/api/gemini/analyze`.
  The "stream" is generated ecommerce/infrastructure/SaaS-style events;
  counters such as total data points processed are simulated values, not
  measured throughput.
- A simple ETL-style transformation over the generated dataset (impute
  missing values, drop duplicates, filter outliers, parse dates) in
  `/api/etl/run`. It is plain TypeScript in `server.ts`, not Python/Pandas.
- Optional Gemini analysis endpoint (`@google/genai`), active only when
  `GEMINI_API_KEY` is set; without a key it returns an error — nothing is
  faked. No ML model is trained or served here.
- `real-time-data-analytics-dashboard.zip` — a legacy committed archive
  from before the frontend source was committed. It is **not needed to run
  the app** anymore. It has been left in place (not extracted or deleted)
  pending the owner's decision: compare/restore the original frontend from
  it, or delete it now that `src/` is committed.

## What it does not include

An earlier version of this README described a "billion-dollar SaaS-level",
production-ready platform. None of the following are in this repository:

- FastAPI, PostgreSQL, Redis, Docker, Nginx, Kubernetes, or CI/CD
- Forecasting/churn models, anomaly detection, or a trained AI assistant
- Multi-tenancy, JWT/MFA/RBAC authentication, or user management
- PDF/Excel reporting, Slack/Teams/SMS alerting, maps/Sankey/3D views
- Auto-scaling, high availability, or any real data source

## Tech stack (as in `package.json`)

- React 19 + TypeScript, Vite 6, Tailwind CSS 4, Recharts, Motion, Lucide,
  react-markdown (declared dependencies; the minimal committed frontend
  uses React + plain CSS)
- Express 4 + `tsx` dev server, esbuild server bundle
- `@google/genai` (optional), `dotenv`

## Run locally

```bash
npm install
npm run dev      # tsx server.ts — http://localhost:3000
```

Other scripts: `npm run build`, `npm start`, `npm run lint`
(`tsc --noEmit`). Copy `.env.example` to `.env` and set `GEMINI_API_KEY`
only if you want the Gemini endpoint; never commit `.env`.

## Limitations

- All data is simulated; no accuracy/performance claims apply.
- No persistence, no auth, no tests, no deployment configuration.
- The committed frontend is a minimal recreation matching the server API,
  not the original richer UI that may be inside the legacy zip.
- Kept as a learning/portfolio exploration of dashboard and streaming UI
  concepts.
