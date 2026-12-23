# Real-Time Data Analytics Dashboard (learning prototype)

> **Status: incomplete learning prototype — simulated data only.** This is
> not an enterprise or production-ready analytics product. The backend
> generates fake streaming data in memory, and the frontend source is not
> committed to this repository (see below), so the app does not run as
> checked in.

## What is actually in this repo

- `server.ts` — a single Express server with **in-memory state and random
  data generators** (`Math.random()` throughout). Endpoints:
  `/api/stream/data`, `/api/stream/status`, `/api/stream/toggle`,
  `/api/etl/raw-dataset`, `/api/etl/run`, `/api/gemini/analyze`.
  The "stream" is generated ecommerce/infrastructure/SaaS-style events;
  counters such as total data points processed are simulated values, not
  measured throughput.
- A simple ETL-style transformation over the generated dataset (impute
  missing values, drop duplicates, filter outliers, parse dates) in
  `/api/etl/run`.
- Optional Gemini analysis endpoint (`@google/genai`), active only when
  `GEMINI_API_KEY` is set; no ML model is trained or served here.
- `real-time-data-analytics-dashboard.zip` — a committed archive that
  appears to contain the frontend. The `src/` directory itself is **not**
  in the repo, while `index.html` loads `/src/main.tsx`, so a fresh clone
  cannot build or run the UI without extracting that zip first.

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
  react-markdown (frontend — source only inside the zip)
- Express 4 + `tsx` dev server, esbuild server bundle
- `@google/genai` (optional), `dotenv`

## Run locally (after restoring the frontend)

```bash
# 1. Extract real-time-data-analytics-dashboard.zip so src/ exists
npm install
npm run dev      # tsx server.ts — port 3000
```

Other scripts: `npm run build`, `npm start`, `npm run lint`
(`tsc --noEmit`). Copy `.env.example` to `.env` and set `GEMINI_API_KEY`
only if you want the Gemini endpoint; never commit `.env`.

## Limitations

- All data is simulated; no metric shown by this app reflects a real
  system, dataset, or model, so no accuracy/performance claims apply.
- Frontend source missing from version control (zip only), no persistence,
  no auth, no tests, no deployment configuration.
- Kept as a learning/portfolio exploration of dashboard and streaming UI
  concepts. If the frontend source is not restored properly, this repo is
  a candidate for archiving.
