import { useCallback, useEffect, useMemo, useState } from 'react';

/**
 * Minimal honest frontend for server.ts.
 *
 * All data shown here is SIMULATED: the Express server generates random
 * in-memory events (ecommerce / infrastructure / SaaS-style). Nothing here
 * reflects a real system, dataset, or measured throughput.
 */

type DatasetType = 'infrastructure' | 'ecommerce' | 'saas_events';
type Row = Record<string, unknown>;

interface StreamStatus {
  isStreamingActive: boolean;
  streamingDatasetType: DatasetType;
  totalDataPointsProcessed: number;
  streamSize: number;
}

interface EtlResult {
  metrics: Record<string, number>;
  logs: string[];
  transformedData: Row[];
}

const DATASETS: { value: DatasetType; label: string }[] = [
  { value: 'infrastructure', label: 'Infrastructure (simulated)' },
  { value: 'ecommerce', label: 'Ecommerce (simulated)' },
  { value: 'saas_events', label: 'SaaS events (simulated)' },
];

async function fetchJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, {
    headers: { 'Content-Type': 'application/json' },
    ...init,
  });
  const body = (await res.json().catch(() => ({}))) as T & { error?: string };
  if (!res.ok) throw new Error(body.error || `Request failed: ${res.status}`);
  return body;
}

export default function App() {
  const [status, setStatus] = useState<StreamStatus | null>(null);
  const [rows, setRows] = useState<Row[]>([]);
  const [dataset, setDataset] = useState<DatasetType>('infrastructure');
  const [error, setError] = useState<string>('');
  const [etl, setEtl] = useState<EtlResult | null>(null);
  const [etlBusy, setEtlBusy] = useState(false);
  const [gemini, setGemini] = useState<string>('');
  const [geminiBusy, setGeminiBusy] = useState(false);

  const refresh = useCallback(async () => {
    try {
      const [s, d] = await Promise.all([
        fetchJson<StreamStatus>('/api/stream/status'),
        fetchJson<{ datasetType: DatasetType; data: Row[] }>('/api/stream/data'),
      ]);
      setStatus(s);
      setDataset(s.streamingDatasetType);
      setRows(Array.isArray(d.data) ? d.data : []);
      setError('');
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Could not reach the server API.');
    }
  }, []);

  useEffect(() => {
    void refresh();
    const id = window.setInterval(() => void refresh(), 2000);
    return () => window.clearInterval(id);
  }, [refresh]);

  const toggleStream = async (active: boolean, nextDataset?: DatasetType) => {
    try {
      await fetchJson('/api/stream/toggle', {
        method: 'POST',
        body: JSON.stringify({ active, datasetType: nextDataset ?? dataset }),
      });
      await refresh();
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Toggle failed.');
    }
  };

  const runEtl = async () => {
    setEtlBusy(true);
    setEtl(null);
    try {
      const raw = await fetchJson<{ data: Row[] }>(
        `/api/etl/raw-dataset?type=${dataset}&size=200`,
      );
      const result = await fetchJson<EtlResult>('/api/etl/run', {
        method: 'POST',
        body: JSON.stringify({
          type: dataset,
          rawData: raw.data,
          config: {
            imputeMissing: true,
            dropDuplicates: true,
            filterOutliers: true,
            parseDates: true,
            validateConstraints: true,
          },
        }),
      });
      setEtl(result);
    } catch (e) {
      setError(e instanceof Error ? e.message : 'ETL run failed.');
    } finally {
      setEtlBusy(false);
    }
  };

  const askGemini = async () => {
    setGeminiBusy(true);
    setGemini('');
    try {
      const result = await fetchJson<{ text: string }>('/api/gemini/analyze', {
        method: 'POST',
        body: JSON.stringify({
          datasetType: dataset,
          summaryStats: {
            note: 'Simulated data only — generated in memory by server.ts',
            rowsInWindow: rows.length,
            totalDataPointsProcessed: status?.totalDataPointsProcessed ?? null,
            sample: rows.slice(-5),
          },
          queryType: 'anomalies',
        }),
      });
      setGemini(result.text);
    } catch (e) {
      setGemini(
        `Gemini analysis unavailable: ${
          e instanceof Error ? e.message : 'unknown error'
        } (set GEMINI_API_KEY in .env to enable it — see .env.example).`,
      );
    } finally {
      setGeminiBusy(false);
    }
  };

  const columns = useMemo(() => {
    const first = rows[rows.length - 1] ?? rows[0];
    return first ? Object.keys(first).slice(0, 8) : [];
  }, [rows]);
  const recent = useMemo(() => [...rows].slice(-12).reverse(), [rows]);

  return (
    <main className="wrap">
      <span className="badge">SIMULATED DATA — learning prototype, not a real system</span>
      <h1>Real-Time Data Analytics Dashboard</h1>
      <p className="muted">
        The Express server (<code>server.ts</code>) generates random in-memory
        events. Every number below is simulated — no real data source,
        persistence, auth, or measured throughput.
      </p>
      {error && <p className="error">{error}</p>}

      <div className="row">
        <label>
          Dataset{' '}
          <select
            value={dataset}
            onChange={(e) => {
              const next = e.target.value as DatasetType;
              setDataset(next);
              void toggleStream(status?.isStreamingActive ?? true, next);
            }}
          >
            {DATASETS.map((d) => (
              <option key={d.value} value={d.value}>
                {d.label}
              </option>
            ))}
          </select>
        </label>
        <button
          type="button"
          onClick={() => void toggleStream(!(status?.isStreamingActive ?? true))}
        >
          {status?.isStreamingActive ? 'Pause simulated stream' : 'Resume simulated stream'}
        </button>
        <button type="button" className="secondary" onClick={() => void refresh()}>
          Refresh now
        </button>
      </div>

      <section className="grid">
        <div className="card">
          <h3>Stream</h3>
          <div className="big">{status ? (status.isStreamingActive ? 'Running' : 'Paused') : '…'}</div>
          <p className="muted">Simulated generator state</p>
        </div>
        <div className="card">
          <h3>Rows in window</h3>
          <div className="big">{status?.streamSize ?? rows.length}</div>
          <p className="muted">In-memory window (max 100)</p>
        </div>
        <div className="card">
          <h3>Simulated points processed</h3>
          <div className="big">{status?.totalDataPointsProcessed?.toLocaleString() ?? '…'}</div>
          <p className="muted">Counter, not measured throughput</p>
        </div>
        <div className="card">
          <h3>Dataset</h3>
          <div className="big" style={{ fontSize: 20 }}>{dataset}</div>
          <p className="muted">Generated with Math.random()</p>
        </div>
      </section>

      <section className="card">
        <h2>Latest simulated events</h2>
        {recent.length === 0 ? (
          <p className="muted">No rows yet — is the server running? Start with <code>npm run dev</code>.</p>
        ) : (
          <div className="tablewrap">
            <table>
              <thead>
                <tr>{columns.map((c) => <th key={c}>{c}</th>)}</tr>
              </thead>
              <tbody>
                {recent.map((row, i) => (
                  <tr key={String(row.id ?? i)}>
                    {columns.map((c) => (
                      <td key={c}>
                        {c === 'timestamp' && typeof row[c] === 'number'
                          ? new Date(row[c] as number).toLocaleTimeString()
                          : String(row[c] ?? '—')}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <section className="card" style={{ marginTop: 14 }}>
        <h2>ETL-style cleanup (simulated dataset)</h2>
        <p className="muted">
          Fetches a generated raw dataset with injected nulls/duplicates/outliers
          from <code>/api/etl/raw-dataset</code>, then runs the in-server
          transformation in <code>/api/etl/run</code>. This is plain TypeScript
          in <code>server.ts</code>, not Python/Pandas.
        </p>
        <button type="button" disabled={etlBusy} onClick={() => void runEtl()}>
          {etlBusy ? 'Running…' : 'Run ETL on simulated data'}
        </button>
        {etl && (
          <>
            <div className="grid">
              {Object.entries(etl.metrics).map(([k, v]) => (
                <div className="card" key={k}>
                  <h3>{k}</h3>
                  <div className="big" style={{ fontSize: 22 }}>{v}</div>
                </div>
              ))}
            </div>
            <pre>{etl.logs.join('\n')}</pre>
          </>
        )}
      </section>

      <section className="card" style={{ marginTop: 14 }}>
        <h2>Optional Gemini analysis</h2>
        <p className="muted">
          Calls <code>/api/gemini/analyze</code>. Works only when{' '}
          <code>GEMINI_API_KEY</code> is set in your local <code>.env</code>;
          otherwise the server returns an error and nothing is faked.
        </p>
        <button type="button" disabled={geminiBusy} onClick={() => void askGemini()}>
          {geminiBusy ? 'Asking…' : 'Analyse simulated data with Gemini'}
        </button>
        {gemini && <pre>{gemini}</pre>}
      </section>
    </main>
  );
}
