import { useCallback, useEffect, useState } from 'react';
import { api, type PipelineSummary, type Run } from '../api';
import { Link, navigate } from '../router';
import {
  Empty,
  ErrorBox,
  fmtDuration,
  fmtNum,
  fmtTime,
  Icon,
  PageHeader,
  relTime,
  runDuration,
  Spinner,
  StatusBadge,
  useInterval,
} from '../ui';

const STATUSES = ['queued', 'running', 'succeeded', 'failed', 'cancelled'];

export function RunsPage({ search }: { search: string }) {
  const params = new URLSearchParams(search);
  const pipeline = params.get('pipeline') ?? '';
  const status = params.get('status') ?? '';
  const [runs, setRuns] = useState<Run[] | null>(null);
  const [pipelines, setPipelines] = useState<PipelineSummary[]>([]);
  const [error, setError] = useState<unknown>(null);
  const [, tick] = useState(0);

  const load = useCallback(() => {
    api.runs({ pipeline, status, limit: 200 }).then(
      (r) => {
        setRuns(r);
        setError(null);
      },
      setError,
    );
  }, [pipeline, status]);
  useEffect(() => {
    setRuns(null);
    load();
  }, [load]);
  useEffect(() => {
    api.pipelines().then(setPipelines, () => {});
  }, []);

  const active = !!runs?.some((r) => r.status === 'queued' || r.status === 'running');
  useInterval(load, 2000, active);
  // Keep "x s ago" and running durations moving.
  useInterval(useCallback(() => tick((n) => n + 1), []), 1000, active);

  const setFilter = (k: string, v: string) => {
    const p = new URLSearchParams(search);
    if (v) p.set(k, v);
    else p.delete(k);
    const s = p.toString();
    navigate(`/runs${s ? `?${s}` : ''}`, { replace: true });
  };

  return (
    <div className="page">
      <PageHeader
        title="Runs"
        subtitle={
          <>
            Newest first.{' '}
            {active ? (
              <span className="live">
                <span className="live-dot" /> refreshing every 2 s
              </span>
            ) : null}
          </>
        }
      >
        <select className="select" value={pipeline} onChange={(e) => setFilter('pipeline', e.target.value)} aria-label="Pipeline">
          <option value="">All pipelines</option>
          {pipelines.map((p) => (
            <option key={p.name} value={p.name}>
              {p.name}
            </option>
          ))}
          {pipeline && !pipelines.some((p) => p.name === pipeline) ? <option value={pipeline}>{pipeline}</option> : null}
        </select>
        <select className="select" value={status} onChange={(e) => setFilter('status', e.target.value)} aria-label="Status">
          <option value="">Any status</option>
          {STATUSES.map((s) => (
            <option key={s} value={s}>
              {s}
            </option>
          ))}
        </select>
        <button className="btn btn-secondary btn-md" onClick={load} title="Refresh">
          <Icon name="refresh" />
        </button>
      </PageHeader>
      <ErrorBox error={error} />
      {!runs ? (
        <Spinner />
      ) : runs.length === 0 ? (
        <div className="card">
          <Empty icon="runs" title={pipeline || status ? 'No runs match these filters' : 'No runs yet'}>
            Start a run from the pipelines list or the editor; scheduled runs appear here too.
          </Empty>
        </div>
      ) : (
        <div className="card">
          <table className="table">
            <thead>
              <tr>
                <th>Run</th>
                <th>Pipeline</th>
                <th className="num">Version</th>
                <th>Status</th>
                <th>Trigger</th>
                <th>Started</th>
                <th className="num">Duration</th>
                <th className="num">Rows</th>
              </tr>
            </thead>
            <tbody>
              {runs.map((r) => (
                <tr key={r.id} className="clickable" onClick={() => navigate(`/runs/${r.id}`)}>
                  <td>
                    <Link to={`/runs/${r.id}`} className="strong" onClick={(e) => e.stopPropagation()}>
                      #{r.id}
                    </Link>
                  </td>
                  <td className="mono">{r.pipeline}</td>
                  <td className="num">
                    <span className="version">v{r.version}</span>
                  </td>
                  <td>
                    <StatusBadge status={r.status} />
                  </td>
                  <td>
                    <span className="trigger">{r.trigger}</span>
                    <span className="muted small"> · {r.created_by}</span>
                  </td>
                  <td title={fmtTime(r.started_at ?? r.created_at)}>
                    {r.started_at ? relTime(r.started_at) : <span className="muted">queued {relTime(r.created_at)}</span>}
                  </td>
                  <td className="num">{fmtDuration(runDuration(r))}</td>
                  <td className="num">{fmtNum(r.rows)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
