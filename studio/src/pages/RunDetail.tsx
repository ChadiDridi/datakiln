import { useCallback, useEffect, useState } from 'react';
import { api, can, type LogLine, type Run } from '../api';
import { useAuth } from '../auth';
import { Link } from '../router';
import {
  Button,
  Empty,
  ErrorBox,
  fmtDuration,
  fmtNum,
  fmtTime,
  Icon,
  Spinner,
  StatusBadge,
  errorText,
  runDuration,
  useInterval,
  useToast,
} from '../ui';

export function RunDetailPage({ id }: { id: number }) {
  const { user } = useAuth();
  const toast = useToast();
  const [run, setRun] = useState<Run | null>(null);
  const [logs, setLogs] = useState<LogLine[]>([]);
  const [error, setError] = useState<unknown>(null);
  const [, tick] = useState(0);

  const load = useCallback(() => {
    api.run(id).then(setRun, setError);
    api.runLogs(id).then(setLogs, () => {});
  }, [id]);
  useEffect(load, [load]);
  const active = run?.status === 'queued' || run?.status === 'running';
  useInterval(load, 2000, active);
  useInterval(useCallback(() => tick((n) => n + 1), []), 1000, active);

  const cancel = async () => {
    try {
      const r = await api.cancelRun(id);
      setRun(r);
      toast('info', r.status === 'running' ? `Stopping run #${id}: it stops before committing anything.` : `Run #${id} cancelled.`);
    } catch (e) {
      toast('error', errorText(e));
    }
  };

  if (error && !run) {
    return (
      <div className="page">
        <Link to="/runs" className="back-link">
          <Icon name="back" size={14} /> Runs
        </Link>
        <ErrorBox error={error} />
      </div>
    );
  }
  if (!run) return <Spinner />;

  const sinks = run.report?.sinks ?? [];
  const sources = run.report?.sources ?? [];
  // Show file paths relative to their common directory (usually the data root).
  const prefix = commonDir([
    ...sinks.map((s) => s.target),
    ...sources.filter((s) => s.dataset.kind === 'file').map((s) => s.dataset.name),
  ]);
  const rel = (p: string) => (prefix && p.startsWith(prefix) ? p.slice(prefix.length) : p);
  const params = run.params && Object.keys(run.params).length ? run.params : null;
  const rejected = sinks.filter((s) => s.rejects).reduce((a, s) => a + s.rows, 0);
  const dropped = (run.report?.dropped ?? []).reduce((a, d) => a + d.rows, 0);

  return (
    <div className="page">
      <Link to="/runs" className="back-link">
        <Icon name="back" size={14} /> Runs
      </Link>
      <div className="page-header">
        <div>
          <h1 className="run-title">
            Run #{run.id}
            <StatusBadge status={run.status} />
          </h1>
          <p className="subtitle">
            <Link to={`/pipelines/${encodeURIComponent(run.pipeline)}`} className="mono">
              {run.pipeline}
            </Link>{' '}
            <span className="version">v{run.version}</span> · {run.trigger} by {run.created_by}
          </p>
        </div>
        <div className="page-actions">
          {active && can(user, 'editor') ? (
            <Button variant="danger" icon="x" onClick={cancel} disabled={run.cancel_requested}>
              {run.status === 'running' ? (run.cancel_requested ? 'Stopping…' : 'Stop run') : 'Cancel run'}
            </Button>
          ) : null}
        </div>
      </div>

      <div className="kpis">
        <Kpi label="Queued" value={fmtTime(run.created_at)} />
        <Kpi label="Started" value={fmtTime(run.started_at)} />
        <Kpi label="Finished" value={fmtTime(run.finished_at)} />
        <Kpi label="Duration" value={fmtDuration(runDuration(run))} />
        <Kpi label="Rows written" value={fmtNum(run.rows)} />
        {run.report ? (
          <>
            <Kpi label="Accepted" value={fmtNum(sinks.filter((s) => !s.rejects).reduce((a, s) => a + s.rows, 0))} />
            <Kpi label="Rejected" value={fmtNum(rejected)} tone={rejected > 0 ? 'warn' : undefined} />
            <Kpi label="Dropped" value={fmtNum(dropped)} tone={dropped > 0 ? 'warn' : undefined} />
          </>
        ) : null}
      </div>

      {run.error ? (
        <div className="alert alert-error run-error">
          <Icon name="warning" />
          <div className="alert-body">
            <b>Run failed</b>
            <pre>{run.error}</pre>
          </div>
        </div>
      ) : null}

      <div className="grid-2">
        <div className="card">
          <div className="card-head">
            <h2>Sinks</h2>
            {run.report?.millis !== undefined ? <span className="muted small">{fmtDuration(run.report.millis)} in total</span> : null}
          </div>
          {sinks.length === 0 ? (
            <Empty icon="sink" title={active ? 'Waiting for the run to finish' : 'No sink report'}>
              {active ? 'Each sink reports its rows and time when the run commits.' : 'This run wrote nothing.'}
            </Empty>
          ) : (
            <table className="table">
              {prefix ? (
                <caption className="table-caption">
                  Targets under <span className="mono">{prefix}</span>
                </caption>
              ) : null}
              <thead>
                <tr>
                  <th>Step</th>
                  <th>Target</th>
                  <th className="num">Rows</th>
                  <th className="num">Time</th>
                </tr>
              </thead>
              <tbody>
                {sinks.map((s) => (
                  <tr key={s.step}>
                    <td className="mono strong">
                      {s.step}
                      {s.rejects ? <span className="tag tag-warn">rejects</span> : null}
                    </td>
                    <td className="mono small target" title={s.target}>
                      {rel(s.target)}
                    </td>
                    <td className="num">{fmtNum(s.rows)}</td>
                    <td className="num">{fmtDuration(s.millis)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
        <div className="card">
          <div className="card-head">
            <h2>Parameters</h2>
          </div>
          {params ? (
            <table className="table">
              <tbody>
                {Object.entries(params).map(([k, v]) => (
                  <tr key={k}>
                    <td className="mono strong">{k}</td>
                    <td className="mono">{typeof v === 'string' ? v : JSON.stringify(v)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          ) : (
            <div className="muted pad">Defaults from the pipeline spec.</div>
          )}
          {sources.length ? (
            <>
              <div className="card-head card-head-sub">
                <h2>Read</h2>
              </div>
              <table className="table">
                <tbody>
                  {sources.map((s) => (
                    <tr key={s.step}>
                      <td className="mono strong">{s.step}</td>
                      <td className="mono small target" title={datasetId(s.dataset)}>
                        <span className={`tag tag-${s.dataset.kind}`}>{s.dataset.kind}</span>
                        {s.dataset.connection ? `${s.dataset.connection}/` : ''}
                        {s.dataset.kind === 'file' ? rel(s.dataset.name) : s.dataset.name}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </>
          ) : null}
          {(run.report?.dropped ?? []).filter((d) => d.rows > 0).map((d) => (
            <div key={d.step} className="pad small muted">
              <Icon name="warning" size={13} /> Step <span className="mono">{d.step}</span> dropped {fmtNum(d.rows)} {d.rows === 1 ? 'row' : 'rows'}
              (on_error: drop)
            </div>
          ))}
          {run.report?.run_id ? (
            <div className="pad small muted">
              Engine run id <span className="mono">{run.report.run_id}</span>
            </div>
          ) : null}
        </div>
      </div>

      <div className="card">
        <div className="card-head">
          <h2>Logs</h2>
          {active ? (
            <span className="live">
              <span className="live-dot" /> live
            </span>
          ) : null}
        </div>
        {logs.length === 0 ? (
          <div className="muted pad">{active ? 'Waiting for the worker…' : 'No log lines.'}</div>
        ) : (
          <div className="logs">
            {logs.map((l, i) => (
              <div key={i} className={`log log-${l.level}`}>
                <span className="log-ts">{fmtTime(l.ts).slice(11)}</span>
                <span className="log-level">{l.level}</span>
                <span className="log-msg">{l.message}</span>
              </div>
            ))}
          </div>
        )}
      </div>
    </div>
  );
}

function datasetId(d: { kind: string; connection?: string; name: string }) {
  return d.connection ? `${d.kind}:${d.connection}/${d.name}` : `${d.kind}:${d.name}`;
}

function Kpi({ label, value, tone }: { label: string; value: string; tone?: 'warn' }) {
  return (
    <div className={`kpi ${tone ? `kpi-${tone}` : ''}`}>
      <div className="kpi-label">{label}</div>
      <div className="kpi-value">{value}</div>
    </div>
  );
}

function commonDir(paths: string[]): string {
  if (paths.length < 2) return '';
  let p = paths[0];
  for (const x of paths) while (!x.startsWith(p)) p = p.slice(0, -1);
  const i = p.lastIndexOf('/');
  return i > 0 ? p.slice(0, i + 1) : '';
}
