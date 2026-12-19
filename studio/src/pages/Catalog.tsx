import { useEffect, useState } from 'react';
import { api, can, type Catalog, type Commit } from '../api';
import { useAuth } from '../auth';
import { Link, navigate } from '../router';
import { Empty, ErrorBox, fmtNum, fmtTime, Icon, PageHeader, relTime, Spinner } from '../ui';

export function CatalogPage({ search }: { search: string }) {
  const { user } = useAuth();
  const [cat, setCat] = useState<Catalog | null>(null);
  const [error, setError] = useState<unknown>(null);
  const selected = new URLSearchParams(search).get('table');

  useEffect(() => {
    api.catalog().then(setCat, setError);
  }, []);

  const table = cat?.tables.find((t) => t.name === selected) ?? null;
  const pick = (name: string) => navigate(`/catalog?table=${encodeURIComponent(name)}`, { replace: true });

  // Default to the first table so the page is never half empty.
  useEffect(() => {
    if (cat && !selected && cat.tables.length) pick(cat.tables[0].name);
  }, [cat, selected]);

  return (
    <div className="page">
      <PageHeader
        title="Catalog"
        subtitle={cat ? <>Lakehouse (Delta) tables in <span className="mono">{cat.warehouse}</span></> : 'Lakehouse (Delta) tables'}
      />
      <ErrorBox error={error} />
      {!cat ? (
        <Spinner />
      ) : cat.tables.length === 0 ? (
        <div className="card">
          <Empty icon="catalog" title="No lakehouse tables yet">
            Tables appear here after a pipeline with a <code>sink.lakehouse</code> step runs.
          </Empty>
        </div>
      ) : (
        <div className="catalog">
          <div className="card catalog-list">
            {cat.tables.map((t) => {
              const [schema, name] = t.name.includes('.') ? t.name.split('.', 2) : ['', t.name];
              return (
                <button key={t.name} className={`catalog-item ${t.name === selected ? 'active' : ''}`} onClick={() => pick(t.name)}>
                  <Icon name="table" />
                  <span className="catalog-item-name">
                    {schema ? <span className="muted">{schema}.</span> : null}
                    <span className="strong">{name}</span>
                  </span>
                  <span className="catalog-item-meta">
                    {t.columns.length} cols · <span className="version">v{t.version}</span>
                  </span>
                </button>
              );
            })}
          </div>
          {table ? (
            <TableDetail name={table.name} version={table.version} columns={table.columns} canQuery={can(user, 'editor')} />
          ) : (
            <div className="card">
              <Empty icon="table" title="Select a table">Its columns and commit history are shown here.</Empty>
            </div>
          )}
        </div>
      )}
    </div>
  );
}

function TableDetail({ name, version, columns, canQuery }: { name: string; version: number; columns: Catalog['tables'][number]['columns']; canQuery: boolean }) {
  const [history, setHistory] = useState<Commit[] | null>(null);
  const [error, setError] = useState<unknown>(null);
  useEffect(() => {
    setHistory(null);
    setError(null);
    api.tableHistory(name).then(setHistory, setError);
  }, [name]);

  return (
    <div className="catalog-detail">
      <div className="card">
        <div className="card-head">
          <h2 className="mono">{name}</h2>
          <div className="cell-row">
            <span className="version">version {version}</span>
            {canQuery ? (
              <Link className="btn btn-secondary btn-sm" to={`/sql?q=${encodeURIComponent(`SELECT * FROM ${name} LIMIT 100`)}`}>
                <Icon name="sql" size={14} /> Query
              </Link>
            ) : null}
          </div>
        </div>
        <table className="table">
          <thead>
            <tr>
              <th>Column</th>
              <th>Type</th>
              <th>Nullable</th>
            </tr>
          </thead>
          <tbody>
            {columns.map((c) => (
              <tr key={c.name}>
                <td className="mono strong">{c.name}</td>
                <td>
                  <span className="col-type">{c.data_type}</span>
                </td>
                <td className="muted">{c.nullable ? 'yes' : 'no'}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className="card">
        <div className="card-head">
          <h2>History</h2>
          <span className="muted small">Delta commits, newest first</span>
        </div>
        <ErrorBox error={error} />
        {!history && !error ? (
          <Spinner />
        ) : history && history.length === 0 ? (
          <div className="muted pad">No commits.</div>
        ) : history ? (
          <table className="table">
            <thead>
              <tr>
                <th className="num">Version</th>
                <th>When</th>
                <th>Operation</th>
                <th>Parameters</th>
                <th className="num">Rows added</th>
                <th className="num">Files +/−</th>
              </tr>
            </thead>
            <tbody>
              {history.map((c, i) => {
                const v = typeof c.version === 'number' ? c.version : version - i;
                const m = (c.operationMetrics ?? {}) as Record<string, unknown>;
                const ts = typeof c.timestamp === 'number' ? new Date(c.timestamp).toISOString() : null;
                return (
                  <tr key={i}>
                    <td className="num">
                      <span className="version">v{v}</span>
                    </td>
                    <td title={fmtTime(ts)}>{relTime(ts)}</td>
                    <td>
                      <span className="pill pill-neutral">{String(c.operation ?? '?')}</span>
                    </td>
                    <td className="mono small">
                      {Object.entries(c.operationParameters ?? {})
                        .map(([k, x]) => `${k}=${typeof x === 'string' ? x : JSON.stringify(x)}`)
                        .join(', ') || '—'}
                    </td>
                    <td className="num">{fmtNum(num(m.num_added_rows ?? m.num_output_rows ?? m.num_target_rows_inserted))}</td>
                    <td className="num">
                      {m.num_added_files !== undefined || m.num_removed_files !== undefined
                        ? `+${num(m.num_added_files) ?? 0} / −${num(m.num_removed_files) ?? 0}`
                        : '—'}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        ) : null}
      </div>
    </div>
  );
}

function num(v: unknown): number | null {
  return typeof v === 'number' ? v : typeof v === 'string' && v !== '' && !Number.isNaN(Number(v)) ? Number(v) : null;
}
