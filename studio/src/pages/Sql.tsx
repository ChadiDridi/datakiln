import { useEffect, useRef, useState } from 'react';
import { api, can, type CatalogTable, type SqlResult } from '../api';
import { useAuth } from '../auth';
import { Button, DataTable, Empty, Icon, PageHeader, errorText, fmtDuration } from '../ui';

const DRAFT_KEY = 'datakiln.sql';

export function SqlPage() {
  const { user } = useAuth();
  const initial = new URLSearchParams(location.search).get('q') ?? localStorage.getItem(DRAFT_KEY) ?? 'SELECT 1 AS answer';
  const [query, setQuery] = useState(initial);
  const [result, setResult] = useState<SqlResult | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [tables, setTables] = useState<CatalogTable[]>([]);
  const ref = useRef<HTMLTextAreaElement>(null);
  const allowed = can(user, 'editor');

  useEffect(() => {
    api.catalog().then((c) => setTables(c.tables), () => {});
  }, []);
  useEffect(() => localStorage.setItem(DRAFT_KEY, query), [query]);

  const run = async () => {
    const el = ref.current;
    // Run the selection if there is one, else the whole editor.
    const sel = el && el.selectionEnd > el.selectionStart ? query.slice(el.selectionStart, el.selectionEnd) : query;
    if (!sel.trim()) return;
    setBusy(true);
    setError(null);
    try {
      setResult(await api.sql(sel, 1000));
    } catch (e) {
      setResult(null);
      setError(errorText(e));
    } finally {
      setBusy(false);
    }
  };

  const insert = (text: string) => {
    const el = ref.current;
    if (!el) return setQuery((q) => q + text);
    const s = el.selectionStart;
    const next = query.slice(0, s) + text + query.slice(el.selectionEnd);
    setQuery(next);
    requestAnimationFrame(() => {
      el.focus();
      el.setSelectionRange(s + text.length, s + text.length);
    });
  };

  if (!allowed) {
    return (
      <div className="page">
        <PageHeader title="SQL" />
        <div className="card">
          <Empty icon="sql" title="Editor role required">Ask an administrator for the editor role to query lakehouse tables.</Empty>
        </div>
      </div>
    );
  }

  return (
    <div className="page page-fill">
      <PageHeader title="SQL" subtitle="Read-only queries over the lakehouse tables (DataFusion SQL). At most 1 000 rows are shown." />
      <div className="sql">
        <aside className="card sql-tables">
          <div className="card-head">
            <h2>Tables</h2>
          </div>
          {tables.length === 0 ? (
            <div className="muted small pad">No lakehouse tables yet.</div>
          ) : (
            tables.map((t) => (
              <details key={t.name} className="sql-table">
                <summary>
                  <Icon name="table" size={14} />
                  <span className="mono" onDoubleClick={() => insert(t.name)} title="Double-click to insert">
                    {t.name}
                  </span>
                </summary>
                {t.columns.map((c) => (
                  <button key={c.name} className="sql-col" onClick={() => insert(c.name)} title="Insert column name">
                    <span className="mono">{c.name}</span>
                    <span className="col-type">{c.data_type}</span>
                  </button>
                ))}
              </details>
            ))
          )}
        </aside>
        <div className="sql-main">
          <div className="card sql-editor">
            <textarea
              ref={ref}
              className="sql-input"
              spellCheck={false}
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              onKeyDown={(e) => {
                if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') {
                  e.preventDefault();
                  run();
                }
                if (e.key === 'Tab') {
                  e.preventDefault();
                  insert('  ');
                }
              }}
            />
            <div className="sql-bar">
              <span className="muted small">
                <kbd>Ctrl</kbd> + <kbd>Enter</kbd> runs the query (or the selected text)
              </span>
              <Button variant="primary" icon="play" onClick={run} busy={busy}>
                Run query
              </Button>
            </div>
          </div>
          <div className="card sql-result">
            {error ? (
              <div className="alert alert-error m">
                <Icon name="warning" />
                <div className="alert-body">
                  <pre>{error}</pre>
                </div>
              </div>
            ) : result ? (
              <>
                <div className="sql-result-head">
                  <span>
                    <b>{result.rows.length.toLocaleString('en-US')}</b> row{result.rows.length === 1 ? '' : 's'}
                    {result.rows.length >= 1000 ? ' (limit reached)' : ''}
                  </span>
                  <span className="muted">·</span>
                  <span className="muted">{fmtDuration(result.millis)}</span>
                </div>
                {result.columns.length ? (
                  <DataTable columns={result.columns} rows={result.rows} />
                ) : (
                  <div className="muted pad">The query returned no rows.</div>
                )}
              </>
            ) : (
              <Empty icon="table" title="No results yet">
                Write a query above and press Ctrl+Enter. Tables are named <code>schema.table</code>.
              </Empty>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
