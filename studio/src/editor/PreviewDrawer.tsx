import type { PreviewResult } from '../api';
import { DataTable, Icon, Spinner, errorText } from '../ui';

export interface PreviewState {
  port: string;
  loading: boolean;
  result?: PreviewResult;
  error?: unknown;
}

export function PreviewDrawer({ state, onClose, onRefresh }: { state: PreviewState; onClose: () => void; onRefresh: () => void }) {
  const r = state.result;
  const reject = state.port.endsWith('.reject');
  return (
    <div className="drawer">
      <div className="drawer-head">
        <div className="drawer-title">
          <Icon name="eye" />
          Preview
          <span className={`port-chip ${reject ? 'reject' : ''}`}>{state.port}</span>
          {r?.rows && r.columns ? (
            <span className="muted small">
              {r.rows.length} row{r.rows.length === 1 ? '' : 's'} · {r.columns.length} columns
              {r.rows.length >= 100 ? ' · first 100 rows' : ''}
            </span>
          ) : null}
        </div>
        <div className="drawer-actions">
          <button className="icon-btn" onClick={onRefresh} title="Run the preview again" disabled={state.loading}>
            <Icon name="refresh" size={15} />
          </button>
          <button className="icon-btn" onClick={onClose} title="Close preview">
            <Icon name="x" size={15} />
          </button>
        </div>
      </div>
      <div className="drawer-body">
        {state.loading ? (
          <Spinner label="Running preview…" />
        ) : state.error ? (
          <div className="alert alert-error m">
            <Icon name="warning" />
            <div className="alert-body">{errorText(state.error)}</div>
          </div>
        ) : r?.error ? (
          <div className="alert alert-error m">
            <Icon name="warning" />
            <div className="alert-body">
              <b>{r.error}</b>
              <ul>
                {(r.diagnostics ?? []).map((d, i) => (
                  <li key={i}>
                    {d.step ? <code>{d.step}</code> : null} {d.message}
                  </li>
                ))}
              </ul>
            </div>
          </div>
        ) : r?.columns && r.columns.length ? (
          <DataTable columns={r.columns} rows={r.rows ?? []} />
        ) : (
          <div className="muted pad">No result: the port produced no rows.</div>
        )}
      </div>
    </div>
  );
}
