import { useCallback, useEffect, useState } from 'react';
import { api, can, type PipelineSummary } from '../api';
import { useAuth } from '../auth';
import { Link, navigate } from '../router';
import { isValidPipelineName } from '../spec';
import {
  Button,
  Empty,
  ErrorBox,
  Field,
  fmtTime,
  Modal,
  PageHeader,
  relTime,
  Spinner,
  StatusBadge,
  errorText,
  useToast,
} from '../ui';

export function PipelinesPage() {
  const { user } = useAuth();
  const toast = useToast();
  const [list, setList] = useState<PipelineSummary[] | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [creating, setCreating] = useState(false);
  const [starting, setStarting] = useState<string | null>(null);
  const [filter, setFilter] = useState('');
  const editor = can(user, 'editor');

  const load = useCallback(() => {
    api.pipelines().then(setList, setError);
  }, []);
  useEffect(load, [load]);

  const run = async (name: string) => {
    setStarting(name);
    try {
      const r = await api.startRun(name);
      toast(
        'success',
        <>
          Run <Link to={`/runs/${r.id}`}>#{r.id}</Link> of <b>{name}</b> queued.
        </>,
      );
      load();
    } catch (e) {
      toast('error', errorText(e));
    } finally {
      setStarting(null);
    }
  };

  const shown = (list ?? []).filter((p) => p.name.includes(filter.trim().toLowerCase()));

  return (
    <div className="page">
      <PageHeader title="Pipelines" subtitle="Versioned pipeline definitions. Open one to edit its graph.">
        {list && list.length > 0 ? (
          <input className="input search" placeholder="Filter by name…" value={filter} onChange={(e) => setFilter(e.target.value)} />
        ) : null}
        {editor ? (
          <Button variant="primary" icon="plus" onClick={() => setCreating(true)}>
            New pipeline
          </Button>
        ) : null}
      </PageHeader>
      <ErrorBox error={error} />
      {!list ? (
        <Spinner />
      ) : list.length === 0 ? (
        <div className="card">
          <Empty icon="pipelines" title="No pipelines yet">
            {editor
              ? 'Create one with “New pipeline”, or push YAML with the CLI or PUT /api/pipelines/{name}.'
              : 'Pipelines created by editors will appear here.'}
          </Empty>
        </div>
      ) : (
        <div className="card">
          <table className="table">
            <thead>
              <tr>
                <th>Name</th>
                <th className="num">Version</th>
                <th>Last updated</th>
                <th>Last run</th>
                <th className="actions" />
              </tr>
            </thead>
            <tbody>
              {shown.map((p) => (
                <tr key={p.name} className="clickable" onClick={() => navigate(`/pipelines/${encodeURIComponent(p.name)}`)}>
                  <td>
                    <span className="strong mono">{p.name}</span>
                  </td>
                  <td className="num">
                    <span className="version">v{p.version}</span>
                  </td>
                  <td>
                    <span title={fmtTime(p.updated_at)}>{relTime(p.updated_at)}</span>
                    <span className="muted"> by {p.updated_by}</span>
                  </td>
                  <td>
                    <div className="cell-row">
                      <StatusBadge status={p.last_run_status} />
                      {p.last_run_at ? (
                        <span className="muted small" title={fmtTime(p.last_run_at)}>
                          {relTime(p.last_run_at)}
                        </span>
                      ) : null}
                    </div>
                  </td>
                  <td className="actions" onClick={(e) => e.stopPropagation()}>
                    <Link className="btn btn-secondary btn-sm" to={`/runs?pipeline=${encodeURIComponent(p.name)}`}>
                      Runs
                    </Link>
                    <Link className="btn btn-secondary btn-sm" to={`/pipelines/${encodeURIComponent(p.name)}`}>
                      Open
                    </Link>
                    {editor ? (
                      <Button size="sm" variant="primary" icon="play" busy={starting === p.name} onClick={() => run(p.name)}>
                        Run
                      </Button>
                    ) : null}
                  </td>
                </tr>
              ))}
              {shown.length === 0 ? (
                <tr>
                  <td colSpan={5} className="muted center">
                    No pipeline matches “{filter}”.
                  </td>
                </tr>
              ) : null}
            </tbody>
          </table>
        </div>
      )}
      {creating ? <NewPipelineModal existing={(list ?? []).map((p) => p.name)} onClose={() => setCreating(false)} /> : null}
    </div>
  );
}

function NewPipelineModal({ existing, onClose }: { existing: string[]; onClose: () => void }) {
  const [name, setName] = useState('');
  const n = name.trim();
  const err = !n
    ? null
    : !isValidPipelineName(n)
      ? 'Use lowercase letters, digits, “_” and “-”, starting with a letter.'
      : existing.includes(n)
        ? 'A pipeline with this name already exists.'
        : null;
  const create = () => {
    if (!n || err) return;
    navigate(`/pipelines/${encodeURIComponent(n)}?new=1`);
  };
  return (
    <Modal
      title="New pipeline"
      onClose={onClose}
      footer={
        <>
          <Button variant="ghost" onClick={onClose}>
            Cancel
          </Button>
          <Button variant="primary" disabled={!n || !!err} onClick={create}>
            Create and open editor
          </Button>
        </>
      }
    >
      <form
        onSubmit={(e) => {
          e.preventDefault();
          create();
        }}
      >
        <Field label="Name" hint="Lowercase letters, digits, “_” and “-”. It cannot be changed later." error={err}>
          <input className="input mono" autoFocus placeholder="e.g. load_customers" value={name} onChange={(e) => setName(e.target.value)} />
        </Field>
        <p className="muted small">The pipeline is stored on the server when you first save it in the editor.</p>
      </form>
    </Modal>
  );
}
