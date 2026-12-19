import { useCallback, useEffect, useState } from 'react';
import { api, can, type PipelineSummary, type Schedule } from '../api';
import { useAuth } from '../auth';
import { Link } from '../router';
import { Button, Empty, ErrorBox, Field, Modal, PageHeader, relTime, Spinner, Switch, errorText, useToast } from '../ui';

export function SchedulesPage() {
  const { user } = useAuth();
  const toast = useToast();
  const editor = can(user, 'editor');
  const [list, setList] = useState<Schedule[] | null>(null);
  const [pipelines, setPipelines] = useState<PipelineSummary[]>([]);
  const [error, setError] = useState<unknown>(null);
  const [creating, setCreating] = useState(false);

  const load = useCallback(() => api.schedules().then(setList, setError), []);
  useEffect(() => {
    load();
    api.pipelines().then(setPipelines, () => {});
  }, [load]);

  const toggle = async (s: Schedule, enabled: boolean) => {
    setList((l) => l?.map((x) => (x.id === s.id ? { ...x, enabled } : x)) ?? null);
    try {
      const next = await api.setScheduleEnabled(s.id, enabled);
      setList((l) => l?.map((x) => (x.id === s.id ? next : x)) ?? null);
    } catch (e) {
      toast('error', errorText(e));
      load();
    }
  };

  const remove = async (s: Schedule) => {
    if (!confirm(`Delete the schedule “${s.cron}” of ${s.pipeline}?`)) return;
    try {
      await api.deleteSchedule(s.id);
      toast('success', 'Schedule deleted.');
      load();
    } catch (e) {
      toast('error', errorText(e));
    }
  };

  return (
    <div className="page">
      <PageHeader title="Schedules" subtitle="Cron schedules run a pipeline's current version. Times are in UTC.">
        {editor ? (
          <Button variant="primary" icon="plus" onClick={() => setCreating(true)} disabled={pipelines.length === 0}>
            New schedule
          </Button>
        ) : null}
      </PageHeader>
      <ErrorBox error={error} />
      {!list ? (
        <Spinner />
      ) : list.length === 0 ? (
        <div className="card">
          <Empty icon="schedules" title="No schedules">
            {editor ? 'Create one to run a pipeline every hour, every night, or on any cron expression.' : 'Editors can schedule pipelines here.'}
          </Empty>
        </div>
      ) : (
        <div className="card">
          <table className="table">
            <thead>
              <tr>
                <th>Enabled</th>
                <th>Pipeline</th>
                <th>Cron (UTC)</th>
                <th>Parameters</th>
                <th>Next run</th>
                <th>Last run</th>
                <th>Created by</th>
                <th className="actions" />
              </tr>
            </thead>
            <tbody>
              {list.map((s) => (
                <tr key={s.id} className={s.enabled ? '' : 'dim'}>
                  <td>
                    <Switch checked={s.enabled} disabled={!editor} onChange={(v) => toggle(s, v)} label="Enabled" />
                  </td>
                  <td>
                    <Link to={`/pipelines/${encodeURIComponent(s.pipeline)}`} className="mono strong">
                      {s.pipeline}
                    </Link>
                  </td>
                  <td>
                    <code className="cron">{s.cron}</code>
                  </td>
                  <td>{s.params && Object.keys(s.params).length ? <span className="mono small">{JSON.stringify(s.params)}</span> : <span className="muted">defaults</span>}</td>
                  <td>
                    {s.enabled ? (
                      <>
                        {relTime(s.next_at)} <span className="muted small">· {fmtUtc(s.next_at)}</span>
                      </>
                    ) : (
                      <span className="muted">paused</span>
                    )}
                  </td>
                  <td>{s.last_run_id ? <Link to={`/runs/${s.last_run_id}`}>#{s.last_run_id}</Link> : <span className="muted">—</span>}</td>
                  <td className="muted">{s.created_by}</td>
                  <td className="actions">
                    {editor ? (
                      <Button size="sm" variant="ghost" icon="trash" onClick={() => remove(s)} title="Delete schedule">
                        Delete
                      </Button>
                    ) : null}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {creating ? (
        <NewSchedule
          pipelines={pipelines}
          onClose={() => setCreating(false)}
          onCreated={() => {
            setCreating(false);
            load();
          }}
        />
      ) : null}
    </div>
  );
}

const EXAMPLES = [
  ['0 2 * * *', 'every day at 02:00'],
  ['*/15 * * * *', 'every 15 minutes'],
  ['0 6 * * 1-5', 'weekdays at 06:00'],
];

function NewSchedule({ pipelines, onClose, onCreated }: { pipelines: PipelineSummary[]; onClose: () => void; onCreated: () => void }) {
  const toast = useToast();
  const [pipeline, setPipeline] = useState(pipelines[0]?.name ?? '');
  const [cron, setCron] = useState('0 2 * * *');
  const [paramsText, setParamsText] = useState('{}');
  const [error, setError] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);

  let params: Record<string, unknown> | null = null;
  let paramsError: string | null = null;
  try {
    const v = paramsText.trim() ? JSON.parse(paramsText) : {};
    if (v && typeof v === 'object' && !Array.isArray(v)) params = v;
    else paramsError = 'Parameters must be a JSON object.';
  } catch (e) {
    paramsError = (e as Error).message;
  }
  const fields = cron.trim().split(/\s+/).filter(Boolean).length;

  const create = async () => {
    if (!params) return;
    setBusy(true);
    setError(null);
    try {
      await api.createSchedule(pipeline, cron.trim(), params);
      toast('success', `Scheduled ${pipeline}.`);
      onCreated();
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  };

  return (
    <Modal
      title="New schedule"
      onClose={onClose}
      width={520}
      footer={
        <>
          <Button variant="ghost" onClick={onClose}>
            Cancel
          </Button>
          <Button variant="primary" onClick={create} busy={busy} disabled={!pipeline || !params || (fields !== 5 && fields !== 6)}>
            Create schedule
          </Button>
        </>
      }
    >
      <Field label="Pipeline">
        <select className="select" value={pipeline} onChange={(e) => setPipeline(e.target.value)}>
          {pipelines.map((p) => (
            <option key={p.name} value={p.name}>
              {p.name}
            </option>
          ))}
        </select>
      </Field>
      <Field
        label="Cron"
        hint="UTC; 5 fields, or 6 with seconds"
        error={cron.trim() && fields !== 5 && fields !== 6 ? `${fields} field${fields === 1 ? '' : 's'}: use 5 (min hour day month weekday) or 6 (seconds first).` : null}
      >
        <input className="input mono" value={cron} onChange={(e) => setCron(e.target.value)} />
      </Field>
      <div className="chips">
        {EXAMPLES.map(([c, label]) => (
          <button key={c} type="button" className="chip" onClick={() => setCron(c)}>
            <code>{c}</code> {label}
          </button>
        ))}
      </div>
      <Field label="Parameters" hint="JSON object, e.g. {&quot;out_dir&quot;: &quot;nightly&quot;}. Omitted parameters use their defaults." error={paramsError}>
        <textarea className="code-input" rows={4} spellCheck={false} value={paramsText} onChange={(e) => setParamsText(e.target.value)} />
      </Field>
      <ErrorBox error={error} />
    </Modal>
  );
}

function fmtUtc(ts: string) {
  const d = new Date(ts);
  if (Number.isNaN(d.getTime())) return ts;
  return `${d.toISOString().slice(0, 16).replace('T', ' ')} UTC`;
}
