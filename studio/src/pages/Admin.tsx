import { useCallback, useEffect, useState } from 'react';
import { api, can, type AuditEntry, type Connection, type Role, type Secret, type UserRow } from '../api';
import { useAuth } from '../auth';
import { navigate } from '../router';
import { Button, Empty, ErrorBox, Field, fmtTime, Icon, Modal, PageHeader, relTime, Spinner, Tabs, errorText, useToast } from '../ui';

type Tab = 'connections' | 'secrets' | 'users' | 'audit';

export function AdminPage({ tab }: { tab: Tab }) {
  const { user } = useAuth();
  if (!can(user, 'admin')) {
    return (
      <div className="page">
        <PageHeader title="Admin" />
        <div className="card">
          <Empty icon="admin" title="Administrators only">Connections, secrets, users and the audit log are managed by admins.</Empty>
        </div>
      </div>
    );
  }
  const valid: Tab[] = ['connections', 'secrets', 'users', 'audit'];
  const t = valid.includes(tab) ? tab : 'connections';
  return (
    <div className="page">
      <PageHeader title="Admin" subtitle="Server-wide settings. Every change is recorded in the audit log." />
      <Tabs<Tab>
        value={t}
        onChange={(x) => navigate(`/admin/${x}`, { replace: true })}
        tabs={[
          { id: 'connections', label: <><Icon name="plug" size={15} /> Connections</> },
          { id: 'secrets', label: <><Icon name="key" size={15} /> Secrets</> },
          { id: 'users', label: <><Icon name="user" size={15} /> Users</> },
          { id: 'audit', label: <><Icon name="list" size={15} /> Audit log</> },
        ]}
      />
      <div className="tab-body">
        {t === 'connections' ? <Connections /> : t === 'secrets' ? <Secrets /> : t === 'users' ? <Users /> : <Audit />}
      </div>
    </div>
  );
}

// ---------------------------------------------------------------- connections

function Connections() {
  const toast = useToast();
  const [list, setList] = useState<Connection[] | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [editing, setEditing] = useState<Connection | 'new' | null>(null);
  const load = useCallback(() => api.connections().then(setList, setError), []);
  useEffect(() => {
    load();
  }, [load]);

  const remove = async (c: Connection) => {
    if (!confirm(`Delete connection “${c.name}”? Pipelines that use it will fail.`)) return;
    try {
      await api.deleteConnection(c.name);
      toast('success', `Connection ${c.name} deleted.`);
      load();
    } catch (e) {
      toast('error', errorText(e));
    }
  };

  return (
    <>
      <div className="section-bar">
        <p className="muted">
          Database connections used by <code>source.postgres</code> and <code>sink.postgres</code> steps (<code>connection: name</code>). Editors can
          see URLs, so write passwords as <code>{'${secret.NAME}'}</code>.
        </p>
        <Button variant="primary" icon="plus" onClick={() => setEditing('new')}>
          New connection
        </Button>
      </div>
      <ErrorBox error={error} />
      {!list ? (
        <Spinner />
      ) : list.length === 0 ? (
        <div className="card">
          <Empty icon="plug" title="No connections">Add a PostgreSQL connection so pipelines can read and write database tables.</Empty>
        </div>
      ) : (
        <div className="card">
          <table className="table">
            <thead>
              <tr>
                <th>Name</th>
                <th>Type</th>
                <th>URL</th>
                <th>Updated</th>
                <th className="actions" />
              </tr>
            </thead>
            <tbody>
              {list.map((c) => (
                <tr key={c.name}>
                  <td className="mono strong">{c.name}</td>
                  <td>
                    <span className="pill pill-blue">{c.type}</span>
                  </td>
                  <td className="mono small">{highlightSecrets(c.url)}</td>
                  <td>
                    <span title={fmtTime(c.updated_at)}>{relTime(c.updated_at)}</span> <span className="muted">by {c.updated_by}</span>
                  </td>
                  <td className="actions">
                    <Button size="sm" onClick={() => setEditing(c)}>
                      Edit
                    </Button>
                    <Button size="sm" variant="ghost" icon="trash" onClick={() => remove(c)} title="Delete" />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {editing ? (
        <ConnectionModal
          initial={editing === 'new' ? null : editing}
          onClose={() => setEditing(null)}
          onSaved={() => {
            setEditing(null);
            load();
          }}
        />
      ) : null}
    </>
  );
}

function highlightSecrets(url: string) {
  const parts = url.split(/(\$\{secret\.[a-z0-9_-]+\})/);
  return parts.map((p, i) => (p.startsWith('${secret.') ? <span key={i} className="secret-ref">{p}</span> : <span key={i}>{p}</span>));
}

function ConnectionModal({ initial, onClose, onSaved }: { initial: Connection | null; onClose: () => void; onSaved: () => void }) {
  const toast = useToast();
  const [name, setName] = useState(initial?.name ?? '');
  const [url, setUrl] = useState(initial?.url ?? 'postgres://etl:${secret.db_password}@db.internal:5432/warehouse');
  const [error, setError] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const save = async () => {
    setBusy(true);
    setError(null);
    try {
      await api.putConnection(name.trim(), 'postgres', url.trim());
      toast('success', `Connection ${name} saved.`);
      onSaved();
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  };
  return (
    <Modal
      title={initial ? `Edit connection ${initial.name}` : 'New connection'}
      onClose={onClose}
      width={600}
      footer={
        <>
          <Button variant="ghost" onClick={onClose}>
            Cancel
          </Button>
          <Button variant="primary" onClick={save} busy={busy} disabled={!name.trim() || !url.trim()}>
            Save connection
          </Button>
        </>
      }
    >
      <div className="form-row">
        <Field label="Name" hint="Steps refer to it with connection: name">
          <input className="input mono" value={name} readOnly={!!initial} autoFocus={!initial} onChange={(e) => setName(e.target.value)} />
        </Field>
        <Field label="Type">
          <select className="select" value="postgres" disabled>
            <option value="postgres">postgres</option>
          </select>
        </Field>
      </div>
      <Field label="URL">
        <input className="input mono" value={url} onChange={(e) => setUrl(e.target.value)} spellCheck={false} />
      </Field>
      <div className="alert alert-info">
        <Icon name="key" />
        <div className="alert-body">
          Never put a password in clear: write it as <code>{'${secret.NAME}'}</code> and store the value under <b>Secrets</b>. The server
          rejects URLs with a literal password.
        </div>
      </div>
      <ErrorBox error={error} />
    </Modal>
  );
}

// ---------------------------------------------------------------- secrets

function Secrets() {
  const toast = useToast();
  const [list, setList] = useState<Secret[] | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [editing, setEditing] = useState<string | 'new' | null>(null);
  const load = useCallback(() => api.secrets().then(setList, setError), []);
  useEffect(() => {
    load();
  }, [load]);

  const remove = async (name: string) => {
    if (!confirm(`Delete secret “${name}”? Connections that use it will fail.`)) return;
    try {
      await api.deleteSecret(name);
      toast('success', `Secret ${name} deleted.`);
      load();
    } catch (e) {
      toast('error', errorText(e));
    }
  };

  return (
    <>
      <div className="section-bar">
        <p className="muted">
          Encrypted values (AES-256-GCM), referenced as <code>{'${secret.NAME}'}</code>. Values can be written but never read back.
        </p>
        <Button variant="primary" icon="plus" onClick={() => setEditing('new')}>
          New secret
        </Button>
      </div>
      <ErrorBox error={error} />
      {!list ? (
        <Spinner />
      ) : list.length === 0 ? (
        <div className="card">
          <Empty icon="key" title="No secrets">Store database passwords here and reference them from connection URLs.</Empty>
        </div>
      ) : (
        <div className="card">
          <table className="table">
            <thead>
              <tr>
                <th>Name</th>
                <th>Reference</th>
                <th>Value</th>
                <th>Updated</th>
                <th className="actions" />
              </tr>
            </thead>
            <tbody>
              {list.map((s) => (
                <tr key={s.name}>
                  <td className="mono strong">{s.name}</td>
                  <td>
                    <code className="secret-ref">{`\${secret.${s.name}}`}</code>
                  </td>
                  <td className="muted">••••••••</td>
                  <td>
                    <span title={fmtTime(s.updated_at)}>{relTime(s.updated_at)}</span> <span className="muted">by {s.updated_by}</span>
                  </td>
                  <td className="actions">
                    <Button size="sm" onClick={() => setEditing(s.name)}>
                      Set value
                    </Button>
                    <Button size="sm" variant="ghost" icon="trash" onClick={() => remove(s.name)} title="Delete" />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {editing ? (
        <SecretModal
          name={editing === 'new' ? null : editing}
          onClose={() => setEditing(null)}
          onSaved={() => {
            setEditing(null);
            load();
          }}
        />
      ) : null}
    </>
  );
}

function SecretModal({ name: initial, onClose, onSaved }: { name: string | null; onClose: () => void; onSaved: () => void }) {
  const toast = useToast();
  const [name, setName] = useState(initial ?? '');
  const [value, setValue] = useState('');
  const [error, setError] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const save = async () => {
    setBusy(true);
    setError(null);
    try {
      await api.putSecret(name.trim(), value);
      toast('success', `Secret ${name} saved.`);
      onSaved();
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  };
  return (
    <Modal
      title={initial ? `Set value of ${initial}` : 'New secret'}
      onClose={onClose}
      footer={
        <>
          <Button variant="ghost" onClick={onClose}>
            Cancel
          </Button>
          <Button variant="primary" onClick={save} busy={busy} disabled={!name.trim() || !value}>
            Save secret
          </Button>
        </>
      }
    >
      <Field label="Name" hint="Lowercase letters, digits, “_” and “-”.">
        <input className="input mono" value={name} readOnly={!!initial} autoFocus={!initial} onChange={(e) => setName(e.target.value)} />
      </Field>
      <Field label="Value" hint={initial ? 'Replaces the stored value. The current value cannot be shown.' : 'Stored encrypted; it cannot be shown again.'}>
        <input className="input" type="password" autoComplete="new-password" autoFocus={!!initial} value={value} onChange={(e) => setValue(e.target.value)} />
      </Field>
      <ErrorBox error={error} />
    </Modal>
  );
}

// ---------------------------------------------------------------- users

function Users() {
  const toast = useToast();
  const { user: me } = useAuth();
  const [list, setList] = useState<UserRow[] | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [creating, setCreating] = useState(false);
  const load = useCallback(() => api.users().then(setList, setError), []);
  useEffect(() => {
    load();
  }, [load]);

  const remove = async (name: string) => {
    if (!confirm(`Delete user “${name}”? Their tokens stop working.`)) return;
    try {
      await api.deleteUser(name);
      toast('success', `User ${name} deleted.`);
      load();
    } catch (e) {
      toast('error', errorText(e));
    }
  };

  return (
    <>
      <div className="section-bar">
        <p className="muted">
          <b>viewer</b> reads everything · <b>editor</b> also edits, validates, previews, runs and schedules pipelines and queries SQL ·{' '}
          <b>admin</b> also manages users, connections and secrets.
        </p>
        <Button variant="primary" icon="plus" onClick={() => setCreating(true)}>
          New user
        </Button>
      </div>
      <ErrorBox error={error} />
      {!list ? (
        <Spinner />
      ) : (
        <div className="card">
          <table className="table">
            <thead>
              <tr>
                <th>Name</th>
                <th>Role</th>
                <th>Created</th>
                <th className="actions" />
              </tr>
            </thead>
            <tbody>
              {list.map((u) => (
                <tr key={u.id}>
                  <td>
                    <div className="cell-row">
                      <span className="avatar avatar-sm">{u.name.slice(0, 1).toUpperCase()}</span>
                      <span className="strong">{u.name}</span>
                      {u.name === me.name ? <span className="muted small">(you)</span> : null}
                    </div>
                  </td>
                  <td>
                    <span className={`role role-${u.role}`}>{u.role}</span>
                  </td>
                  <td title={fmtTime(u.created_at)}>{relTime(u.created_at)}</td>
                  <td className="actions">
                    {u.name !== me.name ? (
                      <Button size="sm" variant="ghost" icon="trash" onClick={() => remove(u.name)}>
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
        <NewUserModal
          onClose={() => setCreating(false)}
          onSaved={() => {
            setCreating(false);
            load();
          }}
        />
      ) : null}
    </>
  );
}

function NewUserModal({ onClose, onSaved }: { onClose: () => void; onSaved: () => void }) {
  const toast = useToast();
  const [name, setName] = useState('');
  const [password, setPassword] = useState('');
  const [role, setRole] = useState<Role>('editor');
  const [error, setError] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const save = async () => {
    setBusy(true);
    setError(null);
    try {
      await api.createUser(name.trim(), password, role);
      toast('success', `User ${name} created.`);
      onSaved();
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  };
  return (
    <Modal
      title="New user"
      onClose={onClose}
      footer={
        <>
          <Button variant="ghost" onClick={onClose}>
            Cancel
          </Button>
          <Button variant="primary" onClick={save} busy={busy} disabled={!name.trim() || password.length < 8}>
            Create user
          </Button>
        </>
      }
    >
      <Field label="Name">
        <input className="input" autoFocus value={name} onChange={(e) => setName(e.target.value)} />
      </Field>
      <Field label="Password" hint="At least 8 characters." error={password && password.length < 8 ? 'At least 8 characters.' : null}>
        <input className="input" type="password" autoComplete="new-password" value={password} onChange={(e) => setPassword(e.target.value)} />
      </Field>
      <Field label="Role">
        <div className="segmented">
          {(['viewer', 'editor', 'admin'] as Role[]).map((r) => (
            <button key={r} type="button" className={role === r ? 'active' : ''} onClick={() => setRole(r)}>
              {r}
            </button>
          ))}
        </div>
      </Field>
      <ErrorBox error={error} />
    </Modal>
  );
}

// ---------------------------------------------------------------- audit

function Audit() {
  const [list, setList] = useState<AuditEntry[] | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [q, setQ] = useState('');
  useEffect(() => {
    api.audit(500).then(setList, setError);
  }, []);
  const query = q.trim().toLowerCase();
  const shown = (list ?? []).filter(
    (a) => !query || `${a.actor} ${a.action} ${a.target} ${a.detail}`.toLowerCase().includes(query),
  );
  return (
    <>
      <div className="section-bar">
        <p className="muted">The last 500 events: logins, saves, runs, SQL queries and admin changes.</p>
        <input className="input search" placeholder="Filter events…" value={q} onChange={(e) => setQ(e.target.value)} />
      </div>
      <ErrorBox error={error} />
      {!list ? (
        <Spinner />
      ) : (
        <div className="card">
          <table className="table">
            <thead>
              <tr>
                <th>Time</th>
                <th>Actor</th>
                <th>Action</th>
                <th>Target</th>
                <th>Detail</th>
              </tr>
            </thead>
            <tbody>
              {shown.map((a, i) => (
                <tr key={i}>
                  <td className="nowrap" title={relTime(a.ts)}>
                    {fmtTime(a.ts)}
                  </td>
                  <td className="strong">{a.actor}</td>
                  <td>
                    <span className={`action action-${a.action.split('.')[1] ?? a.action}`}>{a.action}</span>
                  </td>
                  <td className="mono">{a.target}</td>
                  <td className="mono small detail" title={a.detail}>
                    {a.detail}
                  </td>
                </tr>
              ))}
              {shown.length === 0 ? (
                <tr>
                  <td colSpan={5} className="muted center">
                    No events.
                  </td>
                </tr>
              ) : null}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}
