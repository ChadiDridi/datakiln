import { useState, type FormEvent } from 'react';
import { api, setSession, type User } from '../api';
import { Button, errorText, Icon } from '../ui';

export function LoginPage({ onLogin }: { onLogin: (u: User) => void }) {
  const [name, setName] = useState('');
  const [password, setPassword] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const submit = async (e: FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setError(null);
    try {
      const r = await api.login(name.trim(), password);
      setSession(r.token, r.user);
      onLogin(r.user);
    } catch (err) {
      setError(errorText(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="login">
      <div className="login-art" aria-hidden="true">
        <div className="login-art-inner">
          <div className="brand brand-lg">
            <span className="brand-mark">
              <svg viewBox="0 0 32 32" width="34" height="34">
                <rect width="32" height="32" rx="7" fill="#f97316" />
                <path d="M9 22h14l-3-12h-8z" fill="#fff" opacity=".95" />
                <rect x="8" y="22" width="16" height="3" rx="1" fill="#fed7aa" />
              </svg>
            </span>
            <span className="brand-name">Datakiln</span>
          </div>
          <p className="login-tagline">Low-code data pipelines: design, validate, preview and run them in one place.</p>
          <svg className="login-graph" viewBox="0 0 420 200">
            <g fill="none" stroke="#475569" strokeWidth="2">
              <path d="M110 50 C150 50 150 100 190 100" />
              <path d="M110 150 C150 150 150 100 190 100" />
              <path d="M290 100 C320 100 320 60 340 60" />
              <path d="M290 100 C320 100 320 140 340 140" stroke="#f59e0b" strokeDasharray="5 4" />
            </g>
            <g>
              <rect x="10" y="30" width="100" height="40" rx="8" fill="#1e3a5f" stroke="#3b82f6" />
              <rect x="10" y="130" width="100" height="40" rx="8" fill="#1e3a5f" stroke="#3b82f6" />
              <rect x="190" y="80" width="100" height="40" rx="8" fill="#3b2a5c" stroke="#8b5cf6" />
              <rect x="340" y="40" width="70" height="40" rx="8" fill="#14432f" stroke="#10b981" />
              <rect x="340" y="120" width="70" height="40" rx="8" fill="#14432f" stroke="#10b981" />
            </g>
            <g fill="#cbd5e1" fontSize="12" fontFamily="ui-monospace, monospace">
              <text x="28" y="55">orders</text>
              <text x="22" y="155">countries</text>
              <text x="212" y="105">enrich</text>
              <text x="352" y="65">table</text>
              <text x="349" y="145">rejects</text>
            </g>
          </svg>
        </div>
      </div>
      <div className="login-form-side">
        <form className="login-card" onSubmit={submit}>
          <h1>Sign in to Studio</h1>
          <p className="subtitle">Use the account your Datakiln administrator gave you.</p>
          <label className="field">
            <span className="field-label">User name</span>
            <input className="input" autoFocus autoComplete="username" value={name} onChange={(e) => setName(e.target.value)} />
          </label>
          <label className="field">
            <span className="field-label">Password</span>
            <input
              className="input"
              type="password"
              autoComplete="current-password"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
            />
          </label>
          {error ? (
            <div className="alert alert-error">
              <Icon name="warning" />
              <div className="alert-body">{error}</div>
            </div>
          ) : null}
          <Button type="submit" variant="primary" className="btn-block" busy={busy} disabled={!name || !password}>
            Sign in
          </Button>
        </form>
      </div>
    </div>
  );
}
