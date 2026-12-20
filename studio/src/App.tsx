import { useCallback, useEffect, useMemo, useState } from 'react';
import { api, can, clearSession, getToken, setUnauthorizedHandler, storedUser, type User } from './api';
import { AuthCtx } from './auth';
import { Link, match, navigate, useLocation } from './router';
import { Icon } from './ui';
import { LoginPage } from './pages/Login';
import { PipelinesPage } from './pages/Pipelines';
import { EditorPage } from './pages/Editor';
import { RunsPage } from './pages/Runs';
import { RunDetailPage } from './pages/RunDetail';
import { SchedulesPage } from './pages/Schedules';
import { CatalogPage } from './pages/Catalog';
import { SqlPage } from './pages/Sql';
import { LineagePage } from './pages/Lineage';
import { AdminPage } from './pages/Admin';

export function App() {
  const [user, setUser] = useState<User | null>(() => (getToken() ? storedUser() : null));
  const loc = useLocation();

  const toLogin = useCallback(() => {
    setUser(null);
    const here = location.pathname + location.search;
    navigate(here.startsWith('/login') ? here : `/login?next=${encodeURIComponent(here)}`, { replace: true, force: true });
  }, []);

  useEffect(() => setUnauthorizedHandler(toLogin), [toLogin]);

  // Refresh the role from the server (it may have changed since login).
  useEffect(() => {
    if (!getToken()) return;
    api.me().then(setUser, () => {});
  }, []);

  const logout = useCallback(() => {
    api.logout().catch(() => {});
    clearSession();
    setUser(null);
    navigate('/login', { replace: true, force: true });
  }, []);

  const auth = useMemo(() => (user ? { user, logout } : null), [user, logout]);

  if (!user || loc.path === '/login') {
    return (
      <LoginPage
        onLogin={(u) => {
          setUser(u);
          const next = new URLSearchParams(location.search).get('next');
          navigate(next && next.startsWith('/') && !next.startsWith('/login') ? next : '/pipelines', { replace: true, force: true });
        }}
      />
    );
  }

  return (
    <AuthCtx.Provider value={auth}>
      <Shell path={loc.path} search={loc.search} user={user} logout={logout} />
    </AuthCtx.Provider>
  );
}

const NAV = [
  { to: '/pipelines', label: 'Pipelines', icon: 'pipelines' },
  { to: '/runs', label: 'Runs', icon: 'runs' },
  { to: '/schedules', label: 'Schedules', icon: 'schedules' },
  { to: '/catalog', label: 'Catalog', icon: 'catalog' },
  { to: '/lineage', label: 'Lineage', icon: 'lineage' },
  { to: '/sql', label: 'SQL', icon: 'sql' },
];

function Shell({ path, search, user, logout }: { path: string; search: string; user: User; logout: () => void }) {
  const editorParams = match('/pipelines/:name', path);
  const compact = !!editorParams;
  const nav = can(user, 'admin') ? [...NAV, { to: '/admin', label: 'Admin', icon: 'admin' }] : NAV;

  let page: JSX.Element;
  let m: Record<string, string> | null;
  if (path === '/' || path === '') {
    page = <Redirect to="/pipelines" />;
  } else if (path === '/pipelines') {
    page = <PipelinesPage />;
  } else if (editorParams) {
    page = <EditorPage key={editorParams.name} name={editorParams.name} isNew={new URLSearchParams(search).has('new')} />;
  } else if (path === '/runs') {
    page = <RunsPage search={search} />;
  } else if ((m = match('/runs/:id', path))) {
    page = <RunDetailPage key={m.id} id={Number(m.id)} />;
  } else if (path === '/schedules') {
    page = <SchedulesPage />;
  } else if (path === '/catalog') {
    page = <CatalogPage search={search} />;
  } else if (path === '/lineage') {
    page = <LineagePage search={search} />;
  } else if (path === '/sql') {
    page = <SqlPage />;
  } else if (path === '/admin' || (m = match('/admin/:tab', path))) {
    page = <AdminPage tab={(m?.tab as never) ?? 'connections'} />;
  } else {
    page = (
      <div className="page">
        <div className="empty">
          <div className="empty-title">Page not found</div>
          <div className="empty-text">
            <Link to="/pipelines">Go to pipelines</Link>
          </div>
        </div>
      </div>
    );
  }

  return (
    <div className={`shell ${compact ? 'shell-compact' : ''}`}>
      <aside className="sidebar">
        <Link to="/pipelines" className="brand" title="Datakiln">
          <span className="brand-mark">
            <svg viewBox="0 0 32 32" width="26" height="26" aria-hidden="true">
              <rect width="32" height="32" rx="7" fill="#f97316" />
              <path d="M9 22h14l-3-12h-8z" fill="#fff" opacity=".95" />
              <rect x="8" y="22" width="16" height="3" rx="1" fill="#fed7aa" />
            </svg>
          </span>
          <span className="brand-name">Datakiln</span>
        </Link>
        <nav className="nav">
          {nav.map((n) => {
            const active = path === n.to || path.startsWith(n.to + '/');
            return (
              <Link key={n.to} to={n.to} className={`nav-item ${active ? 'active' : ''}`} title={n.label}>
                <Icon name={n.icon} size={18} />
                <span className="nav-label">{n.label}</span>
              </Link>
            );
          })}
        </nav>
        <div className="sidebar-foot">
          <div className="me" title={`${user.name} (${user.role})`}>
            <span className="avatar">{user.name.slice(0, 1).toUpperCase()}</span>
            <span className="me-text">
              <span className="me-name">{user.name}</span>
              <span className={`role role-${user.role}`}>{user.role}</span>
            </span>
          </div>
          <button className="nav-item logout" onClick={logout} title="Sign out">
            <Icon name="logout" size={18} />
            <span className="nav-label">Sign out</span>
          </button>
        </div>
      </aside>
      <main className="main">{page}</main>
    </div>
  );
}

function Redirect({ to }: { to: string }) {
  useEffect(() => navigate(to, { replace: true }), [to]);
  return null;
}
