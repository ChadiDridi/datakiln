import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { ReactFlowProvider, useReactFlow } from '@xyflow/react';
import { api, ApiError, can, type PipelineSpec, type StepSpec, type StepType, type ValidateResult } from '../api';
import { useAuth } from '../auth';
import { Canvas } from '../editor/Canvas';
import { Palette } from '../editor/Palette';
import { PreviewDrawer, type PreviewState } from '../editor/PreviewDrawer';
import { PipelinePanel, StepPanel, YamlPanel } from '../editor/SidePanel';
import { Link, navigate, setNavigationGuard } from '../router';
import {
  connect,
  defaultConfig,
  kindOf,
  newPipeline,
  nextId,
  portsOf,
  positions,
  removeSteps,
  renameStep,
  updateStep,
} from '../spec';
import { Button, ErrorBox, Icon, Spinner, Tabs, errorText, useToast } from '../ui';

/** JSON with sorted keys, to compare specs regardless of key order. */
function stable(v: unknown): string {
  return JSON.stringify(v, (_, x) =>
    x && typeof x === 'object' && !Array.isArray(x)
      ? Object.fromEntries(Object.entries(x as Record<string, unknown>).sort(([a], [b]) => a.localeCompare(b)))
      : x,
  );
}

/** Pins every step's current position into `layout`, so reopening shows the same picture. */
function withFullLayout(spec: PipelineSpec): PipelineSpec {
  if (spec.steps.length === 0) {
    const next = { ...spec };
    delete next.layout;
    return next;
  }
  const pos = positions(spec);
  const layout: Record<string, [number, number]> = {};
  for (const s of spec.steps) layout[s.id] = spec.layout?.[s.id] ?? [Math.round(pos[s.id].x), Math.round(pos[s.id].y)];
  return { ...spec, layout };
}

export function EditorPage(props: { name: string; isNew: boolean }) {
  return (
    <ReactFlowProvider>
      <Editor {...props} />
    </ReactFlowProvider>
  );
}

type PanelTab = 'step' | 'pipeline' | 'yaml';

function Editor({ name, isNew }: { name: string; isNew: boolean }) {
  const { user } = useAuth();
  const toast = useToast();
  const rf = useReactFlow();
  const editor = can(user, 'editor');
  const readOnly = !editor;

  const [types, setTypes] = useState<StepType[]>([]);
  const [spec, setSpec] = useState<PipelineSpec | null>(null);
  const [saved, setSaved] = useState<string | null>(null);
  const [version, setVersion] = useState<number | null>(null);
  const [yaml, setYaml] = useState<string | null>(null);
  const [loadError, setLoadError] = useState<unknown>(null);
  const [draft, setDraft] = useState(false);

  const [selected, setSelected] = useState<string | null>(null);
  const [tab, setTab] = useState<PanelTab>('pipeline');
  const [panelOpen, setPanelOpen] = useState(false);
  const [paletteOpen, setPaletteOpen] = useState(() => localStorage.getItem('datakiln.palette') !== 'closed');
  useEffect(() => localStorage.setItem('datakiln.palette', paletteOpen ? 'open' : 'closed'), [paletteOpen]);
  const [validation, setValidation] = useState<ValidateResult | null>(null);
  const [validatedKey, setValidatedKey] = useState<string | null>(null);
  const [bannerOpen, setBannerOpen] = useState(false);
  const [preview, setPreview] = useState<PreviewState | null>(null);
  const [busy, setBusy] = useState<'save' | 'validate' | 'run' | null>(null);
  const [fitSignal, setFitSignal] = useState(0);
  const [lastRun, setLastRun] = useState<number | null>(null);

  // Canvas positions do not change what validation checks.
  const specKey = useMemo(() => (spec ? stable({ ...spec, layout: undefined }) : ''), [spec]);
  const dirty = spec !== null && (saved === null || stable(spec) !== saved);

  // ---------------------------------------------------------------- load
  useEffect(() => {
    api.steps().then(setTypes, () => {});
    api.pipeline(name).then(
      (doc) => {
        if (!doc.spec) {
          setLoadError(new Error('The stored YAML of this pipeline cannot be parsed into a spec; fix it with the CLI or the API.'));
          setYaml(doc.yaml);
          setVersion(doc.version);
          return;
        }
        setSpec(doc.spec);
        setSaved(stable(doc.spec));
        setVersion(doc.version);
        setYaml(doc.yaml);
        if (isNew) navigate(`/pipelines/${encodeURIComponent(name)}`, { replace: true, force: true });
      },
      (e) => {
        if (e instanceof ApiError && e.status === 404 && isNew && editor) {
          setSpec(newPipeline(name));
          setDraft(true);
        } else {
          setLoadError(e);
        }
      },
    );
  }, [name, isNew, editor]);

  // ---------------------------------------------------------------- unsaved changes guard
  useEffect(() => {
    setNavigationGuard(() => !dirty || confirm('You have unsaved changes. Leave the editor and discard them?'));
    const before = (e: BeforeUnloadEvent) => {
      if (dirty) {
        e.preventDefault();
        e.returnValue = '';
      }
    };
    window.addEventListener('beforeunload', before);
    return () => {
      setNavigationGuard(null);
      window.removeEventListener('beforeunload', before);
    };
  }, [dirty]);

  // ---------------------------------------------------------------- edits
  const change = useCallback((next: PipelineSpec) => setSpec(next), []);

  const tabRef = useRef(tab);
  tabRef.current = tab;
  const select = useCallback((id: string | null) => {
    setSelected(id);
    if (id) {
      setTab('step');
      setPanelOpen(true);
    } else if (tabRef.current === 'step') {
      // The panel was showing the step: close it to give the canvas room.
      setPanelOpen(false);
      setTab('pipeline');
    }
  }, []);
  const openPanel = (t: PanelTab) => {
    if (panelOpen && tab === t) return setPanelOpen(false);
    setTab(t);
    setPanelOpen(true);
  };

  const addStep = useCallback(
    (type: string, at?: { x: number; y: number }) => {
      if (!spec || readOnly) return;
      const id = nextId(spec, type);
      const step: StepSpec = { id, type };
      const cfg = defaultConfig(type);
      if (cfg !== undefined) step.config = cfg;
      const pos = positions(spec);
      let place = at;
      const sel = selected ? spec.steps.find((s) => s.id === selected) : undefined;
      const chain = !at && sel && kindOf(sel.type) !== 'sink' && portsOf(type).mode !== 'none';
      if (!place && chain && sel) {
        place = { x: pos[sel.id].x + 240, y: pos[sel.id].y };
      }
      if (!place) {
        const el = document.querySelector('.canvas');
        const r = el?.getBoundingClientRect();
        const c = r
          ? rf.screenToFlowPosition({ x: r.left + r.width / 2, y: r.top + r.height / 2 })
          : { x: 200, y: 160 };
        place = { x: Math.round(c.x - 86), y: Math.round(c.y - 32) };
      }
      // Do not land exactly on another node.
      while (Object.values(pos).some((p) => Math.abs(p.x - place!.x) < 60 && Math.abs(p.y - place!.y) < 40)) {
        place = { x: place.x + 24, y: place.y + 72 };
      }
      const layout = { ...(spec.layout ?? {}) };
      for (const s of spec.steps) if (!layout[s.id]) layout[s.id] = [Math.round(pos[s.id].x), Math.round(pos[s.id].y)];
      layout[id] = [Math.round(place.x), Math.round(place.y)];
      let next: PipelineSpec = { ...spec, steps: [...spec.steps, step], layout };
      if (chain && sel) {
        const p = portsOf(type);
        const port = p.mode === 'fixed' ? p.inputs[0] : '__new';
        next = connect(next, sel.id, 'out', id, port) ?? next;
      }
      setSpec(next);
      select(id);
    },
    [spec, readOnly, selected, rf, select],
  );

  const renameSelected = useCallback(
    (to: string): string | null => {
      if (!spec || !selected) return null;
      if (spec.steps.some((s) => s.id === to)) return `A step named “${to}” already exists.`;
      setSpec(renameStep(spec, selected, to));
      setSelected(to);
      return null;
    },
    [spec, selected],
  );

  const autoLayout = () => {
    if (!spec) return;
    const next = { ...spec };
    delete next.layout;
    setSpec(withFullLayout(next));
    setFitSignal((n) => n + 1);
  };

  // ---------------------------------------------------------------- actions
  const save = useCallback(async (): Promise<boolean> => {
    if (!spec) return false;
    setBusy('save');
    try {
      const toSave = withFullLayout(spec);
      const r = await api.savePipeline(name, toSave);
      setSpec(toSave);
      setSaved(stable(toSave));
      setVersion(r.version);
      setDraft(false);
      api.pipeline(name).then((d) => setYaml(d.yaml), () => {});
      toast('success', `Saved ${name} as version ${r.version}.`);
      return true;
    } catch (e) {
      toast('error', `Save failed: ${errorText(e)}`);
      return false;
    } finally {
      setBusy(null);
    }
  }, [spec, name, toast]);

  const validate = useCallback(async () => {
    if (!spec) return;
    setBusy('validate');
    try {
      const r = await api.validate(spec);
      setValidation(r);
      setValidatedKey(stable({ ...spec, layout: undefined }));
      setBannerOpen(true);
    } catch (e) {
      toast('error', `Validation failed: ${errorText(e)}`);
    } finally {
      setBusy(null);
    }
  }, [spec, toast]);

  const runPreview = useCallback(
    async (port: string) => {
      if (!spec) return;
      setPreview({ port, loading: true });
      try {
        const r = await api.preview(spec, port, 100);
        setPreview({ port, loading: false, result: r });
      } catch (e) {
        setPreview({ port, loading: false, error: e });
      }
    },
    [spec],
  );

  const run = useCallback(async () => {
    if (!spec) return;
    if (dirty) {
      const ok = await save();
      if (!ok) return;
    }
    setBusy('run');
    try {
      const r = await api.startRun(name);
      setLastRun(r.id);
      toast(
        'success',
        <>
          Run <Link to={`/runs/${r.id}`}>#{r.id}</Link> queued for version {r.version}.
        </>,
      );
    } catch (e) {
      toast('error', `Run failed to start: ${errorText(e)}`);
    } finally {
      setBusy(null);
    }
  }, [spec, dirty, save, name, toast]);

  // Ctrl/Cmd+S saves.
  const saveRef = useRef(save);
  saveRef.current = save;
  useEffect(() => {
    const k = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 's') {
        e.preventDefault();
        if (editor) saveRef.current();
      }
    };
    window.addEventListener('keydown', k);
    return () => window.removeEventListener('keydown', k);
  }, [editor]);

  // ---------------------------------------------------------------- render
  if (loadError && !spec) {
    return (
      <div className="page">
        <div className="editor-error">
          <Link to="/pipelines" className="back-link">
            <Icon name="back" size={14} /> Pipelines
          </Link>
          <ErrorBox error={loadError} />
          {yaml ? <pre className="code-block">{yaml}</pre> : null}
        </div>
      </div>
    );
  }
  if (!spec) return <Spinner label="Loading pipeline…" />;

  const step = selected ? spec.steps.find((s) => s.id === selected) ?? null : null;
  const diags = validation?.diagnostics ?? [];
  const warns = validation?.warnings ?? [];
  const globalDiags = diags.filter((d) => !d.step);
  const stale = validation !== null && validatedKey !== specKey;
  const previewPort = step ? step.id : null;

  return (
    <div className="editor">
      <header className="editor-bar">
        <div className="editor-title">
          <Link to="/pipelines" className="crumb">
            Pipelines
          </Link>
          <Icon name="chevron" size={14} className="crumb-sep" />
          <span className="editor-name mono">{name}</span>
          {draft ? <span className="pill pill-blue">new</span> : version !== null ? <span className="version">v{version}</span> : null}
          {readOnly ? <span className="pill pill-neutral">read only</span> : null}
          {dirty ? (
            <span className="dirty" title="Changes not saved to the server">
              <span className="dirty-dot" />
              Unsaved changes
            </span>
          ) : version !== null ? (
            <span className="saved-note">
              <Icon name="check" size={13} /> Saved
            </span>
          ) : null}
        </div>
        <div className="editor-actions">
          {lastRun !== null ? (
            <Link to={`/runs/${lastRun}`} className="btn btn-ghost btn-md">
              <Icon name="runs" /> Run #{lastRun}
            </Link>
          ) : null}
          <Button variant="ghost" icon="panel" onClick={() => openPanel(selected ? 'step' : 'pipeline')} className={panelOpen ? 'btn-on' : ''} title="Show or hide the details panel">
            Details
          </Button>
          <Button variant="ghost" icon="layout" onClick={autoLayout} disabled={readOnly || spec.steps.length === 0} title="Arrange steps left to right">
            Auto-layout
          </Button>
          {editor ? (
            <>
              <Button icon="check" onClick={validate} busy={busy === 'validate'} disabled={spec.steps.length === 0}>
                Validate
              </Button>
              <Button
                icon="eye"
                onClick={() => previewPort && runPreview(previewPort)}
                disabled={!previewPort}
                title={previewPort ? `Preview the output of ${previewPort}` : 'Select a step to preview its output'}
              >
                Preview
              </Button>
              <Button icon="save" onClick={save} busy={busy === 'save'} disabled={!dirty} title="Save a new version (Ctrl+S)">
                Save
              </Button>
              <Button variant="primary" icon="play" onClick={run} busy={busy === 'run'} disabled={spec.steps.length === 0}>
                {dirty ? 'Save & run' : 'Run'}
              </Button>
            </>
          ) : null}
        </div>
      </header>

      <div className="editor-body">
        {paletteOpen ? <Palette types={types} onAdd={(t) => addStep(t)} disabled={readOnly} onClose={() => setPaletteOpen(false)} /> : null}
        <div className="editor-center">
          {validation && bannerOpen ? (
            <div className={`banner ${validation.valid ? (warns.length ? 'banner-warning' : 'banner-ok') : 'banner-error'}`}>
              <Icon name={validation.valid ? 'check' : 'warning'} />
              <div className="banner-body">
                {validation.valid ? (
                  <>
                    <b>Pipeline is valid.</b> {validation.ports.length} ports and {validation.sinks?.length ?? 0} sinks resolved.
                    {warns.length ? ` ${warns.length} warning${warns.length > 1 ? 's' : ''}.` : ''} Select a step to see its columns.
                  </>
                ) : (
                  <>
                    <b>
                      {diags.length} problem{diags.length === 1 ? '' : 's'} found.
                    </b>
                    {globalDiags.length ? (
                      <ul>
                        {globalDiags.map((d, i) => (
                          <li key={i}>{d.message}</li>
                        ))}
                      </ul>
                    ) : null}
                    {diags.length > globalDiags.length ? ' Steps with errors are outlined in red.' : ''}
                  </>
                )}
                {warns
                  .filter((w) => !w.step)
                  .map((w, i) => (
                    <div key={i} className="small">
                      {w.message}
                    </div>
                  ))}
                {stale ? <span className="pill pill-amber">changed since validation</span> : null}
              </div>
              <button className="icon-btn" onClick={() => setBannerOpen(false)} aria-label="Dismiss">
                <Icon name="x" size={14} />
              </button>
            </div>
          ) : null}
          <Canvas
            spec={spec}
            onChange={change}
            selected={selected}
            onSelect={select}
            diagnostics={diags}
            warnings={warns}
            readOnly={readOnly}
            onDropType={(t, at) => addStep(t, at)}
            fitSignal={fitSignal}
            panelOpen={panelOpen}
            showMiniMap={!preview}
          />
          {!paletteOpen ? (
            <button className="palette-open" onClick={() => setPaletteOpen(true)} title="Show the step palette">
              <Icon name="plus" size={15} /> Steps
            </button>
          ) : null}
          {spec.steps.length === 0 ? (
            <div className="canvas-empty">
              <div className="canvas-empty-card">
                <Icon name="pipelines" size={22} />
                <div className="empty-title">Start with a source</div>
                <div className="empty-text">
                  Drag a step from the palette, or click one to add it. Connect output handles (right) to input handles
                  (left); select a step to edit its config.
                </div>
              </div>
            </div>
          ) : null}
          {preview ? (
            <PreviewDrawer state={preview} onClose={() => setPreview(null)} onRefresh={() => runPreview(preview.port)} />
          ) : null}
        </div>
        {panelOpen ? (
        <aside className="side-panel">
          <div className="side-tabs">
            <Tabs<PanelTab>
              value={tab}
              onChange={setTab}
              tabs={[
                { id: 'step', label: 'Step' },
                { id: 'pipeline', label: 'Pipeline' },
                { id: 'yaml', label: 'YAML' },
              ]}
            />
            <button className="icon-btn" onClick={() => setPanelOpen(false)} title="Close the panel" aria-label="Close panel">
              <Icon name="x" size={15} />
            </button>
          </div>
          <div className="side-scroll">
            {tab === 'step' ? (
              step ? (
                <StepPanel
                  spec={spec}
                  step={step}
                  types={types}
                  readOnly={readOnly}
                  validation={validation}
                  stale={stale}
                  diagnostics={diags}
                  warnings={warns}
                  onChange={(s) => setSpec(updateStep(spec, step.id, () => s))}
                  onRename={renameSelected}
                  onDelete={() => {
                    setSpec(removeSteps(spec, [step.id]));
                    select(null);
                  }}
                  onPreview={runPreview}
                  canPreview={editor}
                />
              ) : (
                <div className="panel-hint">
                  <Icon name="info" size={18} />
                  <div>Select a step on the canvas to edit its inputs and config and to see its columns.</div>
                </div>
              )
            ) : tab === 'pipeline' ? (
              <PipelinePanel spec={spec} name={name} version={version} readOnly={readOnly} onChange={change} isNew={draft} />
            ) : (
              <YamlPanel yaml={draft ? null : yaml} version={version} dirty={dirty} />
            )}
          </div>
        </aside>
        ) : null}
      </div>
    </div>
  );
}
