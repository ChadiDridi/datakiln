import { useEffect, useState, type ReactNode } from 'react';
import { api, type Column, type Diagnostic, type PipelineSpec, type PipelineVersion, type StepSpec, type StepType, type ValidateResult } from '../api';
import {
  formatRef,
  inputHandles,
  inputsOf,
  isValidId,
  kindOf,
  outputHandles,
  portsOf,
  withInputs,
  type InputBinding,
} from '../spec';
import { Button, ColumnList, Empty, fmtTime, Icon, relTime, Spinner } from '../ui';

// ---------------------------------------------------------------- JSON field

/** A monospace JSON editor that only reports valid values. */
export function JsonField({
  value,
  onChange,
  readOnly,
  rows = 10,
  placeholder,
  emptyValue,
}: {
  value: unknown;
  onChange: (v: unknown) => void;
  readOnly: boolean;
  rows?: number;
  placeholder?: string;
  emptyValue?: unknown;
}) {
  const pretty = (v: unknown) => (v === undefined || v === null ? '' : JSON.stringify(v, null, 2));
  const [text, setText] = useState(() => pretty(value));
  const [error, setError] = useState<string | null>(null);

  // Follow outside changes (undo of a whole spec, a new selection) unless the text means the same.
  useEffect(() => {
    setText((t) => {
      try {
        if (t.trim() === '' ? value === undefined || value === null : JSON.stringify(JSON.parse(t)) === JSON.stringify(value)) return t;
      } catch {
        /* keep the user's broken text while they type */
        return t;
      }
      return pretty(value);
    });
  }, [value]);

  const change = (t: string) => {
    setText(t);
    if (t.trim() === '') {
      setError(null);
      onChange(emptyValue);
      return;
    }
    try {
      const v = JSON.parse(t);
      setError(null);
      onChange(v);
    } catch (e) {
      setError((e as Error).message.replace(/^JSON\.parse: /, ''));
    }
  };

  return (
    <div className="json-field">
      <textarea
        className={`code-input ${error ? 'invalid' : ''}`}
        spellCheck={false}
        rows={rows}
        value={text}
        readOnly={readOnly}
        placeholder={placeholder}
        onChange={(e) => change(e.target.value)}
        onBlur={() => {
          // Tidy valid JSON when leaving the field.
          try {
            if (text.trim()) {
              const tidy = JSON.stringify(JSON.parse(text), null, 2);
              if (tidy !== text) setText(tidy);
            }
          } catch {
            /* leave broken text for the user to fix */
          }
        }}
        onKeyDown={(e) => {
          if (e.key === 'Tab' && !readOnly) {
            e.preventDefault();
            const el = e.currentTarget;
            const s = el.selectionStart;
            const next = text.slice(0, s) + '  ' + text.slice(el.selectionEnd);
            change(next);
            requestAnimationFrame(() => el.setSelectionRange(s + 2, s + 2));
          }
        }}
      />
      {error ? (
        <div className="field-error">
          <Icon name="warning" size={13} /> Invalid JSON: {error}. The last valid value is kept.
        </div>
      ) : null}
    </div>
  );
}

function Section({ title, children, aside }: { title: string; children: ReactNode; aside?: ReactNode }) {
  return (
    <section className="panel-section">
      <div className="panel-section-head">
        <span>{title}</span>
        {aside}
      </div>
      {children}
    </section>
  );
}

// ---------------------------------------------------------------- step panel

interface StepPanelProps {
  spec: PipelineSpec;
  step: StepSpec;
  types: StepType[];
  readOnly: boolean;
  validation: ValidateResult | null;
  stale: boolean;
  diagnostics: Diagnostic[];
  warnings: Diagnostic[];
  onChange: (s: StepSpec) => void;
  onRename: (to: string) => string | null;
  onDelete: () => void;
  onPreview: (port: string) => void;
  canPreview: boolean;
}

export function StepPanel(p: StepPanelProps) {
  const { spec, step, readOnly } = p;
  const kind = kindOf(step.type);
  const desc = p.types.find((t) => t.type === step.type)?.description;
  const errors = p.diagnostics.filter((d) => d.step === step.id);
  const warns = p.warnings.filter((d) => d.step === step.id);
  const outs = outputHandles(spec, step);

  return (
    <div className="panel-body">
      <div className={`step-head kind-${kind}`}>
        <span className="step-head-icon">
          <Icon name={kind} size={16} />
        </span>
        <div className="step-head-text">
          <div className="step-head-id mono">{step.id}</div>
          <div className="step-head-type">
            {step.type}
            {desc ? <span className="muted"> · {desc.replace(/`/g, '')}</span> : null}
          </div>
        </div>
      </div>

      {errors.length || warns.length ? (
        <div className="diag-list">
          {errors.map((d, i) => (
            <div key={`e${i}`} className="diag diag-error">
              <Icon name="warning" size={14} />
              {d.message}
            </div>
          ))}
          {warns.map((d, i) => (
            <div key={`w${i}`} className="diag diag-warning">
              <Icon name="info" size={14} />
              {d.message}
            </div>
          ))}
        </div>
      ) : null}

      <Section title="General">
        <IdField id={step.id} readOnly={readOnly} onRename={p.onRename} />
        <label className="field">
          <span className="field-label">Description</span>
          <input
            className="input"
            value={step.description ?? ''}
            readOnly={readOnly}
            placeholder="What this step does"
            onChange={(e) => {
              const v = e.target.value;
              const next = { ...step };
              if (v) next.description = v;
              else delete next.description;
              p.onChange(next);
            }}
          />
        </label>
        {kind !== 'transform' ? (
          <label className="field">
            <span className="field-label">Connection</span>
            <input
              className="input mono"
              value={step.connection ?? ''}
              readOnly={readOnly}
              placeholder={step.type.endsWith('postgres') ? 'e.g. crm' : 'none (files under the data root)'}
              onChange={(e) => {
                const v = e.target.value.trim();
                const next = { ...step };
                if (v) next.connection = v;
                else delete next.connection;
                p.onChange(next);
              }}
            />
          </label>
        ) : null}
      </Section>

      {portsOf(step.type).mode !== 'none' ? (
        <Section title="Inputs">
          <InputsEditor spec={spec} step={step} readOnly={readOnly} onChange={p.onChange} />
        </Section>
      ) : null}

      <Section title="Config" aside={<span className="muted small">JSON</span>}>
        <JsonField
          key={step.id}
          value={step.config}
          readOnly={readOnly}
          rows={Math.min(16, Math.max(6, JSON.stringify(step.config ?? {}, null, 2).split('\n').length + 1))}
          placeholder="{ }"
          onChange={(v) => {
            const next = { ...step };
            if (v === undefined) delete next.config;
            else next.config = v;
            p.onChange(next);
          }}
        />
      </Section>

      <Section
        title="Schema"
        aside={p.validation ? (p.stale ? <span className="pill pill-amber">changed since validation</span> : null) : null}
      >
        <SchemaView step={step} outs={outs} validation={p.validation} onPreview={p.onPreview} canPreview={p.canPreview} />
      </Section>

      {!readOnly ? (
        <div className="panel-footer">
          <Button variant="danger" size="sm" icon="trash" onClick={p.onDelete}>
            Delete step
          </Button>
        </div>
      ) : null}
    </div>
  );
}

function IdField({ id, readOnly, onRename }: { id: string; readOnly: boolean; onRename: (to: string) => string | null }) {
  const [draft, setDraft] = useState(id);
  const [error, setError] = useState<string | null>(null);
  useEffect(() => {
    setDraft(id);
    setError(null);
  }, [id]);
  const commit = () => {
    const v = draft.trim();
    if (v === id) return setError(null);
    if (!isValidId(v)) return setError('Lowercase letters, digits and “_”, starting with a letter.');
    const err = onRename(v);
    setError(err);
  };
  return (
    <label className="field">
      <span className="field-label">Id</span>
      <input
        className={`input mono ${error ? 'invalid' : ''}`}
        value={draft}
        readOnly={readOnly}
        onChange={(e) => setDraft(e.target.value)}
        onBlur={commit}
        onKeyDown={(e) => {
          if (e.key === 'Enter') commit();
          if (e.key === 'Escape') {
            setDraft(id);
            setError(null);
          }
        }}
      />
      {error ? <span className="field-error">{error}</span> : <span className="field-hint">References to this step follow a rename.</span>}
    </label>
  );
}

function InputsEditor({ spec, step, readOnly, onChange }: { spec: PipelineSpec; step: StepSpec; readOnly: boolean; onChange: (s: StepSpec) => void }) {
  const mode = portsOf(step.type).mode;
  const bindings = inputsOf(step);
  const options: string[] = [];
  for (const s of spec.steps) {
    if (s.id === step.id) continue;
    for (const port of outputHandles(spec, s)) options.push(formatRef(s.id, port));
  }

  const set = (bs: InputBinding[]) => onChange(withInputs(step, bs));
  const refSelect = (value: string, f: (v: string) => void) => (
    <select className="select mono" value={value} disabled={readOnly} onChange={(e) => f(e.target.value)}>
      <option value="">— not connected —</option>
      {value && !options.includes(value) ? <option value={value}>{value} (unknown)</option> : null}
      {options.map((o) => (
        <option key={o} value={o}>
          {o}
        </option>
      ))}
    </select>
  );

  if (mode === 'fixed') {
    const ports = inputHandles(step);
    return (
      <div className="inputs">
        {ports.map((port) => {
          const b = bindings.find((x) => x.port === port);
          return (
            <div key={port} className="input-row">
              <span className="input-port mono">{port}</span>
              {refSelect(b?.ref ?? '', (v) => {
                const rest = bindings.filter((x) => x.port !== port);
                const order = ports;
                set([...rest, { port, ref: v }].sort((a, c) => order.indexOf(a.port) - order.indexOf(c.port)));
              })}
            </div>
          );
        })}
      </div>
    );
  }

  // list (union) or named (sql) inputs
  return (
    <div className="inputs">
      {bindings.length === 0 ? <div className="muted small">No inputs yet. Connect steps on the canvas or add one here.</div> : null}
      {bindings.map((b, i) => (
        <div key={i} className="input-row">
          {mode === 'named' ? (
            <PortNameField
              name={b.port}
              readOnly={readOnly}
              taken={bindings.filter((_, j) => j !== i).map((x) => x.port)}
              onCommit={(name) => set(bindings.map((x, j) => (j === i ? { ...x, port: name } : x)))}
            />
          ) : (
            <span className="input-port mono">{i}</span>
          )}
          {refSelect(b.ref, (v) => set(bindings.map((x, j) => (j === i ? { ...x, ref: v } : x))))}
          {!readOnly ? (
            <button className="icon-btn" title="Remove input" onClick={() => set(bindings.filter((_, j) => j !== i))}>
              <Icon name="x" size={14} />
            </button>
          ) : null}
        </div>
      ))}
      {!readOnly && options.length ? (
        <Button
          size="sm"
          variant="ghost"
          icon="plus"
          onClick={() => {
            const ref = options.find((o) => !bindings.some((b) => b.ref === o)) ?? options[0];
            let name = ref.split('.')[0];
            let k = 2;
            while (bindings.some((b) => b.port === name)) name = `${ref.split('.')[0]}_${k++}`;
            // Keep the binding even before it is connected: withInputs drops empty refs.
            set([...bindings, { port: mode === 'named' ? name : `in${bindings.length}`, ref }]);
          }}
        >
          Add input
        </Button>
      ) : null}
      {mode === 'named' ? <div className="field-hint">Each input is a table in the query, by the name on the left.</div> : null}
    </div>
  );
}

/** A named (sql) input's table name: edited as a draft, committed on blur or Enter when valid
 *  and unique, so intermediate keystrokes never collide with another input. */
function PortNameField({ name, taken, readOnly, onCommit }: { name: string; taken: string[]; readOnly: boolean; onCommit: (n: string) => void }) {
  const [draft, setDraft] = useState(name);
  const [error, setError] = useState<string | null>(null);
  useEffect(() => {
    setDraft(name);
    setError(null);
  }, [name]);
  const commit = () => {
    const v = draft.trim();
    if (v === name) return setError(null);
    if (!isValidId(v)) return setError('lowercase letters, digits, _');
    if (taken.includes(v)) return setError('already used');
    setError(null);
    onCommit(v);
  };
  return (
    <input
      className={`input input-sm mono input-port-name ${error ? 'invalid' : ''}`}
      value={draft}
      readOnly={readOnly}
      title={error ? `Table name: ${error}` : 'Table name in the query (Enter to apply)'}
      onChange={(e) => setDraft(e.target.value)}
      onBlur={commit}
      onKeyDown={(e) => {
        if (e.key === 'Enter') commit();
        if (e.key === 'Escape') {
          setDraft(name);
          setError(null);
        }
      }}
    />
  );
}

function SchemaView({
  step,
  outs,
  validation,
  onPreview,
  canPreview,
}: {
  step: StepSpec;
  outs: string[];
  validation: ValidateResult | null;
  onPreview: (port: string) => void;
  canPreview: boolean;
}) {
  const kind = kindOf(step.type);
  const portCols = (port: string): Column[] | undefined =>
    validation?.ports.find((p) => p.port === formatRef(step.id, port))?.columns;
  const blocks: { label: string; port: string; cols?: Column[] }[] =
    kind === 'sink'
      ? [{ label: 'Written columns', port: step.id, cols: validation?.sinks?.find((s) => s.step === step.id)?.columns }]
      : outs.map((o) => ({ label: `Port ${o}`, port: formatRef(step.id, o), cols: portCols(o) }));

  return (
    <div className="schema">
      {!validation ? <div className="muted small">Validate the pipeline to see the columns of each port.</div> : null}
      {validation && !validation.valid ? <div className="muted small">The last validation failed: fix the errors to see columns.</div> : null}
      {blocks.map((b) => (
        <div key={b.port} className="schema-port">
          <div className="schema-port-head">
            <span className={`port-name ${b.port.endsWith('.reject') ? 'reject' : ''}`}>
              {b.label}
              {b.cols ? <span className="muted"> · {b.cols.length} columns</span> : null}
            </span>
            {canPreview ? (
              <Button size="sm" variant="ghost" icon="eye" onClick={() => onPreview(b.port)}>
                Preview
              </Button>
            ) : null}
          </div>
          {b.cols ? <ColumnList columns={b.cols} /> : null}
        </div>
      ))}
    </div>
  );
}

// ---------------------------------------------------------------- pipeline panel

export function PipelinePanel({
  spec,
  name,
  version,
  readOnly,
  onChange,
  isNew,
}: {
  spec: PipelineSpec;
  name: string;
  version: number | null;
  readOnly: boolean;
  onChange: (s: PipelineSpec) => void;
  isNew: boolean;
}) {
  const [versions, setVersions] = useState<PipelineVersion[] | null>(null);
  useEffect(() => {
    if (isNew) return setVersions([]);
    api.versions(name).then(setVersions, () => setVersions([]));
  }, [name, version, isNew]);
  const counts = { source: 0, transform: 0, sink: 0 };
  for (const s of spec.steps) counts[kindOf(s.type)]++;

  return (
    <div className="panel-body">
      <Section title="Pipeline">
        <label className="field">
          <span className="field-label">Name</span>
          <input className="input mono" value={name} readOnly />
        </label>
        <label className="field">
          <span className="field-label">Description</span>
          <textarea
            className="textarea"
            rows={3}
            readOnly={readOnly}
            value={spec.metadata.description ?? ''}
            placeholder="What this pipeline produces"
            onChange={(e) => {
              const metadata = { ...spec.metadata };
              if (e.target.value) metadata.description = e.target.value;
              else delete metadata.description;
              onChange({ ...spec, metadata });
            }}
          />
        </label>
        <div className="stat-row">
          <div className="stat">
            <span className="stat-value kind-source">{counts.source}</span>
            <span className="stat-label">sources</span>
          </div>
          <div className="stat">
            <span className="stat-value kind-transform">{counts.transform}</span>
            <span className="stat-label">transforms</span>
          </div>
          <div className="stat">
            <span className="stat-value kind-sink">{counts.sink}</span>
            <span className="stat-label">sinks</span>
          </div>
        </div>
      </Section>
      <Section title="Parameters" aside={<span className="muted small">JSON</span>}>
        <JsonField
          value={spec.params}
          readOnly={readOnly}
          rows={Math.min(12, Math.max(4, JSON.stringify(spec.params ?? {}, null, 2).split('\n').length + 1))}
          placeholder={'{ "run_date": { "type": "date", "default": "2026-01-01" } }'}
          onChange={(v) => {
            const next = { ...spec };
            if (v === undefined || (typeof v === 'object' && v && Object.keys(v).length === 0)) delete next.params;
            else next.params = v as PipelineSpec['params'];
            onChange(next);
          }}
        />
        <div className="field-hint">
          Types: string, int, float, bool, date. Use them in configs as <code>{'${name}'}</code>.
        </div>
      </Section>
      <Section title="Versions">
        {!versions ? (
          <Spinner />
        ) : versions.length === 0 ? (
          <div className="muted small">Not saved yet.</div>
        ) : (
          <table className="mini-table">
            <tbody>
              {versions.slice(0, 12).map((v) => (
                <tr key={v.version}>
                  <td>
                    <span className="version">v{v.version}</span>
                  </td>
                  <td title={fmtTime(v.created_at)}>{relTime(v.created_at)}</td>
                  <td className="muted">{v.created_by}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </Section>
    </div>
  );
}

export function YamlPanel({ yaml, version, dirty }: { yaml: string | null; version: number | null; dirty: boolean }) {
  if (yaml === null) return <Empty icon="code" title="Not saved yet">Save the pipeline to see its stored YAML.</Empty>;
  return (
    <div className="panel-body">
      <div className="yaml-note">
        Stored YAML of <span className="version">v{version}</span>
        {dirty ? <span className="pill pill-amber">unsaved changes not shown</span> : null}
      </div>
      <pre className="code-block">{yaml}</pre>
    </div>
  );
}
