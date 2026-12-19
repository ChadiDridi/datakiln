import { useState } from 'react';
import type { StepType } from '../api';
import { kindOf, type StepKind } from '../spec';
import { Icon } from '../ui';
import { DRAG_MIME } from './Canvas';

const GROUPS: { kind: StepKind; label: string }[] = [
  { kind: 'source', label: 'Sources' },
  { kind: 'transform', label: 'Transforms' },
  { kind: 'sink', label: 'Sinks' },
];

export function Palette({ types, onAdd, disabled, onClose }: { types: StepType[]; onAdd: (type: string) => void; disabled: boolean; onClose: () => void }) {
  const [q, setQ] = useState('');
  const query = q.trim().toLowerCase();
  const shown = types.filter((t) => !query || t.type.includes(query) || t.description.toLowerCase().includes(query));
  return (
    <aside className="palette">
      <div className="palette-head">
        <div className="palette-title">
          <span className="panel-title">Steps</span>
          <button className="icon-btn" onClick={onClose} title="Hide the palette" aria-label="Hide palette">
            <Icon name="back" size={14} />
          </button>
        </div>
        <input className="input input-sm" placeholder="Search steps…" value={q} onChange={(e) => setQ(e.target.value)} />
      </div>
      <div className="palette-list">
        {GROUPS.map((g) => {
          const items = shown.filter((t) => kindOf(t.type) === g.kind).sort((a, b) => a.type.localeCompare(b.type));
          if (!items.length) return null;
          return (
            <div key={g.kind} className="palette-group">
              <div className={`palette-group-title kind-${g.kind}`}>
                <Icon name={g.kind} size={13} />
                {g.label}
              </div>
              {items.map((t) => (
                <button
                  key={t.type}
                  className={`palette-item kind-${g.kind}`}
                  disabled={disabled}
                  draggable={!disabled}
                  onDragStart={(e) => {
                    e.dataTransfer.setData(DRAG_MIME, t.type);
                    e.dataTransfer.effectAllowed = 'copy';
                  }}
                  onClick={() => onAdd(t.type)}
                  title={disabled ? 'Your role cannot edit pipelines' : 'Click to add, or drag onto the canvas'}
                >
                  <span className="palette-item-name">{t.type.split('.')[1]}</span>
                  <span className="palette-item-desc">{t.description.replace(/`/g, '')}</span>
                </button>
              ))}
            </div>
          );
        })}
        {shown.length === 0 ? <div className="muted small pad">No step type matches “{q}”.</div> : null}
      </div>
    </aside>
  );
}
