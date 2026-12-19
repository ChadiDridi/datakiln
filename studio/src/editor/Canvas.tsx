import { useCallback, useEffect, useMemo, useRef, useState, type DragEvent } from 'react';
import {
  Background,
  BackgroundVariant,
  ControlButton,
  Controls,
  MiniMap,
  ReactFlow,
  applyNodeChanges,
  useReactFlow,
  type Connection,
  type Edge,
  type IsValidConnection,
  type NodeChange,
  type EdgeChange,
} from '@xyflow/react';
import type { Diagnostic, PipelineSpec } from '../api';
import {
  acceptsMoreInputs,
  connect,
  disconnect,
  inputHandles,
  inputsOf,
  kindOf,
  outputHandles,
  parseRef,
  positions,
  removeSteps,
  wouldCycle,
} from '../spec';
import { StepNode, type StepNodeType } from './StepNode';

const nodeTypes = { step: StepNode };

export const DRAG_MIME = 'application/x-datakiln-step';

interface Props {
  spec: PipelineSpec;
  onChange: (spec: PipelineSpec) => void;
  selected: string | null;
  onSelect: (id: string | null) => void;
  diagnostics: Diagnostic[];
  warnings: Diagnostic[];
  readOnly: boolean;
  onDropType: (type: string, at: { x: number; y: number }) => void;
  fitSignal: number;
  panelOpen: boolean;
  showMiniMap: boolean;
}

export function Canvas({ spec, onChange, selected, onSelect, diagnostics, warnings, readOnly, onDropType, fitSignal, panelOpen, showMiniMap }: Props) {
  const rf = useReactFlow();
  const pos = useMemo(() => positions(spec), [spec]);

  const derived = useMemo<StepNodeType[]>(() => {
    const errs = new Map<string, string[]>();
    const warns = new Map<string, string[]>();
    for (const d of diagnostics) if (d.step) errs.set(d.step, [...(errs.get(d.step) ?? []), d.message]);
    for (const d of warnings) if (d.step) warns.set(d.step, [...(warns.get(d.step) ?? []), d.message]);
    return spec.steps.map((s) => ({
      id: s.id,
      type: 'step' as const,
      position: pos[s.id] ?? { x: 0, y: 0 },
      selected: s.id === selected,
      data: {
        step: s,
        kind: kindOf(s.type),
        inputs: inputHandles(s),
        outputs: outputHandles(spec, s),
        acceptsMore: acceptsMoreInputs(s) && !readOnly,
        errors: errs.get(s.id) ?? [],
        warnings: warns.get(s.id) ?? [],
        readOnly,
      },
    }));
  }, [spec, pos, selected, diagnostics, warnings, readOnly]);

  // Local node state for smooth dragging; rebuilt from the spec, keeping measurements.
  const [nodes, setNodes] = useState<StepNodeType[]>(derived);
  useEffect(() => {
    setNodes((prev) => {
      const old = new Map(prev.map((n) => [n.id, n]));
      return derived.map((n) => {
        const o = old.get(n.id);
        return o ? { ...n, measured: o.measured, width: o.width, height: o.height } : n;
      });
    });
  }, [derived]);

  const [edgeSel, setEdgeSel] = useState<Set<string>>(new Set());
  const edges = useMemo<Edge[]>(() => {
    const ids = new Set(spec.steps.map((s) => s.id));
    const out: Edge[] = [];
    for (const s of spec.steps) {
      const named = kindOf(s.type) === 'transform' && s.type === 'transform.sql';
      for (const b of inputsOf(s)) {
        const r = parseRef(b.ref);
        if (!ids.has(r.step)) continue;
        const reject = r.port === 'reject';
        const color = reject ? 'var(--reject)' : 'var(--edge)';
        out.push({
          id: `${s.id}:${b.port}`,
          source: r.step,
          sourceHandle: r.port,
          target: s.id,
          targetHandle: b.port,
          className: reject ? 'edge-reject' : '',
          label: named ? b.port : undefined,
          labelBgPadding: [6, 2],
          labelBgBorderRadius: 4,
          style: { stroke: color, strokeWidth: 1.8, strokeDasharray: reject ? '6 4' : undefined },
          deletable: !readOnly,
          selected: edgeSel.has(`${s.id}:${b.port}`),
        });
      }
    }
    return out;
  }, [spec, readOnly, edgeSel]);

  const onNodesChange = useCallback(
    (changes: NodeChange<StepNodeType>[]) => {
      // Removal and selection are driven from the spec; apply the rest locally.
      setNodes((ns) => applyNodeChanges(changes.filter((c) => c.type !== 'remove' && c.type !== 'select'), ns));
    },
    [],
  );

  const onNodeDragStop = useCallback(
    (_: unknown, __: unknown, dragged: StepNodeType[]) => {
      const moved = dragged.some(
        (n) => !pos[n.id] || Math.round(n.position.x) !== Math.round(pos[n.id].x) || Math.round(n.position.y) !== Math.round(pos[n.id].y),
      );
      if (!moved) return;
      const layout = { ...(spec.layout ?? {}) };
      // Pin every node so the auto-layout of the others does not shift when one moves.
      for (const s of spec.steps) if (!layout[s.id] && pos[s.id]) layout[s.id] = [pos[s.id].x, pos[s.id].y];
      for (const n of dragged) layout[n.id] = [Math.round(n.position.x), Math.round(n.position.y)];
      onChange({ ...spec, layout });
    },
    [spec, pos, onChange],
  );

  const onConnect = useCallback(
    (c: Connection) => {
      const next = connect(spec, c.source, c.sourceHandle ?? 'out', c.target, c.targetHandle ?? 'in');
      if (next) onChange(next);
    },
    [spec, onChange],
  );

  const isValidConnection: IsValidConnection = useCallback(
    (c) => c.source !== c.target && !wouldCycle(spec, c.source, c.target),
    [spec],
  );

  const onDelete = useCallback(
    ({ nodes: ns, edges: es }: { nodes: StepNodeType[]; edges: Edge[] }) => {
      let next = spec;
      const removed = new Set(ns.map((n) => n.id));
      for (const e of es) if (!removed.has(e.target)) next = disconnect(next, e.target, e.targetHandle ?? 'in');
      if (ns.length) next = removeSteps(next, ns.map((n) => n.id));
      if (next !== spec) onChange(next);
      setEdgeSel(new Set());
      if (selected && removed.has(selected)) onSelect(null);
    },
    [spec, onChange, selected, onSelect],
  );

  const onEdgesChange = useCallback((changes: EdgeChange[]) => {
    setEdgeSel((sel) => {
      const next = new Set(sel);
      for (const c of changes) if (c.type === 'select') c.selected ? next.add(c.id) : next.delete(c.id);
      return next;
    });
  }, []);

  // Fit once nodes are measured on first load, and when asked (auto-layout). Wide graphs are
  // not shrunk below a readable zoom: they start left-aligned and the rest is a pan away.
  const wrap = useRef<HTMLDivElement>(null);
  const fit = useCallback(
    (duration?: number) => {
      const el = wrap.current;
      const ns = rf.getNodes();
      if (!el || ns.length === 0) return;
      const b = rf.getNodesBounds(ns);
      const pad = 40;
      const w = el.clientWidth;
      const h = el.clientHeight;
      const fitZoom = Math.min((w - 2 * pad) / b.width, (h - 2 * pad) / b.height);
      const zoom = Math.max(0.6, Math.min(1, fitZoom));
      const gw = b.width * zoom;
      const gh = b.height * zoom;
      const x = gw <= w - 2 * pad ? (w - gw) / 2 - b.x * zoom : pad - b.x * zoom;
      const y = gh <= h - 2 * pad ? (h - gh) / 2 - b.y * zoom : pad - b.y * zoom;
      rf.setViewport({ x, y, zoom }, duration ? { duration } : undefined);
    },
    [rf],
  );
  const fitted = useRef(false);
  useEffect(() => {
    if (!fitted.current && nodes.length && nodes.every((n) => n.measured)) {
      fitted.current = true;
      requestAnimationFrame(() => fit());
    }
  }, [nodes, fit]);
  useEffect(() => {
    if (fitSignal) requestAnimationFrame(() => fit(300));
  }, [fitSignal, fit]);

  // Keep the selected step in view when the side panel narrows the canvas.
  useEffect(() => {
    if (!selected) return;
    const id = requestAnimationFrame(() => {
      const el = wrap.current;
      const n = rf.getInternalNode(selected);
      if (!el || !n) return;
      const v = rf.getViewport();
      const left = n.internals.positionAbsolute.x * v.zoom + v.x;
      const right = left + (n.measured.width ?? 172) * v.zoom;
      const w = el.clientWidth;
      let dx = 0;
      if (right > w - 24) dx = w - 24 - right;
      if (left + dx < 24) dx = 24 - left;
      if (dx) rf.setViewport({ ...v, x: v.x + dx }, { duration: 200 });
    });
    return () => cancelAnimationFrame(id);
  }, [selected, rf, panelOpen]);

  const onDragOver = (e: DragEvent) => {
    if (e.dataTransfer.types.includes(DRAG_MIME)) {
      e.preventDefault();
      e.dataTransfer.dropEffect = 'copy';
    }
  };
  const onDrop = (e: DragEvent) => {
    const t = e.dataTransfer.getData(DRAG_MIME);
    if (!t) return;
    e.preventDefault();
    const p = rf.screenToFlowPosition({ x: e.clientX, y: e.clientY });
    onDropType(t, { x: Math.round(p.x - 86), y: Math.round(p.y - 24) });
  };

  return (
    <div className="canvas" ref={wrap} onDragOver={onDragOver} onDrop={onDrop}>
      <ReactFlow<StepNodeType, Edge>
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        onNodesChange={onNodesChange}
        onNodeDragStop={onNodeDragStop}
        onConnect={onConnect}
        isValidConnection={isValidConnection}
        onDelete={onDelete}
        onEdgesChange={onEdgesChange}
        onNodeClick={(_, n) => {
          setEdgeSel(new Set());
          onSelect(n.id);
        }}
        onEdgeClick={() => onSelect(null)}
        onPaneClick={() => {
          setEdgeSel(new Set());
          onSelect(null);
        }}
        nodesDraggable={!readOnly}
        nodesConnectable={!readOnly}
        elementsSelectable
        deleteKeyCode={readOnly ? null : ['Backspace', 'Delete']}
        minZoom={0.2}
        maxZoom={2}
        proOptions={{ hideAttribution: true }}
        defaultEdgeOptions={{ type: 'default' }}
        connectionLineStyle={{ stroke: 'var(--accent)', strokeWidth: 2 }}
        snapToGrid
        snapGrid={[8, 8]}
      >
        <Background variant={BackgroundVariant.Dots} gap={16} size={1.2} color="#cbd5e1" />
        <Controls showInteractive={false} showFitView={false} position="bottom-left">
          <ControlButton onClick={() => fit(300)} title="Fit the pipeline in view" aria-label="fit view">
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round">
              <path d="M4 9V4h5M20 9V4h-5M4 15v5h5M20 15v5h-5" />
            </svg>
          </ControlButton>
        </Controls>
        {showMiniMap ? (
        <MiniMap
          position="bottom-right"
          pannable
          zoomable
          style={{ width: 168, height: 104 }}
          nodeBorderRadius={6}
          nodeColor={(n) => {
            const k = (n.data as { kind?: string }).kind;
            return k === 'source' ? '#3b82f6' : k === 'sink' ? '#10b981' : '#8b5cf6';
          }}
          maskColor="rgba(241,245,249,0.7)"
        />
        ) : null}
      </ReactFlow>
    </div>
  );
}
