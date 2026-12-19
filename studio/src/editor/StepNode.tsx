import { memo, useEffect } from 'react';
import { Handle, Position, useUpdateNodeInternals, type Node, type NodeProps } from '@xyflow/react';
import type { StepSpec } from '../api';
import type { StepKind } from '../spec';
import { Icon } from '../ui';

export interface StepNodeData extends Record<string, unknown> {
  step: StepSpec;
  kind: StepKind;
  inputs: string[];
  outputs: string[];
  /** List (union) or named (sql) inputs: draw a "+" handle for one more. */
  acceptsMore: boolean;
  errors: string[];
  warnings: string[];
  readOnly: boolean;
}

export type StepNodeType = Node<StepNodeData, 'step'>;

const HEAD = 50;
const ROW = 18;

function offsets(n: number, labelled: boolean, height: number) {
  // Labelled ports sit in rows below the header; a single unlabelled port is centred.
  if (!labelled) return Array.from({ length: n }, () => height / 2);
  return Array.from({ length: n }, (_, i) => HEAD + ROW * i + ROW / 2);
}

function StepNodeView({ id, data, selected }: NodeProps<StepNodeType>) {
  const { step, kind, inputs, outputs, acceptsMore, errors, warnings } = data;
  const update = useUpdateNodeInternals();
  const ins = acceptsMore ? [...inputs, '__new'] : inputs;
  const signature = `${ins.join(',')}|${outputs.join(',')}`;
  useEffect(() => update(id), [id, signature, update]);

  const showInLabels = ins.length > 1 || (ins.length === 1 && ins[0] !== 'in');
  const showOutLabels = outputs.length > 1 || (outputs.length === 1 && outputs[0] !== 'out');
  const labelled = showInLabels || showOutLabels;
  const rows = Math.max(ins.length, outputs.length, 1);
  const height = labelled ? HEAD + rows * ROW + 6 : 58;
  const inY = offsets(ins.length, labelled, height);
  const outY = offsets(outputs.length, labelled, height);
  const status = errors.length ? 'error' : warnings.length ? 'warning' : '';

  return (
    <div className={`step-node kind-${kind} ${selected ? 'selected' : ''} ${status}`} style={{ height }}>
      <div className="step-node-head">
        <span className="step-node-icon">
          <Icon name={kind} size={14} />
        </span>
        <span className="step-node-id" title={step.id}>
          {step.id}
        </span>
        {errors.length ? (
          <span className="step-node-flag error" title={errors.join('\n')}>
            !
          </span>
        ) : warnings.length ? (
          <span className="step-node-flag warning" title={warnings.join('\n')}>
            !
          </span>
        ) : null}
      </div>
      <div className="step-node-type">{step.type}</div>

      {ins.map((p, i) => (
        <Handle
          key={`in-${p}`}
          id={p}
          type="target"
          position={Position.Left}
          style={{ top: inY[i] }}
          className={`port port-in ${p === '__new' ? 'port-new' : ''}`}
          title={p === '__new' ? 'Connect to add an input' : `input ${p}`}
        />
      ))}
      {showInLabels
        ? ins.map((p, i) => (
            <span key={`inl-${p}`} className="port-label port-label-in" style={{ top: inY[i] }}>
              {p === '__new' ? '+' : p}
            </span>
          ))
        : null}

      {outputs.map((p, i) => (
        <Handle
          key={`out-${p}`}
          id={p}
          type="source"
          position={Position.Right}
          style={{ top: outY[i] }}
          className={`port port-out ${p === 'reject' ? 'port-reject' : ''}`}
          title={`output ${p}`}
        />
      ))}
      {showOutLabels
        ? outputs.map((p, i) => (
            <span key={`outl-${p}`} className={`port-label port-label-out ${p === 'reject' ? 'reject' : ''}`} style={{ top: outY[i] }}>
              {p}
            </span>
          ))
        : null}

      {errors.length || warnings.length ? (
        <div className={`step-node-msg ${errors.length ? 'error' : 'warning'}`} title={[...errors, ...warnings].join('\n')}>
          {errors[0] ?? warnings[0]}
          {errors.length + warnings.length > 1 ? ` (+${errors.length + warnings.length - 1})` : ''}
        </div>
      ) : null}
    </div>
  );
}

export const StepNode = memo(StepNodeView);
