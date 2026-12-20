import { useEffect, useMemo, useState } from 'react';
import { api, type Lineage, type LineageEdge } from '../api';
import { Link, navigate } from '../router';
import { Empty, ErrorBox, fmtNum, fmtTime, Icon, Spinner } from '../ui';

/** Which pipelines read and write which datasets, from each pipeline's latest succeeded run. */
export function LineagePage({ search }: { search: string }) {
  const focus = new URLSearchParams(search).get('dataset') ?? '';
  const [data, setData] = useState<Lineage | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [filter, setFilter] = useState('');

  useEffect(() => {
    setData(null);
    api.lineage(focus || undefined).then(setData, setError);
  }, [focus]);

  const flows = useMemo(() => {
    if (!data) return [];
    const by = new Map<string, { ins: LineageEdge[]; outs: LineageEdge[] }>();
    for (const e of data.edges) {
      const f = by.get(e.pipeline) ?? { ins: [], outs: [] };
      (e.direction === 'in' ? f.ins : f.outs).push(e);
      by.set(e.pipeline, f);
    }
    const q = filter.trim().toLowerCase();
    return [...by.entries()]
      .map(([pipeline, f]) => ({ pipeline, ...f }))
      .filter((f) => !q || f.pipeline.includes(q) || [...f.ins, ...f.outs].some((e) => e.dataset.toLowerCase().includes(q)));
  }, [data, filter]);

  const readers = useMemo(() => {
    const m = new Map<string, string[]>();
    for (const e of data?.edges ?? []) if (e.direction === 'in') m.set(e.dataset, [...(m.get(e.dataset) ?? []), e.pipeline]);
    return m;
  }, [data]);

  const pick = (dataset: string) => navigate(`/lineage?dataset=${encodeURIComponent(dataset)}`);

  return (
    <div className="page">
      <div className="page-header">
        <div>
          <h1>Lineage</h1>
          <p className="subtitle">
            Datasets each pipeline read and wrote in its latest succeeded run. Click a dataset to see only the
            pipelines that touch it.
          </p>
        </div>
        <div className="page-actions">
          <input className="input" placeholder="Filter pipelines and datasets" value={filter} onChange={(e) => setFilter(e.target.value)} />
        </div>
      </div>
      {focus ? (
        <div className="lineage-focus">
          Showing pipelines that read or write <span className="mono strong">{focus}</span>
          <Link to="/lineage" className="small">
            Show all
          </Link>
        </div>
      ) : null}
      {error ? <ErrorBox error={error} /> : null}
      {!data && !error ? <Spinner /> : null}
      {data && flows.length === 0 ? (
        <Empty icon="pipelines" title="No lineage yet">
          Lineage is recorded when a pipeline run succeeds.
        </Empty>
      ) : null}
      <div className="lineage">
        {flows.map((f) => (
          <div className="flow card" key={f.pipeline}>
            <div className="flow-side">
              {f.ins.map((e) => (
                <DatasetChip key={e.step} edge={e} data={data!} onPick={pick} />
              ))}
            </div>
            <div className="flow-arrow">
              <Icon name="chevron" />
            </div>
            <div className="flow-pipeline">
              <Link to={`/pipelines/${encodeURIComponent(f.pipeline)}`} className="mono strong">
                {f.pipeline}
              </Link>
              <div className="small muted">
                <Link to={`/runs/${f.ins[0]?.run_id ?? f.outs[0]?.run_id}`}>run #{f.ins[0]?.run_id ?? f.outs[0]?.run_id}</Link>
                {' · '}
                {fmtTime(f.outs[0]?.finished_at ?? f.ins[0]?.finished_at ?? null)}
              </div>
            </div>
            <div className="flow-arrow">
              <Icon name="chevron" />
            </div>
            <div className="flow-side">
              {f.outs.map((e) => (
                <DatasetChip key={e.step} edge={e} data={data!} onPick={pick} readBy={readers.get(e.dataset)} />
              ))}
            </div>
          </div>
        ))}
      </div>
    </div>
  );
}

function DatasetChip({
  edge,
  data,
  onPick,
  readBy,
}: {
  edge: LineageEdge;
  data: Lineage;
  onPick: (dataset: string) => void;
  readBy?: string[];
}) {
  const d = data.datasets.find((x) => x.id === edge.dataset);
  const kind = d?.kind ?? edge.dataset.split(':')[0];
  const name = d ? (d.connection ? `${d.connection}/${d.name}` : d.name) : edge.dataset;
  const short = kind === 'file' ? name.split('/').slice(-2).join('/') : name;
  return (
    <button className="dataset" title={edge.dataset} onClick={() => onPick(edge.dataset)}>
      <span className={`tag tag-${kind}`}>{kind}</span>
      <span className="mono dataset-name">{short}</span>
      <span className="small muted">
        {edge.step}
        {edge.rows !== null ? ` · ${fmtNum(edge.rows)} ${edge.rows === 1 ? 'row' : 'rows'}` : ''}
        {readBy?.length ? ` · read by ${readBy.join(', ')}` : ''}
      </span>
    </button>
  );
}
