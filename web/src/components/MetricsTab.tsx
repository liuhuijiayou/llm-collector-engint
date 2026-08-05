import { Activity } from "lucide-react";
import { useRef, useState } from "react";
import { metricHistory, type MetricFamily, type MetricHistoryInstance } from "../api";

const colors = ["#2563eb", "#059669", "#dc2626", "#7c3aed", "#d97706", "#0891b2", "#db2777", "#4f46e5"];

type Point = { timestamp: number; value: number };
type Series = { name: string; points: Point[] };

function familyValue(family?: MetricFamily) {
  const values = family?.samples.map((sample) => sample.value).filter((value): value is number => value !== null && Number.isFinite(value)) ?? [];
  return values.length ? values.reduce((sum, value) => sum + value, 0) / values.length : null;
}

function metricSeries(instances: MetricHistoryInstance[], metricName: string): Series[] {
  return instances.map((instance) => ({
    name: `${instance.cluster}/${instance.pod_uid}`,
    points: instance.observations.flatMap((observation) => {
      const value = familyValue(observation.metrics[metricName]);
      return value === null ? [] : [{ timestamp: observation.observed_ms, value }];
    }),
  })).filter((series) => series.points.length > 0);
}

function TrendChart({ title, series, fromMs, toMs }: { title: string; series: Series[]; fromMs: number; toMs: number }) {
  const values = series.flatMap((item) => item.points.map((point) => point.value));
  if (!values.length) return <div className="rounded-lg border border-dashed border-slate-300 p-6 text-sm text-slate-500">No {title} samples in this window.</div>;
  const min = Math.min(...values);
  const max = Math.max(...values);
  const range = max - min || 1;
  const width = 900;
  const height = 260;
  return <section className="rounded-lg border border-slate-200 bg-white p-4">
    <div className="mb-3 flex items-center justify-between"><div><h3 className="font-semibold text-slate-800">{title}</h3><p className="text-xs text-slate-500">{series.length} instances · min {min.toFixed(3)} · max {max.toFixed(3)}</p></div><Activity className="size-5 text-blue-600" /></div>
    <svg viewBox={`0 0 ${width} ${height}`} className="h-64 w-full overflow-visible" preserveAspectRatio="none" role="img" aria-label={`${title} trends`}>
      {[0, 1, 2, 3, 4].map((line) => <line key={line} x1="0" x2={width} y1={line * height / 4} y2={line * height / 4} stroke="#e2e8f0" strokeWidth="1" />)}
      {series.map((item, index) => <polyline key={item.name} points={item.points.map((point) => {
        const x = (point.timestamp - fromMs) / Math.max(1, toMs - fromMs) * width;
        const y = height - (point.value - min) / range * height;
        return `${x},${y}`;
      }).join(" ")} fill="none" stroke={colors[index % colors.length]} strokeWidth="1.5" opacity="0.75"><title>{item.name}</title></polyline>)}
    </svg>
    <div className="mt-3 flex flex-wrap gap-x-4 gap-y-1 text-xs text-slate-500">{series.slice(0, 16).map((item, index) => <span key={item.name} className="flex items-center gap-1.5"><span className="size-2 rounded-full" style={{ backgroundColor: colors[index % colors.length] }} />{item.name}</span>)}{series.length > 16 && <span>+{series.length - 16} more</span>}</div>
  </section>;
}

export function MetricsTab() {
  const [model, setModel] = useState("");
  const [minutes, setMinutes] = useState(10);
  const [instances, setInstances] = useState<MetricHistoryInstance[]>([]);
  const [selectedMetrics, setSelectedMetrics] = useState<string[]>([]);
  const [window, setWindow] = useState({ fromMs: 0, toMs: 0 });
	const [loading, setLoading] = useState(false);
	const [error, setError] = useState("");
	const requestController = useRef<AbortController>(null);

	async function load() {
		requestController.current?.abort();
		requestController.current = null;
		const requestedModel = model.trim();
		if (!requestedModel) {
			setLoading(false);
			return setError("Enter a model name.");
		}
		const controller = new AbortController();
		requestController.current = controller;
		setLoading(true);
    setError("");
    try {
      const toMs = Date.now();
      const fromMs = toMs - minutes * 60_000;
      const grouped = new Map<string, MetricHistoryInstance>();
      let cursor = "";
      do {
			const page = await metricHistory(requestedModel, fromMs, toMs, cursor, controller.signal);
        for (const instance of page.instances ?? []) {
          const key = `${instance.cluster}/${instance.pod_uid}`;
          const existing = grouped.get(key);
          if (existing) existing.observations.push(...instance.observations);
          else grouped.set(key, { ...instance, observations: [...instance.observations] });
        }
        cursor = page.next_cursor ?? "";
      } while (cursor);
      setInstances([...grouped.values()]);
      setSelectedMetrics([]);
      setWindow({ fromMs, toMs });
	} catch (err) {
		if (controller.signal.aborted) return;
		setError(err instanceof Error ? err.message : "Request failed");
	} finally {
		if (requestController.current === controller) setLoading(false);
	}
  }

  const metricNames = [...new Set(instances.flatMap((instance) => instance.observations.flatMap((observation) => Object.keys(observation.metrics))))].sort();
  return <section className="rounded-xl border border-slate-200 bg-white p-6 shadow-sm">
    <div className="flex flex-col justify-between gap-4 sm:flex-row sm:items-end">
      <div><p className="text-xs font-semibold tracking-wide text-blue-700">ENGINE METRICS</p><h2 className="mt-1 text-xl font-semibold">Model instance trends</h2><p className="mt-2 text-sm text-slate-500">Compare selected metrics for every instance in a recent time window.</p></div>
      <div className="flex flex-wrap gap-2"><input value={model} onChange={(event) => setModel(event.target.value)} onKeyDown={(event) => event.key === "Enter" && load()} placeholder="model name" className="w-48 rounded-md border border-slate-300 bg-white px-3 py-2 text-sm outline-none focus:border-blue-600 focus:ring-2 focus:ring-blue-100" /><select value={minutes} onChange={(event) => setMinutes(Number(event.target.value))} className="rounded-md border border-slate-300 bg-white px-3 py-2 text-sm"><option value={10}>Last 10 minutes</option><option value={30}>Last 30 minutes</option><option value={60}>Last 60 minutes</option></select><button onClick={load} disabled={loading} className="rounded-md bg-blue-700 px-4 py-2 text-sm font-medium text-white hover:bg-blue-800 disabled:opacity-50">{loading ? "Loading…" : "Load"}</button></div>
    </div>
    {error && <p className="mt-4 text-sm text-rose-600">{error}</p>}
    <div className="mt-5 flex items-center justify-between border-y border-slate-100 py-3 text-sm"><span className="text-slate-500">Instances with history</span><span className="font-semibold tabular-nums text-slate-700">{instances.length}</span></div>
    {window.toMs > 0 && <fieldset className="mt-5 rounded-lg border border-slate-200 p-4">
      <legend className="px-1 text-sm font-medium text-slate-700">Metrics</legend>
      {metricNames.length > 0 ? <div className="flex max-h-40 flex-wrap gap-x-5 gap-y-2 overflow-y-auto">{metricNames.map((metric) => <label key={metric} className="flex items-center gap-2 text-sm text-slate-600">
        <input type="checkbox" checked={selectedMetrics.includes(metric)} onChange={(event) => setSelectedMetrics((selected) => event.target.checked ? [...selected, metric] : selected.filter((item) => item !== metric))} />
        {metric}
      </label>)}</div> : <p className="text-sm text-slate-500">No metrics are available in this window.</p>}
    </fieldset>}
    <div className="mt-5 grid gap-5">{window.toMs === 0
      ? <div className="rounded-lg border border-dashed border-slate-300 p-6 text-sm text-slate-500">Choose a model to load recent metrics.</div>
      : selectedMetrics.length === 0
        ? <div className="rounded-lg border border-dashed border-slate-300 p-6 text-sm text-slate-500">Select one or more metrics to display.</div>
        : selectedMetrics.map((metric) => <TrendChart key={metric} title={metric} series={metricSeries(instances, metric)} {...window} />)}
    </div>
  </section>;
}
