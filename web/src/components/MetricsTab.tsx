import { Activity, ArrowUpRight } from "lucide-react";
import { useState } from "react";
import { metricSeries, metricSnapshot } from "../api";

type Sample = { timestampMs?: number; timestamp_ms?: number; value: number };

function Sparkline({ samples }: { samples: Sample[] }) {
  if (samples.length < 2) return <span className="text-xs text-slate-400">No trend window</span>;
  const values = samples.map((sample) => sample.value);
  const min = Math.min(...values);
  const range = Math.max(...values) - min || 1;
  const points = values.map((value, index) => `${index / (values.length - 1) * 100},${28 - (value - min) / range * 24}`).join(" ");
  return <svg viewBox="0 0 100 32" className="h-9 w-24 overflow-visible" preserveAspectRatio="none"><polyline points={points} fill="none" stroke="currentColor" strokeWidth="2" vectorEffect="non-scaling-stroke" /></svg>;
}

export function MetricsTab() {
  const [instanceID, setInstanceID] = useState("");
  const [values, setValues] = useState<Record<string, number>>({});
  const [series, setSeries] = useState<Record<string, Sample[]>>({});
  const [error, setError] = useState("");
  async function load() {
    if (!instanceID) return setError("Enter an instance ID.");
    try {
      setError("");
      const snapshot = (await metricSnapshot(instanceID)).values ?? {};
      setValues(snapshot);
      const toMs = Date.now();
      const samples = await Promise.all(Object.keys(snapshot).map(async (name) => [name, (await metricSeries(instanceID, name, toMs - 60 * 60 * 1000, toMs)).samples ?? []] as const));
      setSeries(Object.fromEntries(samples));
    } catch (err) { setError(err instanceof Error ? err.message : "Request failed"); }
  }
  return <section className="rounded-xl border border-slate-200 bg-white p-6 shadow-sm">
    <div className="flex flex-col justify-between gap-4 sm:flex-row sm:items-end"><div><p className="text-xs font-semibold tracking-wide text-blue-700">ENGINE METRICS</p><h2 className="mt-1 text-xl font-semibold">Live telemetry snapshot</h2><p className="mt-2 text-sm text-slate-500">Select an instance to inspect the latest Kafka-ingested Prometheus metrics.</p></div><div className="flex gap-2"><input value={instanceID} onChange={(event) => setInstanceID(event.target.value)} onKeyDown={(event) => event.key === "Enter" && load()} placeholder="engine-1" className="w-40 rounded-md border border-slate-300 bg-white px-3 py-2 text-sm outline-none focus:border-blue-600 focus:ring-2 focus:ring-blue-100" /><button onClick={load} className="rounded-md bg-blue-700 px-4 py-2 text-sm font-medium text-white hover:bg-blue-800">Load</button></div></div>
    {error && <p className="mt-4 text-sm text-rose-600">{error}</p>}
    <div className="mt-5 flex items-center justify-between border-y border-slate-100 py-3 text-sm"><span className="text-slate-500">Snapshot fields</span><span className="font-semibold tabular-nums text-slate-700">{Object.keys(values).length}</span></div>
    <div className="mt-5 grid gap-3 sm:grid-cols-2 lg:grid-cols-3">{Object.entries(values).map(([name, value]) => <div key={name} className="rounded-lg border border-slate-200 bg-slate-50 p-4"><div className="flex items-center justify-between text-slate-500"><span className="truncate text-sm">{name}</span><Activity className="size-4 text-blue-600" /></div><div className="mt-5 flex items-end justify-between"><span className="text-3xl font-semibold tabular-nums text-slate-900">{value.toLocaleString(undefined, { maximumFractionDigits: 3 })}</span><ArrowUpRight className="size-4 text-emerald-600" /></div><div className="mt-4 text-blue-600"><Sparkline samples={series[name] ?? []} /></div></div>)}{!Object.keys(values).length && <div className="rounded-lg border border-dashed border-slate-300 p-6 text-sm text-slate-500">Load an instance to view its metrics.</div>}</div>
  </section>;
}
