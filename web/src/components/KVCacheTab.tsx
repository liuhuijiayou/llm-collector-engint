import { Boxes, Search } from "lucide-react";
import { useEffect, useState } from "react";
import { listInstances, matchPrefix, type Instance } from "../api";

const idOf = (instance: Instance) => instance.instanceId ?? instance.instance_id ?? "unknown";
const blocksOf = (instance: Instance) => instance.totalBlocks ?? instance.total_blocks ?? 0;

export function KVCacheTab() {
  const [instances, setInstances] = useState<Instance[]>([]);
  const [hashes, setHashes] = useState("");
  const [results, setResults] = useState<Awaited<ReturnType<typeof matchPrefix>>["results"]>([]);
  const [error, setError] = useState("");
  const totalBlocks = instances.reduce((total, instance) => total + blocksOf(instance), 0);

  const refresh = () => listInstances().then(setInstances).catch((err: Error) => setError(err.message));
  useEffect(() => { void refresh(); }, []);

  async function submit() {
    const values = hashes.split(",").map((value) => Number(value.trim())).filter(Number.isFinite);
    if (!values.length) return setError("Enter comma-separated block hashes.");
    try {
      setError("");
      setResults((await matchPrefix(values)).results ?? []);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Request failed");
    }
  }

  return <div className="grid gap-5 xl:grid-cols-[1.2fr_.8fr]">
    <section className="rounded-xl border border-slate-200 bg-white p-6 shadow-sm">
      <div className="flex items-center justify-between"><div><p className="text-xs font-semibold tracking-wide text-blue-700">LIVE KV INDEX</p><h2 className="mt-1 text-xl font-semibold">Cache ownership</h2></div><button onClick={refresh} className="rounded-md border border-slate-300 px-3 py-2 text-sm font-medium text-slate-700 hover:bg-slate-50">Refresh</button></div>
      <div className="mt-5 grid grid-cols-2 divide-x divide-slate-200 rounded-lg border border-slate-200 bg-slate-50"><div className="px-4 py-3"><div className="text-xs font-medium text-slate-500">TRACKED INSTANCES</div><div className="mt-1 text-2xl font-semibold tabular-nums">{instances.length}</div></div><div className="px-4 py-3"><div className="text-xs font-medium text-slate-500">TOTAL CACHED BLOCKS</div><div className="mt-1 text-2xl font-semibold tabular-nums">{totalBlocks.toLocaleString()}</div></div></div>
      <div className="mt-6 overflow-hidden rounded-lg border border-slate-200"><table className="w-full text-left text-sm"><thead className="bg-slate-50 text-xs font-semibold tracking-wide text-slate-500"><tr><th className="px-4 py-3">INSTANCE</th><th className="px-4 py-3 text-right">CACHED BLOCKS</th><th className="hidden px-4 py-3 sm:table-cell">CACHE SHARE</th></tr></thead><tbody className="divide-y divide-slate-100">{instances.map((instance) => { const blocks = blocksOf(instance); const share = totalBlocks ? blocks / totalBlocks * 100 : 0; return <tr key={idOf(instance)} className="bg-white hover:bg-slate-50"><td className="px-4 py-3 font-medium text-slate-700"><span className="inline-flex items-center gap-2"><Boxes className="size-4 text-blue-600" />{idOf(instance)}</span></td><td className="px-4 py-3 text-right font-semibold tabular-nums">{blocks.toLocaleString()}</td><td className="hidden px-4 py-3 sm:table-cell"><div className="flex items-center gap-3"><div className="h-1.5 min-w-20 flex-1 overflow-hidden rounded-full bg-slate-100"><div className="h-full rounded-full bg-blue-600" style={{ width: `${share}%` }} /></div><span className="w-10 text-right text-xs tabular-nums text-slate-500">{share.toFixed(0)}%</span></div></td></tr>; })}</tbody></table>{!instances.length && <div className="p-6 text-sm text-slate-500">No KV instances reported yet.</div>}</div>
    </section>
    <section className="rounded-xl border border-slate-200 bg-white p-6 shadow-sm">
      <p className="text-xs font-semibold tracking-wide text-blue-700">PREFIX MATCH</p><h2 className="mt-1 text-xl font-semibold">Find warm engines</h2>
      <label className="mt-6 block text-sm font-medium text-slate-700">Block hashes</label>
      <textarea value={hashes} onChange={(event) => setHashes(event.target.value)} placeholder="101, 102, 103" className="mt-2 min-h-28 w-full rounded-md border border-slate-300 bg-white p-3 text-sm outline-none placeholder:text-slate-400 focus:border-blue-600 focus:ring-2 focus:ring-blue-100" />
      <button onClick={submit} className="mt-3 flex w-full items-center justify-center gap-2 rounded-md bg-blue-700 px-4 py-3 text-sm font-medium text-white hover:bg-blue-800"><Search className="size-4" />Match prefix</button>
      {error && <p className="mt-3 text-sm text-rose-600">{error}</p>}
      <div className="mt-5 space-y-2">{results?.map((result, position) => { const ratio = result.matchRatio ?? result.match_ratio ?? 0; return <div key={result.instanceId ?? result.instance_id} className={`rounded-md border px-3 py-3 text-sm ${position === 0 ? "border-blue-200 bg-blue-50" : "border-slate-200 bg-slate-50"}`}><div className="flex items-center justify-between"><span className="font-medium text-slate-700">{result.instanceId ?? result.instance_id}</span><span className="font-medium text-blue-700">{result.matchedBlocks ?? result.matched_blocks} blocks · {ratio.toFixed(0)}%</span></div><div className="mt-2 h-1.5 overflow-hidden rounded-full bg-white"><div className="h-full rounded-full bg-blue-600" style={{ width: `${ratio}%` }} /></div></div>; })}</div>
    </section>
  </div>;
}
