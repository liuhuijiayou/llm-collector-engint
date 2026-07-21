import { BarChart3, Boxes, ChevronRight, Radio, type LucideIcon } from "lucide-react";
import { type ReactNode, useState } from "react";
import { KVCacheTab } from "./components/KVCacheTab";
import { MetricsTab } from "./components/MetricsTab";

type Tab = { id: string; label: string; description: string; icon: LucideIcon; content: ReactNode };

const tabs: Tab[] = [
  { id: "kv-cache", label: "KV Cache", description: "Block ownership and prefix affinity", icon: Boxes, content: <KVCacheTab /> },
  { id: "metrics", label: "Metrics", description: "Live engine telemetry", icon: BarChart3, content: <MetricsTab /> },
];

export default function App() {
  const [activeID, setActiveID] = useState(tabs[0].id);
  const active = tabs.find((tab) => tab.id === activeID) ?? tabs[0];
  return <main className="min-h-screen bg-slate-50 bg-[linear-gradient(to_right,rgba(15,23,42,.025)_1px,transparent_1px),linear-gradient(to_bottom,rgba(15,23,42,.025)_1px,transparent_1px)] bg-[size:28px_28px] px-5 py-6 text-slate-900 sm:px-8 lg:px-12">
    <div className="mx-auto max-w-7xl"><div className="mb-6 flex items-center gap-2 text-xs text-slate-500"><span>Platform</span><ChevronRight className="size-3" /><span>Inference</span><ChevronRight className="size-3" /><span className="font-medium text-slate-700">Lucario</span></div><header className="flex flex-col gap-5 border-b border-slate-200 pb-7 sm:flex-row sm:items-end sm:justify-between"><div><div className="flex items-center gap-2 text-blue-700"><Radio className="size-4" /><span className="text-xs font-semibold tracking-[.16em]">LUCARIO / ENGINE OBSERVABILITY</span></div><h1 className="mt-3 text-3xl font-semibold tracking-tight">Inference engine insight</h1><p className="mt-2 text-sm text-slate-500">Operational visibility for KV cache residency and engine telemetry.</p></div><div className="flex items-center gap-3"><div className="hidden border-r border-slate-200 pr-3 text-right text-xs text-slate-500 sm:block"><div className="font-medium text-slate-700">Query plane</div><div>gRPC + HTTP</div></div><div className="rounded-md border border-emerald-200 bg-emerald-50 px-3 py-1.5 text-sm font-medium text-emerald-700">● API connected</div></div></header>
      <nav className="mt-7 flex gap-2 overflow-x-auto rounded-lg border border-slate-200 bg-white p-1.5 shadow-sm" role="tablist">{tabs.map((tab) => { const Icon = tab.icon; const selected = tab.id === activeID; return <button key={tab.id} onClick={() => setActiveID(tab.id)} role="tab" aria-selected={selected} className={`flex min-w-48 items-center gap-3 rounded-md px-4 py-3 text-left transition ${selected ? "bg-blue-700 text-white shadow-sm" : "text-slate-600 hover:bg-slate-100 hover:text-slate-900"}`}><Icon className="size-5" /><span><span className="block text-sm font-medium">{tab.label}</span><span className="block text-xs opacity-70">{tab.description}</span></span></button>; })}</nav>
      <section className="mt-6" aria-label={active.label}>{active.content}</section>
    </div>
  </main>;
}
