import { Server, Box, Database, HeartPulse } from "lucide-react";
import { Card, CardContent } from "@/components/ui/card";
import { Skeleton } from "@/components/ui/skeleton";
import type { EngineInfo } from "../types";

interface OverviewCardsProps {
  engines: EngineInfo[];
  loading: boolean;
}

function fmt(n: number) {
  return n.toLocaleString();
}

export function OverviewCards({ engines, loading }: OverviewCardsProps) {
  if (loading) {
    return (
      <div className="grid grid-cols-4 gap-4">
        {Array.from({ length: 4 }).map((_, i) => (
          <Card key={i} className="bg-card border-border">
            <CardContent className="p-5">
              <Skeleton className="h-4 w-24 mb-3" />
              <Skeleton className="h-8 w-16" />
            </CardContent>
          </Card>
        ))}
      </div>
    );
  }

  const totalEngines = engines.length;
  const models = new Set(engines.map((e) => e.model));
  const totalBlocks = engines.reduce((s, e) => s + e.total_blocks, 0);
  const healthy = engines.filter((e) => e.status === "healthy").length;
  const degraded = engines.filter((e) => e.status === "degraded").length;
  const unknown = engines.filter((e) => e.status === "unknown").length;

  const cards = [
    { label: "Total Engines", value: fmt(totalEngines), icon: Server, color: "text-blue-500" },
    { label: "Total Models", value: fmt(models.size), icon: Box, color: "text-purple-500" },
    { label: "Total KV Blocks", value: fmt(totalBlocks), icon: Database, color: "text-cyan-500" },
  ];

  return (
    <div className="grid grid-cols-4 gap-4">
      {cards.map((c) => (
        <Card key={c.label} className="bg-card border-border">
          <CardContent className="p-5">
            <div className="flex items-center justify-between">
              <span className="text-sm text-muted-foreground">{c.label}</span>
              <c.icon className={`h-4 w-4 ${c.color}`} />
            </div>
            <p className="mt-2 text-2xl font-bold font-mono tracking-tight">{c.value}</p>
          </CardContent>
        </Card>
      ))}
      <Card className="bg-card border-border">
        <CardContent className="p-5">
          <div className="flex items-center justify-between">
            <span className="text-sm text-muted-foreground">Health Summary</span>
            <HeartPulse className="h-4 w-4 text-green-500" />
          </div>
          <div className="mt-2 flex items-center gap-2">
            {healthy > 0 && (
              <span className="inline-flex items-center gap-1 rounded-md bg-green-500/15 px-2 py-0.5 text-sm font-medium text-green-400">
                {healthy} healthy
              </span>
            )}
            {degraded > 0 && (
              <span className="inline-flex items-center gap-1 rounded-md bg-yellow-500/15 px-2 py-0.5 text-sm font-medium text-yellow-400">
                {degraded} degraded
              </span>
            )}
            {unknown > 0 && (
              <span className="inline-flex items-center gap-1 rounded-md bg-zinc-500/15 px-2 py-0.5 text-sm font-medium text-zinc-400">
                {unknown} unknown
              </span>
            )}
            {totalEngines === 0 && (
              <span className="text-sm text-muted-foreground">No engines</span>
            )}
          </div>
        </CardContent>
      </Card>
    </div>
  );
}
