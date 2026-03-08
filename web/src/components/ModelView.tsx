import { useMemo, useState } from "react";
import { ChevronDown, ChevronRight, Box } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { Card, CardContent } from "@/components/ui/card";
import { Skeleton } from "@/components/ui/skeleton";
import { InstanceTable } from "./InstanceTable";
import type { EngineInfo } from "../types";

interface ModelViewProps {
  engines: EngineInfo[];
  loading: boolean;
}

interface ModelGroup {
  model: string;
  engines: EngineInfo[];
  totalBlocks: number;
}

export function ModelView({ engines, loading }: ModelViewProps) {
  const [collapsed, setCollapsed] = useState<Set<string>>(new Set());

  const groups = useMemo<ModelGroup[]>(() => {
    const map = new Map<string, EngineInfo[]>();
    for (const e of engines) {
      const list = map.get(e.model) ?? [];
      list.push(e);
      map.set(e.model, list);
    }
    return Array.from(map.entries())
      .map(([model, engines]) => ({
        model,
        engines,
        totalBlocks: engines.reduce((s, e) => s + e.total_blocks, 0),
      }))
      .sort((a, b) => b.engines.length - a.engines.length);
  }, [engines]);

  const toggle = (model: string) => {
    setCollapsed((prev) => {
      const next = new Set(prev);
      if (next.has(model)) next.delete(model);
      else next.add(model);
      return next;
    });
  };

  if (loading) {
    return (
      <div className="space-y-4">
        {Array.from({ length: 2 }).map((_, i) => (
          <Card key={i} className="bg-card border-border">
            <CardContent className="p-5">
              <Skeleton className="h-5 w-48 mb-4" />
              <Skeleton className="h-32 w-full" />
            </CardContent>
          </Card>
        ))}
      </div>
    );
  }

  if (groups.length === 0) {
    return (
      <Card className="bg-card border-border">
        <CardContent className="p-12 text-center">
          <Box className="mx-auto h-10 w-10 text-zinc-600 mb-3" />
          <p className="text-muted-foreground">No engines registered</p>
          <p className="text-sm text-zinc-600 mt-1">Engines will appear here once they connect to Lucario</p>
        </CardContent>
      </Card>
    );
  }

  return (
    <div className="space-y-3">
      {groups.map((g) => {
        const isCollapsed = collapsed.has(g.model);
        return (
          <Card key={g.model} className="bg-card border-border overflow-hidden">
            <button
              className="flex w-full items-center gap-3 px-5 py-3.5 text-left hover:bg-zinc-800/30 transition-colors"
              onClick={() => toggle(g.model)}
            >
              {isCollapsed ? (
                <ChevronRight className="h-4 w-4 text-muted-foreground" />
              ) : (
                <ChevronDown className="h-4 w-4 text-muted-foreground" />
              )}
              <span className="font-semibold truncate">{g.model}</span>
              <Badge variant="secondary" className="ml-auto font-mono">
                {g.engines.length} instance{g.engines.length !== 1 ? "s" : ""}
              </Badge>
              <Badge variant="outline" className="font-mono text-xs">
                {g.totalBlocks.toLocaleString()} blocks
              </Badge>
            </button>
            {!isCollapsed && (
              <CardContent className="p-0 border-t border-border">
                <InstanceTable engines={g.engines} />
              </CardContent>
            )}
          </Card>
        );
      })}
    </div>
  );
}
