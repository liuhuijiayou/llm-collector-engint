import { Badge } from "@/components/ui/badge";
import type { EngineInfo } from "../types";

interface InstanceDetailProps {
  engine: EngineInfo;
}

export function InstanceDetail({ engine }: InstanceDetailProps) {
  const labels = engine.labels ?? {};
  const entries = Object.entries(labels);

  return (
    <div className="space-y-4 rounded-lg bg-zinc-900/50 p-4">
      <div className="grid grid-cols-3 gap-4">
        <div>
          <p className="text-xs text-muted-foreground mb-1">Instance ID</p>
          <p className="font-mono text-sm">{engine.id}</p>
        </div>
        <div>
          <p className="text-xs text-muted-foreground mb-1">Address</p>
          <p className="font-mono text-sm">{engine.address}</p>
        </div>
        <div>
          <p className="text-xs text-muted-foreground mb-1">KV Cache Blocks</p>
          <p className="font-mono text-sm font-bold">{engine.total_blocks.toLocaleString()}</p>
        </div>
      </div>

      {entries.length > 0 && (
        <div>
          <p className="text-xs text-muted-foreground mb-2">Labels</p>
          <div className="flex flex-wrap gap-1.5">
            {entries.map(([k, v]) => (
              <Badge key={k} variant="secondary" className="font-mono text-xs">
                {k}={v}
              </Badge>
            ))}
          </div>
        </div>
      )}

      <div>
        <p className="text-xs text-muted-foreground mb-2">Future Metrics</p>
        <div className="grid grid-cols-3 gap-3">
          {["KV Cache Utilization", "GPU SM Utilization", "Request Queue Depth"].map((m) => (
            <div key={m} className="rounded-md border border-dashed border-zinc-700 bg-zinc-800/50 p-3 text-center">
              <p className="text-xs text-zinc-500">{m}</p>
              <p className="mt-1 text-xs text-zinc-600 italic">coming soon</p>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
