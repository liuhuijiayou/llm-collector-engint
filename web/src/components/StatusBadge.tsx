import type { EngineInfo } from "../types";
import { Badge } from "@/components/ui/badge";

const statusConfig = {
  healthy: { label: "healthy", className: "bg-green-500/20 text-green-400 border-green-500/30" },
  degraded: { label: "degraded", className: "bg-yellow-500/20 text-yellow-400 border-yellow-500/30" },
  unknown: { label: "unknown", className: "bg-zinc-500/20 text-zinc-400 border-zinc-500/30" },
} as const;

export function StatusBadge({ status }: { status: EngineInfo["status"] }) {
  const config = statusConfig[status] ?? statusConfig.unknown;
  return (
    <Badge variant="outline" className={config.className}>
      {config.label}
    </Badge>
  );
}
