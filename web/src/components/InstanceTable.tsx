import { useState } from "react";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { StatusBadge } from "./StatusBadge";
import { InstanceDetail } from "./InstanceDetail";
import type { EngineInfo } from "../types";

interface InstanceTableProps {
  engines: EngineInfo[];
}

function timeAgo(engine: EngineInfo): string {
  // The API doesn't expose timestamps yet — show DC as context
  return engine.dc || "--";
}

function BlockBar({ value, max }: { value: number; max: number }) {
  const pct = max > 0 ? (value / max) * 100 : 0;
  return (
    <div className="flex items-center gap-2">
      <span className="font-mono text-sm w-16 text-right">{value.toLocaleString()}</span>
      <div className="h-2 flex-1 rounded-full bg-zinc-800 overflow-hidden min-w-[60px] max-w-[120px]">
        <div
          className="h-full rounded-full bg-blue-500 transition-all duration-500"
          style={{ width: `${Math.min(pct, 100)}%` }}
        />
      </div>
    </div>
  );
}

export function InstanceTable({ engines }: InstanceTableProps) {
  const [expanded, setExpanded] = useState<string | null>(null);
  const maxBlocks = Math.max(...engines.map((e) => e.total_blocks), 1);

  return (
    <Table>
      <TableHeader>
        <TableRow className="border-zinc-800 hover:bg-transparent">
          <TableHead className="text-xs">Instance</TableHead>
          <TableHead className="text-xs">Address</TableHead>
          <TableHead className="text-xs">Status</TableHead>
          <TableHead className="text-xs">KV Blocks</TableHead>
          <TableHead className="text-xs">DC</TableHead>
          <TableHead className="text-xs">Pod</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {engines.map((engine) => (
          <>
            <TableRow
              key={engine.id}
              className="cursor-pointer border-zinc-800/50 transition-colors hover:bg-zinc-800/50"
              onClick={() => setExpanded(expanded === engine.id ? null : engine.id)}
            >
              <TableCell className="font-mono text-sm">{engine.id}</TableCell>
              <TableCell className="font-mono text-sm text-muted-foreground">{engine.address}</TableCell>
              <TableCell>
                <StatusBadge status={engine.status} />
              </TableCell>
              <TableCell>
                <BlockBar value={engine.total_blocks} max={maxBlocks} />
              </TableCell>
              <TableCell className="text-sm text-muted-foreground">{timeAgo(engine)}</TableCell>
              <TableCell className="text-sm text-muted-foreground font-mono">{engine.pod_name || "--"}</TableCell>
            </TableRow>
            {expanded === engine.id && (
              <TableRow key={`${engine.id}-detail`} className="border-zinc-800/50 hover:bg-transparent">
                <TableCell colSpan={6} className="p-2">
                  <InstanceDetail engine={engine} />
                </TableCell>
              </TableRow>
            )}
          </>
        ))}
      </TableBody>
    </Table>
  );
}
