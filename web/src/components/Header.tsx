import { Activity, RefreshCw } from "lucide-react";
import { Button } from "@/components/ui/button";
import { ThemeToggle } from "./ThemeToggle";

type Theme = "dark" | "light" | "system";

interface HeaderProps {
  connected: boolean;
  autoRefresh: boolean;
  setAutoRefresh: (v: boolean) => void;
  lastUpdated: Date | null;
  onRefresh: () => void;
  theme: Theme;
  setTheme: (t: Theme) => void;
}

function formatTime(date: Date | null) {
  if (!date) return "--";
  return date.toLocaleTimeString();
}

export function Header({ connected, autoRefresh, setAutoRefresh, lastUpdated, onRefresh, theme, setTheme }: HeaderProps) {
  return (
    <header className="flex items-center justify-between border-b border-border/60 px-6 py-4">
      <div className="flex items-center gap-3">
        <Activity className="h-6 w-6 text-blue-500" />
        <h1 className="text-xl font-bold tracking-tight">Lucario</h1>
        <span
          className={`ml-2 inline-block h-2.5 w-2.5 rounded-full transition-colors ${
            connected ? "bg-green-500 shadow-[0_0_6px_rgba(34,197,94,0.5)]" : "bg-red-500 shadow-[0_0_6px_rgba(239,68,68,0.5)]"
          }`}
          title={connected ? "Connected" : "Disconnected"}
        />
      </div>
      <div className="flex items-center gap-4 text-sm text-muted-foreground">
        <span className="font-mono">{formatTime(lastUpdated)}</span>
        <ThemeToggle theme={theme} setTheme={setTheme} />
        <Button
          variant={autoRefresh ? "secondary" : "outline"}
          size="sm"
          onClick={() => setAutoRefresh(!autoRefresh)}
          className="gap-1.5"
        >
          <RefreshCw className={`h-3.5 w-3.5 ${autoRefresh ? "animate-spin" : ""}`} style={autoRefresh ? { animationDuration: "2s" } : undefined} />
          {autoRefresh ? "Auto" : "Paused"}
        </Button>
        <Button variant="outline" size="sm" onClick={onRefresh}>
          Refresh
        </Button>
      </div>
    </header>
  );
}
