import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Header } from "./components/Header";
import { OverviewCards } from "./components/OverviewCards";
import { ModelView } from "./components/ModelView";
import { PrefixMatch } from "./components/PrefixMatch";
import { useEngines } from "./hooks/useEngines";
import { useTheme } from "./hooks/useTheme";

export default function App() {
  const { engines, loading, error, connected, lastUpdated, autoRefresh, setAutoRefresh, refresh } = useEngines();
  const { theme, setTheme } = useTheme();

  return (
    <div className="min-h-screen bg-background text-foreground">
      <Header
        connected={connected}
        autoRefresh={autoRefresh}
        setAutoRefresh={setAutoRefresh}
        lastUpdated={lastUpdated}
        onRefresh={refresh}
        theme={theme}
        setTheme={setTheme}
      />
      <main className="mx-auto max-w-7xl px-6 py-6 space-y-6">
        {error && (
          <div className="rounded-lg border border-red-500/30 bg-red-500/5 px-4 py-3 text-sm text-red-400">
            {error}
          </div>
        )}
        <Tabs defaultValue="engines" className="space-y-4">
          <TabsList className="border border-border/60">
            <TabsTrigger value="engines">Engines</TabsTrigger>
            <TabsTrigger value="prefix-match">Prefix Match</TabsTrigger>
          </TabsList>
          <TabsContent value="engines" className="space-y-6">
            <OverviewCards engines={engines} loading={loading} />
            <ModelView engines={engines} loading={loading} />
          </TabsContent>
          <TabsContent value="prefix-match">
            <PrefixMatch />
          </TabsContent>
        </Tabs>
      </main>
    </div>
  );
}
