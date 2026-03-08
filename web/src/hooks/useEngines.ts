import { useState, useEffect, useRef, useCallback } from "react";
import type { EngineInfo } from "../types";
import { listEngines, healthCheck } from "../api";

interface UseEnginesResult {
  engines: EngineInfo[];
  loading: boolean;
  error: string | null;
  connected: boolean;
  lastUpdated: Date | null;
  autoRefresh: boolean;
  setAutoRefresh: (v: boolean) => void;
  refresh: () => void;
}

export function useEngines(intervalMs = 2000): UseEnginesResult {
  const [engines, setEngines] = useState<EngineInfo[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [connected, setConnected] = useState(false);
  const [lastUpdated, setLastUpdated] = useState<Date | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const timerRef = useRef<ReturnType<typeof setInterval> | null>(null);

  const fetchData = useCallback(async () => {
    try {
      const [data, healthy] = await Promise.all([listEngines(), healthCheck()]);
      setEngines(data.engines ?? []);
      setConnected(healthy);
      setError(null);
      setLastUpdated(new Date());
    } catch (e) {
      setError(e instanceof Error ? e.message : "Unknown error");
      setConnected(false);
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    fetchData();
  }, [fetchData]);

  useEffect(() => {
    if (autoRefresh) {
      timerRef.current = setInterval(fetchData, intervalMs);
    }
    return () => {
      if (timerRef.current) clearInterval(timerRef.current);
    };
  }, [autoRefresh, intervalMs, fetchData]);

  return {
    engines,
    loading,
    error,
    connected,
    lastUpdated,
    autoRefresh,
    setAutoRefresh,
    refresh: fetchData,
  };
}
