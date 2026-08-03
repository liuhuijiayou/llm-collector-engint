export type Instance = { instanceId?: string; instance_id?: string; totalBlocks?: number; total_blocks?: number };

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, init);
  if (!response.ok) throw new Error(`${response.status} ${response.statusText}`);
  return response.json() as Promise<T>;
}

export async function listInstances(): Promise<Instance[]> {
  const data = await request<{ instances?: Instance[] }>("/v1/instances");
  return data.instances ?? [];
}

export function matchPrefix(blockHashes: number[]) {
  return request<{ results?: { instanceId?: string; instance_id?: string; matchedBlocks?: number; matched_blocks?: number; matchRatio?: number; match_ratio?: number }[] }>(
    "/v1/match_prefix",
    { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ block_hashes: blockHashes }) },
  );
}

export type MetricSample = { value: number | null; labels: Record<string, string>; timestamp?: number };
export type MetricFamily = { type: string; samples: MetricSample[] };
export type MetricObservation = { observed_ms: number; status: string; metrics: Record<string, MetricFamily> };
export type MetricHistoryInstance = { cluster: string; pod_uid: string; observations: MetricObservation[] };
export type MetricHistoryPage = {
  model: string;
  from_ms: number;
  to_ms: number;
  instances: MetricHistoryInstance[];
  next_cursor?: string;
};

export function metricHistory(model: string, fromMs: number, toMs: number, cursor = "", signal?: AbortSignal) {
  const query = new URLSearchParams({ from_ms: String(fromMs), to_ms: String(toMs), limit: "5000" });
  if (cursor) query.set("cursor", cursor);
	return request<MetricHistoryPage>(`/v1/models/${encodeURIComponent(model)}/engine-metrics?${query}`, { signal });
}
