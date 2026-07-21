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

export function metricSnapshot(instanceID: string) {
  return request<{ values?: Record<string, number> }>(`/v1/metrics/instances/${encodeURIComponent(instanceID)}`);
}

export function metricSeries(instanceID: string, name: string, fromMs: number, toMs: number) {
  const query = new URLSearchParams({ name, from_ms: String(fromMs), to_ms: String(toMs) });
  return request<{ samples?: { timestampMs?: number; timestamp_ms?: number; value: number }[] }>(`/v1/metrics/instances/${encodeURIComponent(instanceID)}?${query}`);
}
