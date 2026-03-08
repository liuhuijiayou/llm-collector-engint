import type { EnginesResponse, InstancesResponse, MatchRequest, MatchResponse } from "./types";

const BASE = "";

async function fetchJSON<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${BASE}${url}`, init);
  if (!res.ok) {
    throw new Error(`API error: ${res.status} ${res.statusText}`);
  }
  return res.json() as Promise<T>;
}

export async function listEngines(): Promise<EnginesResponse> {
  return fetchJSON<EnginesResponse>("/v1/engines");
}

export async function listInstances(): Promise<InstancesResponse> {
  return fetchJSON<InstancesResponse>("/v1/instances");
}

export async function matchPrefix(req: MatchRequest): Promise<MatchResponse> {
  return fetchJSON<MatchResponse>("/v1/match_prefix", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(req),
  });
}

export async function healthCheck(): Promise<boolean> {
  try {
    const res = await fetch(`${BASE}/healthz`);
    return res.ok;
  } catch {
    return false;
  }
}
