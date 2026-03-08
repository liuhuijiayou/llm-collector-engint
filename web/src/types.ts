export interface EngineInfo {
  id: string;
  address: string;
  model: string;
  status: "healthy" | "degraded" | "unknown";
  total_blocks: number;
  labels?: Record<string, string>;
  pod_name?: string;
  dc?: string;
}

export interface InstanceInfo {
  instance_id: string;
  total_blocks: number;
}

export interface MatchResult {
  instance_id: string;
  matched_blocks: number;
  match_ratio: number;
}

export interface EnginesResponse {
  engines: EngineInfo[];
}

export interface InstancesResponse {
  instances: InstanceInfo[];
}

export interface MatchResponse {
  results: MatchResult[];
}

export interface MatchRequest {
  block_hashes: number[];
  candidates?: string[];
}
