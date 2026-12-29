import { getJSON, sendJSON } from "./http";

export type MooncakePhase = "draining" | "drained" | "failed" | "restoring" | "awaiting_remount";

export type MooncakeOwnershipKind = "owned" | "external" | "unknown";

export interface MooncakeSegment {
  name: string;
  drained: boolean;
  observed_status: string;
  job_id: string;
  capacity_bytes: number;
  used_bytes: number;
}

export interface MooncakeTask {
  node_uuid: string;
  node_name: string;
  pool: string;
  phase: MooncakePhase;
  job_id: string;
  last_job_id: string;
  job_state: string;
  job_succeeded: number;
  job_failed: number;
  job_blocked: number;
  job_active: number;
  migrated_bytes: number;
  job_message?: string;
  job_started_at?: string;
  last_error?: string;
  actor?: string;
  created_at: string;
  updated_at: string;
  segments: MooncakeSegment[];
}

export interface MooncakePool {
  name: string;
  protected_nodes: string[];
  checked: boolean;
  reachable: boolean;
  last_error?: string;
  last_checked_at?: string;
  last_ok_at?: string;
  segment_count: number;
  mapped_segments: number;
  unmapped_segments: number;
  drained_unknown_segments: number;
  external_segments: number;
  capacity_bytes: number;
  allocatable_bytes: number;
  used_bytes: number;
  free_bytes: number;
  inventory_stale: boolean;
  inventory_updated_at?: string;
}

export interface MooncakeInventorySegment {
  name: string;
  status: string;
  kind: MooncakeOwnershipKind;
  reason?: string;
  capacity_bytes: number;
  allocatable_bytes: number;
  used_bytes: number;
  client_id?: string;
  endpoint_host?: string;
}

export interface MooncakeInventoryGroup {
  pool: string;
  node_uuid?: string;
  node_name?: string;
  label?: string;
  kind: MooncakeOwnershipKind;
  reason?: string;
  managed: boolean;
  external?: boolean;
  blocking: boolean;
  protected?: boolean;
  segment_count: number;
  capacity_bytes: number;
  allocatable_bytes: number;
  used_bytes: number;
  segments: MooncakeInventorySegment[];
}

export interface MooncakeStatus {
  mode: string;
  pools: MooncakePool[];
  inventory: MooncakeInventoryGroup[];
  inventory_refreshed_at?: string;
  tasks: MooncakeTask[];
  node_protected?: boolean;
}

export interface MooncakeEvent {
  id: number;
  node_uuid: string;
  pool: string;
  action: string;
  phase: string;
  job_id: string;
  actor?: string;
  detail?: string;
  created_at: string;
}

export interface MooncakeEvents {
  events: MooncakeEvent[];
}

export interface MooncakeRetry {
  retried: number;
  tasks: MooncakeTask[];
}

export const mooncakeApi = {
  status(node?: string, signal?: AbortSignal): Promise<MooncakeStatus> {
    const query = node ? `?node=${encodeURIComponent(node)}` : "";
    return getJSON<MooncakeStatus>(`/api/v1/x/mooncake/status${query}`, signal);
  },
  events(node: string, signal?: AbortSignal): Promise<MooncakeEvents> {
    return getJSON<MooncakeEvents>(`/api/v1/x/mooncake/events?node=${encodeURIComponent(node)}`, signal);
  },
  retry(node: string): Promise<MooncakeRetry> {
    return sendJSON<MooncakeRetry>("POST", `/api/v1/x/mooncake/nodes/${encodeURIComponent(node)}/retry`);
  },
};
