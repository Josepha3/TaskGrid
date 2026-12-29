export const STATUSES = ["queued", "running", "retrying", "succeeded", "failed", "dead_lettered", "cancelled"] as const;
export type Status = (typeof STATUSES)[number];

export const STATUS_NAMES: Record<Status, string> = {
  queued: "Waiting",
  running: "Running",
  retrying: "Retrying",
  succeeded: "Succeeded",
  failed: "Failed",
  dead_lettered: "Dead letter",
  cancelled: "Cancelled",
};

export interface Job {
  id: string;
  type: string;
  status: Status;
  payload: unknown;
  result: unknown;
  priority: number;
  attempt_count: number;
  max_attempts: number;
  scheduled_at: string;
  created_at: string;
  completed_at: string | null;
  last_error: string | null;
  worker_id: string | null;
}

export interface Failure {
  attempt: number;
  kind: string;
  message: string;
  worker_id: string | null;
  failed_at: string;
}

export interface Worker {
  id: string;
  concurrency: number;
  active_jobs: number;
  status: "active" | "draining" | "lost";
  last_seen_at: string;
}

export interface Bucket {
  time: string;
  succeeded: number;
  failed: number;
  p50_ms: number;
  p95_ms: number;
}

export interface Stats {
  counts: Record<Status, number>;
  oldest_waiting_seconds: number;
  bucket_seconds: number;
  throughput: Bucket[];
  execution_ms: { p50: number; p95: number; p99: number };
  wait_ms: { p50: number; p95: number; p99: number };
}

export class ApiError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

// The token is kept for this tab only.
const TOKEN_KEY = "taskgrid-token";
let token = "";
try {
  token = sessionStorage.getItem(TOKEN_KEY) ?? "";
} catch {
  /* storage unavailable */
}

export function setToken(value: string) {
  token = value;
  try {
    sessionStorage.setItem(TOKEN_KEY, value);
  } catch {
    /* storage unavailable */
  }
}

export async function api<T>(path: string, init: RequestInit = {}): Promise<T> {
  const headers = new Headers(init.headers);
  if (token) headers.set("Authorization", `Bearer ${token}`);
  if (init.body) headers.set("Content-Type", "application/json");
  const res = await fetch(path, { ...init, headers });
  const body = await res.json().catch(() => null);
  if (!res.ok) {
    const details: string = (body?.error?.details ?? [])
      .map((d: { field: string; message: string }) => ` ${d.field} ${d.message}.`)
      .join("");
    throw new ApiError(res.status, (body?.error?.message ?? `Request failed (${res.status})`) + details);
  }
  return body as T;
}
