export interface DcOverview {
  dc_id: string;
  name: string;
  city: string;
  country: string;
  layout_id: string;
  weekly_lines: number;
  labor_gap: number;
  sla_risk: number;
  story: string;
}

export interface DcForecastCard extends Omit<DcOverview, "story"> {
  forecast: Array<ForecastPoint & { baseline_capacity_lines?: number; capacity_lines: number }>;
  peak_shift: ForecastPoint;
  staffing: {
    required_workers?: number;
    assigned_workers?: number;
    shortage_workers?: number;
    coverage_pct?: number;
    weekly_cost_eur?: number;
  };
}

export interface NetworkOverview {
  generated_at: string;
  primary_dc_id: string;
  dcs: DcOverview[];
  summary: { weekly_lines: number; labor_gap: number; high_risk_sites: number };
}

export interface ForecastOverview {
  generated_at: string;
  primary_dc_id: string;
  dcs: DcForecastCard[];
  summary: { weekly_lines: number; labor_gap: number; high_risk_sites: number };
}

export interface ForecastPoint {
  date: string;
  shift: string;
  forecast_lines: number;
  baseline_lines: number;
  sla_risk_lines: number;
}

export interface ShiftRequirement {
  date: string;
  shift: string;
  role: string;
  baseline_required_workers?: number;
  required_workers: number;
}

export interface ForecastPayload {
  dc_id: string;
  run_id: string;
  notebook_path: string;
  last_run_at: string;
  breadcrumb: string;
  points: ForecastPoint[];
  requirements: ShiftRequirement[];
}

export interface StaffingPayload {
  dc_id: string;
  run_id: string;
  notebook_path: string;
  last_run_at: string;
  summary: Record<string, number | string>;
  assignments: Array<{
    worker_id: string;
    worker_name: string;
    date: string;
    shift: string;
    role: string;
    certifications: string[] | string;
    cost_eur: number;
    requirement_id: string;
  }>;
  requirements: Array<ShiftRequirement & {
    requirement_id: string;
    forecast_lines?: number;
    required_certification?: string | null;
  }>;
  coverage: Array<{
    requirement_id: string;
    date: string;
    shift: string;
    role: string;
    baseline_required_workers?: number;
    required_workers: number;
    assigned_workers: number;
    shortage_workers: number;
    coverage_pct: number;
  }>;
  workers: Array<{
    worker_id: string;
    worker_name: string;
    role: string;
    base_rate_eur: number;
    max_shifts_per_week: number;
    certifications: string[] | string;
  }>;
  graph_edges: Array<{ requirement_id: string; worker_id: string; status: "assigned" | "eligible" }>;
}

export interface LayoutRect {
  id?: number;
  label: string;
  x: number;
  y: number;
  w: number;
  h: number;
}

export interface WarehouseLayout {
  layout_id: string;
  name: string;
  viewBox: [number, number, number, number];
  staging: LayoutRect;
  pack: LayoutRect;
  shelves: LayoutRect[];
  zones: LayoutRect[];
  edges: [number, number][];
}

export interface RoutePoint {
  zone_id: number;
  label: string;
  x: number;
  y: number;
  stop_seq?: number;
  travel_sec_cumulative?: number;
}

export interface WaveRoutes {
  wave_id: string;
  dc_id: string;
  layout_id: string;
  summary: {
    baseline_seconds: number;
    optimized_seconds: number;
    savings_seconds: number;
    savings_pct: number;
    orders: number;
    pick_lines: number;
  };
  routes: Array<{
    route_id: string;
    order_id: string;
    picker_id: string;
    picker_name: string;
    color: string;
    pick_lines: number;
    optimized_seconds: number;
    points: RoutePoint[];
  }>;
  pickers: Array<{ picker_id: string; name: string; color: string }>;
}

export interface CreateSessionResponse {
  session_id: string;
  branch_id: string;
  branch_endpoint: string;
  sse_url: string;
  wave_id: string;
  dc_id: string;
  ttl_expires_at: string;
  status: string;
  simulator_started?: boolean;
}

export interface ShiftApproval {
  session_id: string;
  dc_id: string;
  shift_date: string;
  shift_name: string;
  approved_by?: string | null;
  approved_at: string;
}

export interface LiveWorker {
  picker_id: string;
  name: string;
  color: string;
  x: number;
  y: number;
  status: string;
  current_zone: string;
  current_route_id?: string;
  current_order_id?: string;
  current_stop_seq: number;
}

export interface LiveQueueItem {
  order_id: string;
  route_id: string;
  priority: "standard" | "rush";
  status: string;
  lines: number;
  assigned_picker: string;
  picker_name: string;
  picker_color: string;
  current_stop_seq: number;
}

export interface LiveKpis {
  queue_depth: number;
  completed_lines: number;
  walk_time_saved_sec: number;
  on_time_pct: number;
}

export interface LiveStatePayload {
  session_id: string;
  branch_id: string;
  workers: LiveWorker[];
  queue: LiveQueueItem[];
  routes: WaveRoutes["routes"];
  kpis: LiveKpis | null;
}

export interface BootstrapPayload {
  forecast: ForecastOverview;
  staffing_by_dc: Record<string, StaffingPayload>;
  routes_by_wave: Record<string, WaveRoutes>;
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, {
    headers: { "Content-Type": "application/json", ...(init?.headers ?? {}) },
    ...init,
  });
  if (!response.ok) {
    const body = await response.text();
    let detail = body;
    try {
      const parsed = JSON.parse(body) as { detail?: unknown };
      if (parsed && typeof parsed.detail === "object" && parsed.detail !== null) {
        const errorDetail = parsed.detail as { message?: string; remediation?: string };
        detail = [errorDetail.message, errorDetail.remediation].filter(Boolean).join(" ");
      } else if (typeof parsed.detail === "string") {
        detail = parsed.detail;
      }
    } catch {
      // Keep the raw response body when the API returns non-JSON.
    }
    throw new Error(`${response.status} ${response.statusText}: ${detail}`);
  }
  return response.json() as Promise<T>;
}

export const api = {
  bootstrap: () => request<BootstrapPayload>("/api/bootstrap"),
  network: () => request<NetworkOverview>("/api/network/overview"),
  forecastOverview: () => request<ForecastOverview>("/api/forecast/overview"),
  forecast: (dcId: string) => request<ForecastPayload>(`/api/dcs/${dcId}/forecast`),
  staffing: (dcId: string) => request<StaffingPayload>(`/api/dcs/${dcId}/staffing/latest`),
  layout: (layoutId: string) => request<WarehouseLayout>(`/api/layouts/${layoutId}`),
  routes: (waveId: string) => request<WaveRoutes>(`/api/waves/${waveId}/routes`),
  createSession: (dcId: string, waveId: string, startSimulator = true) =>
    request<CreateSessionResponse>("/api/sessions", {
      method: "POST",
      body: JSON.stringify({ dc_id: dcId, wave_id: waveId, start_simulator: startSimulator }),
    }),
  getSession: (sessionId: string) => request<CreateSessionResponse>(`/api/sessions/${sessionId}`),
  startSession: (sessionId: string) => request<{ status: string }>(`/api/sessions/${sessionId}/start`, { method: "POST" }),
  markSessionActive: (sessionId: string) => request<{ status: string }>(`/api/sessions/${sessionId}/activity`, { method: "POST" }),
  endSession: (sessionId: string) => request<{ status: string }>(`/api/sessions/${sessionId}`, { method: "DELETE" }),
  liveState: (sessionId: string) => request<LiveStatePayload>(`/api/sessions/${sessionId}/live-state`),
  shiftApprovals: (sessionId: string) => request<{ approvals: ShiftApproval[] }>(`/api/sessions/${sessionId}/shift-approvals`),
  approveShift: (sessionId: string, dcId: string, shiftDate: string, shiftName: string) =>
    request<{ approval: ShiftApproval }>(`/api/sessions/${sessionId}/shift-approvals`, {
      method: "POST",
      body: JSON.stringify({ dc_id: dcId, shift_date: shiftDate, shift_name: shiftName }),
    }),
  rushOrder: (sessionId: string, pickerIds?: string[]) =>
    request<{ status: string }>(`/api/sessions/${sessionId}/rush-order`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ picker_ids: pickerIds ?? null }),
    }),
};
