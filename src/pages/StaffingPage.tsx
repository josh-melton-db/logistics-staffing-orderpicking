import { useEffect, useMemo, useState } from "react";
import { ArrowLeft, BadgeCheck, CheckCircle2, Loader2, Search, X } from "lucide-react";
import { Link, useSearchParams } from "react-router-dom";
import StaffingGraphCanvas from "@/components/StaffingGraphCanvas";
import { api, type CreateSessionResponse, type StaffingPayload } from "@/lib/api";
import { useDemoData } from "@/lib/demo-store";
import { clearStoredSession, loadStoredSession, storeSession, waveIdForDc } from "@/lib/operational-session";

function eur(value: number) {
  return new Intl.NumberFormat("en-US", { style: "currency", currency: "EUR", maximumFractionDigits: 0 }).format(value);
}

type SelectionKind = "requirement" | "worker" | "assignment" | null;

function formatShiftLabel(date: string, shift: string) {
  const day = new Date(`${date}T12:00:00`).toLocaleDateString("en-US", { weekday: "short", month: "short", day: "numeric" });
  const window = shift === "AM" ? "Morning" : shift === "PM" ? "Afternoon" : "Night";
  return `${day} · ${window}`;
}

export default function StaffingPage() {
  const [params] = useSearchParams();
  const { data: bootstrap, loading, error, selectedDc, selectedDcCard, setSelectedDc } = useDemoData();
  const [selectedShiftKey, setSelectedShiftKey] = useState<string | null>(null);
  const [approvedKeys, setApprovedKeys] = useState<Set<string>>(new Set());
  const [session, setSession] = useState<CreateSessionResponse | null>(null);
  const [approvalPending, setApprovalPending] = useState(false);
  const [approvalError, setApprovalError] = useState<string | null>(null);
  const [roleFilter, setRoleFilter] = useState("All");
  const [search, setSearch] = useState("");
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [selectedKind, setSelectedKind] = useState<SelectionKind>(null);

  useEffect(() => {
    const dc = params.get("dc");
    if (dc) setSelectedDc(dc);
  }, [params, setSelectedDc]);

  const data = bootstrap?.staffing_by_dc[selectedDc] ?? null;
  const forecastPoints = selectedDcCard?.forecast ?? [];

  const defaultApprovedKeys = useMemo(
    () => new Set(forecastPoints.slice(0, 5).map((point) => `${point.date}|${point.shift}`)),
    [forecastPoints],
  );

  const effectiveApprovedKeys = useMemo(() => {
    const merged = new Set<string>(defaultApprovedKeys);
    approvedKeys.forEach((key) => merged.add(key));
    return merged;
  }, [approvedKeys, defaultApprovedKeys]);

  const firstUnapprovedKey = useMemo(() => {
    for (const point of forecastPoints) {
      const key = `${point.date}|${point.shift}`;
      if (!effectiveApprovedKeys.has(key)) return key;
    }
    return null;
  }, [forecastPoints, effectiveApprovedKeys]);

  useEffect(() => {
    if (!selectedShiftKey && firstUnapprovedKey) setSelectedShiftKey(firstUnapprovedKey);
  }, [firstUnapprovedKey, selectedShiftKey]);

  useEffect(() => {
    if (!selectedDc || !selectedDcCard) return;
    let cancelled = false;
    const waveId = waveIdForDc(selectedDc);
    const stored = loadStoredSession(selectedDc, waveId);

    async function loadSession() {
      setApprovalError(null);
      if (!stored) {
        setSession(null);
        setApprovedKeys(new Set());
        return;
      }
      try {
        const current = await api.getSession(stored.session_id);
        if (cancelled) return;
        storeSession(selectedDc, waveId, current);
        setSession(current);
      } catch {
        if (cancelled) return;
        clearStoredSession(selectedDc, waveId);
        setSession(null);
        setApprovedKeys(new Set());
      }
    }

    void loadSession();
    return () => {
      cancelled = true;
    };
  }, [selectedDc, selectedDcCard]);

  useEffect(() => {
    if (!session) {
      setApprovedKeys(new Set());
      return;
    }
    let cancelled = false;
    api.shiftApprovals(session.session_id)
      .then((payload) => {
        if (cancelled) return;
        const approvals = payload?.approvals ?? [];
        setApprovedKeys(new Set(approvals.map((approval) => `${approval.shift_date}|${approval.shift_name}`)));
      })
      .catch((err) => {
        if (cancelled) return;
        const message = err instanceof Error ? err.message : "";
        if (/\b404\b/.test(message)) {
          const waveId = waveIdForDc(selectedDc);
          clearStoredSession(selectedDc, waveId);
          setSession(null);
          setApprovedKeys(new Set());
          return;
        }
        setApprovalError(message || "Unable to load shift approvals");
      });
    return () => {
      cancelled = true;
    };
  }, [session, selectedDc]);

  if (error) return <div className="rounded-2xl border border-red-200 bg-red-50 p-6 text-red-700">{error}</div>;
  if (loading || !data || !bootstrap) return <div className="rounded-2xl border bg-white p-6 shadow-soft">Loading staffing plan...</div>;

  const summary = data.summary;
  const coveragePct = Number(summary.coverage_pct ?? 1);
  const weeklyCost = Number(summary.weekly_cost_eur ?? 0);
  const selectedCoverage = data.coverage.filter((row) => `${row.date}|${row.shift}` === selectedShiftKey);
  const selectedRequirementIds = new Set(selectedCoverage.map((row) => row.requirement_id));
  const selectedAssignments = data.assignments.filter((assignment) => selectedRequirementIds.has(assignment.requirement_id));
  const selectedKeyApproved = selectedShiftKey ? effectiveApprovedKeys.has(selectedShiftKey) : false;
  const selectedPoint = forecastPoints.find((point) => `${point.date}|${point.shift}` === selectedShiftKey);
  const selectedShiftLabel = selectedPoint ? formatShiftLabel(selectedPoint.date, selectedPoint.shift) : "Select a shift";
  const todayIso = new Date().toISOString().slice(0, 10);
  const selectedShiftIsPast = Boolean(selectedPoint && selectedPoint.date < todayIso);

  async function approveSelected() {
    if (!selectedShiftKey || selectedShiftIsPast) return;
    const [shiftDate, shiftName] = selectedShiftKey.split("|");
    setApprovalPending(true);
    setApprovalError(null);
    try {
      const waveId = waveIdForDc(selectedDc);
      let activeSession = session ?? loadStoredSession(selectedDc, waveId);
      if (activeSession) {
        try {
          activeSession = await api.getSession(activeSession.session_id);
        } catch {
          activeSession = null;
          clearStoredSession(selectedDc, waveId);
        }
      }
      if (!activeSession) activeSession = await api.createSession(selectedDc, waveId, false);
      storeSession(selectedDc, waveId, activeSession);
      setSession(activeSession);
      const result = await api.approveShift(activeSession.session_id, selectedDc, shiftDate, shiftName);
      const approval = result?.approval;
      if (approval) {
        setApprovedKeys((prev) => new Set(prev).add(`${approval.shift_date}|${approval.shift_name}`));
      }
    } catch (err) {
      setApprovalError(err instanceof Error ? err.message : "Unable to approve shift");
    } finally {
      setApprovalPending(false);
    }
  }

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between gap-3">
        <Link to="/forecast" className="inline-flex items-center gap-2 rounded-md border border-slate-200 bg-white px-3 py-2 text-sm font-semibold text-slate-700 shadow-sm hover:bg-slate-50">
          <ArrowLeft className="h-4 w-4" />
          Back to forecast
        </Link>
        {selectedDcCard ? <div className="text-sm font-semibold text-slate-500">{selectedDcCard.name}</div> : null}
      </div>
      {approvalError ? <div className="rounded-2xl border border-red-200 bg-red-50 p-4 text-sm font-semibold text-red-700">{approvalError}</div> : null}

      <section className="grid grid-cols-1 gap-3 md:grid-cols-4">
        <Metric label="Optimized coverage" value={`${(coveragePct * 100).toFixed(0)}%`} />
        <Metric label="Assigned shifts" value={String(summary.assigned_workers ?? selectedAssignments.length)} />
        <Metric label="Open gap" value={String(summary.shortage_workers ?? 0)} />
        <Metric label="Weekly cost" value={eur(weeklyCost)} />
      </section>
      <p className="text-sm text-slate-500">
        Approvals confirm the solver recommendation for the demo audit trail. The coverage, gap, and cost KPIs remain the optimized plan outputs and do not re-solve after approval.
      </p>

      <section className="rounded-3xl border bg-white p-5 shadow-sm">
        <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <BadgeCheck className="h-5 w-5 text-blue-600" />
            <h2 className="text-lg font-semibold">Staffing recommendation</h2>
          </div>
          <div className="rounded-full bg-slate-100 px-3 py-1 text-sm font-semibold text-slate-600">{selectedShiftLabel}</div>
        </div>
        <TimeStrip
          points={forecastPoints}
          approvedKeys={effectiveApprovedKeys}
          selectedKey={selectedShiftKey}
          onSelect={(key) => {
            setSelectedShiftKey(key);
            setSelectedId(null);
            setSelectedKind(null);
          }}
        />
      </section>

      <section className="grid gap-6 lg:grid-cols-[1fr_320px]">
        <div className="rounded-3xl border bg-white p-5 shadow-sm">
          <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
            <div>
              <div className="text-sm font-semibold text-slate-900">{selectedShiftLabel}</div>
              <div className="text-xs text-slate-500">
                {selectedAssignments.length} assigned staff · {selectedCoverage.length} shift requirements
              </div>
            </div>
            <button
              onClick={approveSelected}
              disabled={!selectedShiftKey || selectedKeyApproved || selectedShiftIsPast || approvalPending}
              className="inline-flex items-center gap-2 rounded-md bg-blue-600 px-4 py-2 text-sm font-semibold text-white disabled:cursor-not-allowed disabled:bg-slate-300 disabled:text-slate-600"
            >
              {approvalPending ? <Loader2 className="h-4 w-4 animate-spin" /> : <CheckCircle2 className="h-4 w-4" />}
              {selectedShiftIsPast ? "Past shift" : selectedKeyApproved ? "Approved" : approvalPending ? "Submitting approval..." : "Approve selected shift"}
            </button>
          </div>
          <div className="mb-4 flex flex-wrap items-center gap-3">
            <select value={roleFilter} onChange={(event) => setRoleFilter(event.target.value)} className="rounded-full border border-slate-200 bg-white px-3 py-2 text-sm">
              {["All", "Picker", "Packer", "Forklift"].map((role) => <option key={role}>{role}</option>)}
            </select>
            <label className="relative min-w-64 flex-1">
              <Search className="absolute left-3 top-2.5 h-4 w-4 text-slate-400" />
              <input value={search} onChange={(event) => setSearch(event.target.value)} placeholder="Search staff" className="w-full rounded-full border border-slate-200 py-2 pl-9 pr-3 text-sm" />
            </label>
            {selectedId ? (
              <button onClick={() => {
                setSelectedId(null);
                setSelectedKind(null);
              }} className="inline-flex items-center gap-1 rounded-full border border-slate-200 px-3 py-2 text-sm font-semibold text-slate-600 hover:bg-slate-50">
                <X className="h-4 w-4" /> Show shift
              </button>
            ) : null}
          </div>
          <StaffingGraphCanvas
            data={data}
            selectedRequirementIds={selectedRequirementIds}
            roleFilter={roleFilter}
            search={search}
            selectedId={selectedId}
            onSelect={(id, kind) => {
              setSelectedId(id);
              setSelectedKind(kind);
            }}
          />
        </div>
        <Inspector
          data={data}
          selectedId={selectedId}
          selectedKind={selectedKind}
          assignments={selectedAssignments}
          onSelect={(id, kind) => {
            setSelectedId(id);
            setSelectedKind(kind);
          }}
        />
      </section>
    </div>
  );
}

function TimeStrip({
  points,
  selectedKey,
  approvedKeys,
  onSelect,
}: {
  points: NonNullable<ReturnType<typeof useDemoData>["selectedDcCard"]>["forecast"];
  selectedKey: string | null;
  approvedKeys: Set<string>;
  onSelect: (key: string) => void;
}) {
  const width = 900;
  const height = 170;
  const pad = 34;
  const max = Math.max(...points.flatMap((point) => [Number(point.forecast_lines), Number(point.baseline_capacity_lines ?? point.baseline_lines)]), 1) * 1.08;
  const x = (idx: number) => pad + (idx / Math.max(points.length - 1, 1)) * (width - pad * 2);
  const y = (value: number) => height - pad - (value / max) * (height - pad * 2);
  const pathFor = (key: "forecast_lines" | "baseline_capacity_lines") =>
    points.map((point, idx) => `${idx === 0 ? "M" : "L"}${x(idx)},${y(Number(point[key] ?? point.baseline_lines))}`).join(" ");
  const pointKey = (point: (typeof points)[number]) => `${point.date}|${point.shift}`;
  return (
    <div>
      <svg viewBox={`0 0 ${width} ${height}`} className="w-full">
        {[0, 1, 2].map((row) => <line key={row} x1={pad} x2={width - pad} y1={pad + row * 42} y2={pad + row * 42} stroke="#e2e8f0" strokeDasharray="4 6" />)}
        <path d={pathFor("baseline_capacity_lines")} fill="none" stroke="#f59e0b" strokeWidth={2.5} />
        <path d={pathFor("forecast_lines")} fill="none" stroke="#2563eb" strokeWidth={3} />
        {points.map((point, idx) => {
          const key = pointKey(point);
          const risk = Number(point.forecast_lines) > Number(point.baseline_capacity_lines ?? point.baseline_lines);
          return (
            <circle
              key={`marker-${key}`}
              cx={x(idx)}
              cy={y(Number(point.forecast_lines))}
              r={selectedKey === key ? 9 : 5}
              fill={risk ? "#f59e0b" : "#2563eb"}
              stroke="#fff"
              strokeWidth={2}
              opacity={approvedKeys.has(key) ? 0.35 : 1}
              pointerEvents="none"
            />
          );
        })}
        {points.map((point, idx) => {
          const key = pointKey(point);
          return (
            <g key={key} onClick={() => onSelect(key)} className="cursor-pointer">
              <circle cx={x(idx)} cy={y(Number(point.forecast_lines))} r={12} fill="transparent" pointerEvents="all" />
              {selectedKey === key ? <line x1={x(idx)} x2={x(idx)} y1={pad} y2={height - pad} stroke="#0f172a" strokeDasharray="4 5" opacity={0.3} /> : null}
              {idx % 3 === 0 ? (
                <text x={x(idx)} y={height - 8} textAnchor="middle" className="fill-slate-500 text-[10px] font-medium">
                  {new Date(`${point.date}T12:00:00`).toLocaleDateString("en-US", { weekday: "short" })}
                </text>
              ) : null}
            </g>
          );
        })}
        {points.map((point, idx) => {
          const key = pointKey(point);
          if (!approvedKeys.has(key)) return null;
          return (
            <circle
              key={`approved-${key}`}
              cx={x(idx)}
              cy={y(Number(point.forecast_lines))}
              r={selectedKey === key ? 9 : 5}
              fill="#16a34a"
              stroke="#fff"
              strokeWidth={2}
              pointerEvents="none"
            />
          );
        })}
      </svg>
      <div className="mt-2 flex flex-wrap items-center gap-4 text-xs text-slate-500">
        <LegendSwatch color="#2563eb" label="Demand" />
        <LegendSwatch color="#f59e0b" label="Baseline staffing" />
      </div>
    </div>
  );
}

function LegendSwatch({ color, label }: { color: string; label: string }) {
  return (
    <span className="inline-flex items-center gap-2">
      <span className="h-3 w-6 rounded-sm" style={{ backgroundColor: color }} />
      {label}
    </span>
  );
}

type InspectorRow = { id: string; kind: SelectionKind; label: string; sublabel?: string };

function Inspector({
  data,
  selectedId,
  selectedKind,
  assignments,
  onSelect,
}: {
  data: StaffingPayload;
  selectedId: string | null;
  selectedKind: SelectionKind;
  assignments: StaffingPayload["assignments"];
  onSelect: (id: string | null, kind: SelectionKind) => void;
}) {
  const view = useMemo<{ title: string; subtitle?: string; rows: InspectorRow[] }>(() => {
    if (selectedKind === "worker" && selectedId) {
      const workerId = selectedId.replace("worker:", "");
      const worker = data.workers.find((item) => item.worker_id === workerId);
      const workerAssignments = data.assignments.filter((item) => item.worker_id === workerId);
      return {
        title: worker?.worker_name ?? workerId,
        subtitle: `${worker?.role ?? ""} · ${workerAssignments.length} shift${workerAssignments.length === 1 ? "" : "s"}`,
        rows: workerAssignments.map((item) => ({
          id: `req:${item.requirement_id}`,
          kind: "requirement" as SelectionKind,
          label: formatShiftLabel(item.date, item.shift),
          sublabel: item.role,
        })),
      };
    }
    if (selectedKind === "requirement" && selectedId) {
      const requirementId = selectedId.replace("req:", "");
      const req = data.coverage.find((item) => item.requirement_id === requirementId);
      const reqAssignments = data.assignments.filter((item) => item.requirement_id === requirementId);
      return {
        title: req ? `${formatShiftLabel(req.date, req.shift)} · ${req.role}` : requirementId,
        subtitle: `${reqAssignments.length} assigned`,
        rows: reqAssignments.map((item) => ({
          id: `worker:${item.worker_id}`,
          kind: "worker" as SelectionKind,
          label: item.worker_name,
          sublabel: item.role,
        })),
      };
    }
    const uniqueAssigned = new Map<string, StaffingPayload["assignments"][number]>();
    for (const assignment of assignments) {
      if (!uniqueAssigned.has(assignment.worker_id)) uniqueAssigned.set(assignment.worker_id, assignment);
    }
    const rows: InspectorRow[] = Array.from(uniqueAssigned.values()).map((item) => ({
      id: `worker:${item.worker_id}`,
      kind: "worker" as SelectionKind,
      label: item.worker_name,
      sublabel: item.role,
    }));
    return { title: "Assigned staff", subtitle: `${rows.length} assigned`, rows };
  }, [assignments, data, selectedId, selectedKind]);

  return (
    <aside className="rounded-3xl border bg-white p-5 shadow-sm">
      <div className="flex items-start justify-between gap-3">
        <div>
          <h3 className="text-lg font-semibold">{view.title}</h3>
          {view.subtitle ? <div className="text-xs text-slate-500">{view.subtitle}</div> : null}
        </div>
        {selectedId ? (
          <button
            onClick={() => onSelect(null, null)}
            className="rounded-full border border-slate-200 px-2 py-1 text-xs font-semibold text-slate-500 hover:bg-slate-50"
          >
            Clear
          </button>
        ) : null}
      </div>
      <div className="mt-4 max-h-[480px] space-y-2 overflow-y-auto pr-1">
        {view.rows.length === 0 ? <div className="rounded-2xl bg-slate-50 p-3 text-sm text-slate-500">No assignments yet.</div> : null}
        {view.rows.map((row) => (
          <button
            key={`${row.id}-${row.label}`}
            onClick={() => onSelect(row.id, row.kind)}
            className="flex w-full items-center justify-between rounded-2xl bg-slate-50 px-3 py-2 text-left text-sm hover:bg-slate-100"
          >
            <span className="font-medium text-slate-800">{row.label}</span>
            {row.sublabel ? <span className="text-xs text-slate-500">{row.sublabel}</span> : null}
          </button>
        ))}
      </div>
    </aside>
  );
}

function Metric({ label, value }: { label: string; value: string }) {
  return (
    <div className="rounded-2xl border bg-white p-4 shadow-sm">
      <div className="text-xs uppercase tracking-wide text-slate-500">{label}</div>
      <div className="mt-1 text-2xl font-semibold">{value}</div>
    </div>
  );
}
