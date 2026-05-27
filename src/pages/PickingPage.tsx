import { useEffect, useMemo, useRef, useState } from "react";
import { ChevronDown, Loader2, Plus, X, Zap } from "lucide-react";
import { api, type CreateSessionResponse, type WarehouseLayout, type WaveRoutes } from "@/lib/api";
import WarehouseFloorplan from "@/components/WarehouseFloorplan";
import RouteSidebar from "@/components/RouteSidebar";
import LiveQueueRibbon from "@/components/LiveQueueRibbon";
import { useLiveWave } from "@/hooks/useLiveWave";
import { useDemoData } from "@/lib/demo-store";
import { clearStoredSession, loadStoredSession, storeSession, waveIdForDc } from "@/lib/operational-session";

const DEFAULT_PICKER_LIMIT = 4;

interface PickerOption {
  picker_id: string;
  name: string;
  color: string;
}

export default function PickingPage() {
  const { data: bootstrap, selectedDc, selectedDcCard } = useDemoData();
  const waveId = waveIdForDc(selectedDc);
  const layoutId = selectedDcCard?.layout_id ?? null;
  const baseRoutes = bootstrap?.routes_by_wave[waveId] ?? null;
  const [layout, setLayout] = useState<WarehouseLayout | null>(null);
  const [session, setSession] = useState<CreateSessionResponse | null>(null);
  const [selectedRouteId, setSelectedRouteId] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const live = useLiveWave(session?.session_id, session?.sse_url);

  useEffect(() => {
    if (!layoutId) return;
    setLayout(null);
    api.layout(layoutId).then(setLayout).catch((err) => setError(err.message));
  }, [layoutId]);

  useEffect(() => {
    setSelectedRouteId(baseRoutes?.routes[0]?.route_id ?? null);
  }, [baseRoutes]);

  useEffect(() => {
    if (!selectedDc) return;
    let active = true;
    let createdSessionId: string | null = null;
    setSession((prev) => {
      if (prev && prev.dc_id !== selectedDc) {
        clearStoredSession(prev.dc_id, prev.wave_id);
        void api.endSession(prev.session_id).catch(() => undefined);
      }
      return null;
    });

    async function ensureSession() {
      try {
        let current = loadStoredSession(selectedDc, waveId);
        if (current) {
          try {
            current = await api.getSession(current.session_id);
          } catch {
            current = null;
            clearStoredSession(selectedDc, waveId);
          }
        }
        if (current && !current.simulator_started) {
          try {
            await api.startSession(current.session_id);
            current = { ...current, simulator_started: true };
          } catch {
            current = null;
            clearStoredSession(selectedDc, waveId);
          }
        }
        if (!current) {
          current = await api.createSession(selectedDc, waveId, true);
          createdSessionId = current.session_id;
        }
        if (active) {
          storeSession(selectedDc, waveId, current);
          setSession(current);
        } else if (createdSessionId) {
          void api.endSession(createdSessionId).catch(() => undefined);
        }
      } catch (err) {
        if (active) setError(err instanceof Error ? err.message : "Unable to start live session");
      }
    }

    void ensureSession();
    return () => {
      active = false;
    };
  }, [selectedDc, waveId]);

  const routes = useMemo<WaveRoutes | null>(() => {
    if (!layoutId) return null;
    const seen = new Set<string>();
    const merged: WaveRoutes["routes"] = [];
    for (const route of baseRoutes?.routes ?? []) {
      if (seen.has(route.route_id)) continue;
      seen.add(route.route_id);
      merged.push(route);
    }
    for (const route of live.routes) {
      if (seen.has(route.route_id)) continue;
      seen.add(route.route_id);
      merged.push(route);
    }
    return {
      wave_id: baseRoutes?.wave_id ?? waveId,
      dc_id: baseRoutes?.dc_id ?? selectedDc,
      layout_id: baseRoutes?.layout_id ?? layoutId,
      pickers: baseRoutes?.pickers ?? [],
      summary: baseRoutes?.summary ?? { baseline_seconds: 0, optimized_seconds: 0, savings_seconds: 0, savings_pct: 0, orders: 0, pick_lines: 0 },
      routes: merged,
    };
  }, [baseRoutes, live.routes, layoutId, selectedDc, waveId]);

  const rawVisibleQueue = session ? live.queue : [];

  const [pickerPool, setPickerPool] = useState<PickerOption[]>([]);
  const [selectedPickers, setSelectedPickers] = useState<Set<string>>(new Set());
  useEffect(() => {
    setPickerPool([]);
    setSelectedPickers(new Set());
  }, [selectedDc]);
  useEffect(() => {
    if (!session) return;
    if (live.workers.length === 0 && live.queue.length === 0) return;
    setPickerPool((prev) => {
      const seen = new Map(prev.map((picker) => [picker.picker_id, picker]));
      for (const worker of live.workers) {
        if (!seen.has(worker.picker_id)) seen.set(worker.picker_id, { picker_id: worker.picker_id, name: worker.name, color: worker.color });
      }
      for (const item of live.queue) {
        if (!seen.has(item.assigned_picker)) {
          seen.set(item.assigned_picker, { picker_id: item.assigned_picker, name: item.picker_name, color: item.picker_color });
        }
      }
      return Array.from(seen.values());
    });
  }, [session, live.workers, live.queue]);

  useEffect(() => {
    if (selectedPickers.size === 0 && pickerPool.length > 0) {
      setSelectedPickers(new Set(pickerPool.slice(0, DEFAULT_PICKER_LIMIT).map((picker) => picker.picker_id)));
    }
  }, [pickerPool, selectedPickers]);

  const visibleQueue = useMemo(
    () => (selectedPickers.size === 0 ? rawVisibleQueue : rawVisibleQueue.filter((item) => selectedPickers.has(item.assigned_picker))),
    [rawVisibleQueue, selectedPickers],
  );
  const filteredWorkers = useMemo(
    () => (selectedPickers.size === 0 ? live.workers : live.workers.filter((worker) => selectedPickers.has(worker.picker_id))),
    [live.workers, selectedPickers],
  );

  useEffect(() => {
    if (visibleQueue.length > 0 && (!selectedRouteId || !visibleQueue.some((item) => item.route_id === selectedRouteId))) {
      setSelectedRouteId(visibleQueue[0].route_id);
    }
  }, [selectedRouteId, visibleQueue]);

  const lastRushSeenRef = useRef<string | null>(null);
  useEffect(() => {
    const latestRush = visibleQueue.find((item) => item.priority === "rush");
    if (latestRush && latestRush.order_id !== lastRushSeenRef.current) {
      lastRushSeenRef.current = latestRush.order_id;
      setSelectedRouteId(latestRush.route_id);
    }
  }, [visibleQueue]);

  async function rushOrder() {
    if (!session) return;
    const eligible = Array.from(selectedPickers);
    await api.rushOrder(session.session_id, eligible.length > 0 ? eligible : undefined);
  }

  const initializing = pickerPool.length === 0 || live.queue.length === 0;

  if (error) return <div className="rounded-2xl border border-red-200 bg-red-50 p-6 text-red-700">{error}</div>;
  if (!routes || !layout) {
    return (
      <div className="flex h-64 items-center justify-center rounded-2xl border bg-white p-6 text-slate-500 shadow-soft">
        <Loader2 className="mr-2 h-4 w-4 animate-spin" /> Loading picking floor…
      </div>
    );
  }

  return (
    <div className="space-y-4">
      <div className="flex items-stretch gap-3">
        <LiveQueueRibbon className="flex-1" queue={visibleQueue} selectedRouteId={selectedRouteId} onSelect={setSelectedRouteId} initializing={initializing} />
        <div className="flex w-72 shrink-0 flex-col gap-3">
          {live.kpis ? (
            <div className="rounded-2xl border border-slate-800 bg-slate-950 p-3 text-white shadow-sm">
              <div className="grid grid-cols-2 gap-2 text-xs">
                <KpiCell label="Queue" value={String(live.kpis.queue_depth)} />
                <KpiCell label="Lines done" value={String(live.kpis.completed_lines)} />
                <KpiCell label="Walk saved" value={`${live.kpis.walk_time_saved_sec}s`} />
                <KpiCell label="On-time" value={`${(live.kpis.on_time_pct * 100).toFixed(1)}%`} />
              </div>
            </div>
          ) : null}
          <button
            onClick={rushOrder}
            disabled={!session}
            className="inline-flex items-center justify-center gap-2 rounded-2xl bg-amber-500 px-5 py-3 text-sm font-semibold text-white shadow-sm disabled:cursor-not-allowed disabled:bg-slate-300"
          >
            <Zap className="h-4 w-4" /> Rush order
          </button>
        </div>
      </div>

      <section className="grid gap-6 lg:grid-cols-[1fr_340px]">
        <WarehouseFloorplan layout={layout} routes={routes} liveWorkers={filteredWorkers} selectedRouteId={selectedRouteId} />
        <aside className="space-y-4">
          <RouteSidebar routes={routes} selectedRouteId={selectedRouteId} />
          <PickerPanel pool={pickerPool} selected={selectedPickers} onChange={setSelectedPickers} loading={pickerPool.length === 0} />
        </aside>
      </section>
    </div>
  );
}

function KpiCell({ label, value }: { label: string; value: string }) {
  return (
    <div className="rounded-xl bg-slate-900/60 px-2 py-1.5">
      <div className="text-[10px] uppercase tracking-wide text-slate-400">{label}</div>
      <div className="text-sm font-semibold tabular-nums">{value}</div>
    </div>
  );
}

function PickerPanel({
  pool,
  selected,
  onChange,
  loading = false,
}: {
  pool: PickerOption[];
  selected: Set<string>;
  onChange: (next: Set<string>) => void;
  loading?: boolean;
}) {
  const [addOpen, setAddOpen] = useState(false);
  const wrapperRef = useRef<HTMLDivElement | null>(null);
  useEffect(() => {
    if (!addOpen) return;
    function onClick(event: MouseEvent) {
      if (wrapperRef.current && !wrapperRef.current.contains(event.target as Node)) setAddOpen(false);
    }
    window.addEventListener("mousedown", onClick);
    return () => window.removeEventListener("mousedown", onClick);
  }, [addOpen]);

  const selectedPickers = useMemo(() => pool.filter((picker) => selected.has(picker.picker_id)), [pool, selected]);
  const unselectedPickers = useMemo(() => pool.filter((picker) => !selected.has(picker.picker_id)), [pool, selected]);

  function remove(pickerId: string) {
    const next = new Set(selected);
    next.delete(pickerId);
    onChange(next);
  }
  function add(pickerId: string) {
    const next = new Set(selected);
    next.add(pickerId);
    onChange(next);
    if (unselectedPickers.length <= 1) setAddOpen(false);
  }

  return (
    <div className="rounded-3xl border bg-white p-5 shadow-sm">
      <div className="flex items-center justify-between">
        <h3 className="text-lg font-semibold">Pickers</h3>
        <span className="text-xs text-slate-500">
          {loading ? "loading…" : `${selected.size} of ${pool.length}`}
        </span>
      </div>
      <div className="mt-4 space-y-2">
        {loading ? (
          <div className="flex items-center gap-2 rounded-2xl bg-slate-50 px-3 py-2 text-sm text-slate-500">
            <Loader2 className="h-4 w-4 animate-spin" /> Loading pickers…
          </div>
        ) : selectedPickers.length === 0 ? (
          <div className="rounded-2xl bg-slate-50 px-3 py-2 text-sm text-slate-500">No pickers selected — add one below.</div>
        ) : null}
        {selectedPickers.map((picker) => (
          <div key={picker.picker_id} className="flex items-center justify-between rounded-2xl bg-slate-50 px-3 py-2 text-sm">
            <span className="flex items-center gap-2">
              <span className="h-3 w-3 rounded-full" style={{ background: picker.color }} />
              <span className="font-medium text-slate-800">{picker.name}</span>
            </span>
            <button
              onClick={() => remove(picker.picker_id)}
              className="rounded-full p-1 text-slate-400 hover:bg-slate-200 hover:text-slate-700"
              aria-label={`Remove ${picker.name}`}
            >
              <X className="h-3.5 w-3.5" />
            </button>
          </div>
        ))}
      </div>
      <div className="relative mt-4" ref={wrapperRef}>
        <button
          type="button"
          onClick={() => setAddOpen((value) => !value)}
          disabled={unselectedPickers.length === 0}
          className="inline-flex w-full items-center justify-between gap-2 rounded-2xl border border-dashed border-slate-300 px-3 py-2 text-sm font-semibold text-slate-600 hover:border-slate-400 hover:bg-slate-50 disabled:cursor-not-allowed disabled:opacity-50"
        >
          <span className="inline-flex items-center gap-2">
            <Plus className="h-4 w-4" />
            {unselectedPickers.length === 0 ? "All pickers shown" : "Add picker"}
          </span>
          {unselectedPickers.length > 0 ? <ChevronDown className="h-3 w-3" /> : null}
        </button>
        {addOpen ? (
          <div className="absolute right-0 z-20 mt-2 w-full rounded-2xl border border-slate-200 bg-white p-2 shadow-lg">
            <div className="max-h-64 overflow-y-auto">
              {unselectedPickers.map((picker) => (
                <button
                  key={picker.picker_id}
                  onClick={() => add(picker.picker_id)}
                  className="flex w-full items-center gap-2 rounded-xl px-2 py-1.5 text-left text-sm hover:bg-slate-50"
                >
                  <span className="h-3 w-3 rounded-full" style={{ background: picker.color }} />
                  <span className="flex-1 truncate text-slate-700">{picker.name}</span>
                </button>
              ))}
            </div>
          </div>
        ) : null}
      </div>
    </div>
  );
}
