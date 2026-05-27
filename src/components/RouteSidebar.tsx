import { Clock, Footprints } from "lucide-react";
import type { WaveRoutes } from "@/lib/api";

export default function RouteSidebar({ routes, selectedRouteId }: { routes: WaveRoutes; selectedRouteId?: string | null }) {
  const selected = routes.routes.find((route) => route.route_id === selectedRouteId) ?? routes.routes[0];
  return (
    <div className="rounded-3xl border bg-white p-5 shadow-sm">
      <h3 className="text-lg font-semibold">Selected work item</h3>
      {selected ? (
        <div className="mt-4 space-y-3">
          <div className="rounded-2xl bg-slate-50 p-3">
            <div className="flex items-center gap-2">
              <span className="h-3 w-3 rounded-full" style={{ background: selected.color }} />
              <span className="font-semibold">{selected.order_id}</span>
            </div>
            <div className="mt-1 text-sm text-slate-500">{selected.picker_name} · {selected.pick_lines} lines</div>
          </div>
          <div className="grid grid-cols-2 gap-3">
            <Metric icon={Clock} label="Walk time" value={`${selected.optimized_seconds}s`} />
            <Metric icon={Footprints} label="Stops" value={String(selected.points.length)} />
          </div>
        </div>
      ) : null}
    </div>
  );
}

function Metric({ icon: Icon, label, value }: { icon: typeof Clock; label: string; value: string }) {
  return (
    <div className="rounded-2xl bg-slate-50 p-3">
      <Icon className="h-4 w-4 text-blue-600" />
      <div className="mt-2 text-xs text-slate-500">{label}</div>
      <div className="text-lg font-semibold">{value}</div>
    </div>
  );
}
