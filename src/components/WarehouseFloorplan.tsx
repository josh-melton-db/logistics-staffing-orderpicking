import type { RoutePoint, WarehouseLayout, WaveRoutes } from "@/lib/api";
import type { LiveWorker } from "@/hooks/useLiveWave";

interface WarehouseFloorplanProps {
  layout: WarehouseLayout;
  routes: WaveRoutes;
  liveWorkers?: LiveWorker[];
  selectedRouteId?: string | null;
}

function center(rect: { x: number; y: number; w: number; h: number }) {
  return { x: rect.x + rect.w / 2, y: rect.y + rect.h / 2 };
}

function polyline(points: RoutePoint[]) {
  return points.map((point) => `${point.x},${point.y}`).join(" ");
}

export default function WarehouseFloorplan({ layout, routes, liveWorkers = [], selectedRouteId }: WarehouseFloorplanProps) {
  const zoneCenters = new Map<number, { x: number; y: number }>();
  zoneCenters.set(layout.staging.id ?? 0, center(layout.staging));
  layout.zones.forEach((zone) => zoneCenters.set(zone.id ?? 0, center(zone)));
  const selectedRoute = routes.routes.find((route) => route.route_id === selectedRouteId) ?? routes.routes[0];

  return (
    <div className="relative overflow-hidden rounded-3xl border border-slate-200 bg-white shadow-sm">
      <svg viewBox={layout.viewBox.join(" ")} className="h-[540px] w-full">
        <rect x={0} y={0} width={layout.viewBox[2]} height={layout.viewBox[3]} fill="#f8fafc" />
        {layout.shelves.map((shelf) => (
          <g key={shelf.label}>
            <rect x={shelf.x} y={shelf.y} width={shelf.w} height={shelf.h} rx={8} fill="#cbd5e1" opacity={0.65} />
            <text x={shelf.x + 10} y={shelf.y + 14} className="fill-slate-500 text-[10px] font-medium">{shelf.label}</text>
          </g>
        ))}
        {layout.edges.map(([from, to]) => {
          const a = zoneCenters.get(from);
          const b = zoneCenters.get(to);
          if (!a || !b) return null;
          return <line key={`${from}-${to}`} x1={a.x} y1={a.y} x2={b.x} y2={b.y} stroke="#e2e8f0" strokeWidth={2} strokeDasharray="4 8" />;
        })}
        <rect x={layout.staging.x} y={layout.staging.y} width={layout.staging.w} height={layout.staging.h} rx={14} fill="#dbeafe" stroke="#2563eb" strokeWidth={2} />
        <text x={layout.staging.x + 12} y={layout.staging.y + 16} className="fill-blue-800 text-[12px] font-semibold">{layout.staging.label}</text>
        {layout.zones.map((zone) => (
          <g key={zone.id}>
            <rect x={zone.x} y={zone.y} width={zone.w} height={zone.h} rx={12} fill={zone.id === 15 ? "#dcfce7" : "#fff"} stroke={zone.id === 15 ? "#16a34a" : "#cbd5e1"} strokeWidth={1.5} />
            <text x={zone.x + 8} y={zone.y + 18} className="fill-slate-700 text-[10px] font-semibold">{zone.label}</text>
            <text x={zone.x + 8} y={zone.y + 32} className="fill-slate-400 text-[9px]">Z{zone.id}</text>
          </g>
        ))}
        {selectedRoute ? (
          <g>
            <polyline points={polyline(selectedRoute.points)} fill="none" stroke={selectedRoute.color} strokeWidth={5} strokeLinecap="round" strokeLinejoin="round" opacity={0.78} />
            {selectedRoute.points.map((point, index) => (
              <circle key={`${selectedRoute.route_id}-${point.zone_id}-${index}`} cx={point.x} cy={point.y} r={index === 0 ? 6 : 4} fill="white" stroke={selectedRoute.color} strokeWidth={2} />
            ))}
          </g>
        ) : null}
        {liveWorkers.map((worker) => (
          <g key={worker.picker_id} style={{ transition: "transform 650ms linear", transform: `translate(${worker.x}px, ${worker.y}px)` }}>
            <circle r={14} fill={worker.color} stroke="white" strokeWidth={4} />
            <text y={4} textAnchor="middle" className="fill-white text-[9px] font-bold">{worker.picker_id.slice(-3)}</text>
            {worker.status === "picking" ? <circle r={20} fill="none" stroke={worker.color} strokeWidth={2} opacity={0.35} /> : null}
          </g>
        ))}
      </svg>
    </div>
  );
}
