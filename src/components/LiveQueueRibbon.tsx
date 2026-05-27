import { Loader2 } from "lucide-react";
import type { LiveQueueItem } from "@/hooks/useLiveWave";

export default function LiveQueueRibbon({
  queue,
  selectedRouteId,
  onSelect,
  className = "",
  initializing = false,
}: {
  queue: LiveQueueItem[];
  selectedRouteId?: string | null;
  onSelect: (routeId: string) => void;
  className?: string;
  initializing?: boolean;
}) {
  return (
    <div className={`min-w-0 rounded-3xl border bg-white p-4 shadow-sm ${className}`}>
      <div className="mb-3 flex items-center justify-between">
        <h3 className="font-semibold">Live pick queue</h3>
        <span className="text-sm text-slate-500">
          {initializing ? (
            <span className="inline-flex items-center gap-1">
              <Loader2 className="h-3.5 w-3.5 animate-spin" /> initializing…
            </span>
          ) : (
            `${queue.length} active`
          )}
        </span>
      </div>
      <div className="rounded-2xl border border-slate-200 bg-slate-50/60 p-3">
        <div className="flex gap-3 overflow-x-auto pb-1">
        {queue.length === 0 ? (
          <div className="flex items-center gap-2 text-sm text-slate-500">
            <Loader2 className="h-4 w-4 animate-spin" /> Connecting to queue stream…
          </div>
        ) : null}
        {queue.map((item) => (
          <button
            key={item.order_id}
            onClick={() => onSelect(item.route_id)}
            className={[
              "min-w-44 rounded-2xl border p-3 text-left text-sm transition",
              selectedRouteId === item.route_id ? "ring-2 ring-offset-2" : "",
              item.priority === "rush" ? "border-red-200 bg-red-50 text-red-900" : "border-slate-200 bg-slate-50",
            ].join(" ")}
            style={selectedRouteId === item.route_id ? { borderColor: item.picker_color, boxShadow: `0 0 0 3px ${item.picker_color}33` } : undefined}
          >
            <div className="flex items-center justify-between gap-2">
              <span className="font-semibold">{item.order_id}</span>
              <span className="h-3 w-3 rounded-full" style={{ background: item.picker_color }} />
            </div>
            <div className="mt-1 text-xs opacity-75">{item.priority} · {item.status}</div>
            <div className="mt-2 flex items-center justify-between text-xs">
              <span>{item.lines} lines</span>
              <span>{item.picker_name}</span>
            </div>
          </button>
        ))}
        </div>
      </div>
    </div>
  );
}
