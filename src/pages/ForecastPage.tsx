import { useMemo, useState } from "react";
import { ArrowRight, Loader2, TrendingUp, Warehouse } from "lucide-react";
import { Link } from "react-router-dom";
import { type DcForecastCard } from "@/lib/api";
import { useDemoData } from "@/lib/demo-store";

export default function ForecastPage() {
  const { data: bootstrap, loading, error, setSelectedDc } = useDemoData();
  const [filter, setFilter] = useState<"all" | "risk">("all");
  const data = bootstrap?.forecast ?? null;

  const stats = useMemo(() => {
    if (!data) return null;
    return {
      weeklyLines: data.summary.weekly_lines,
      laborGap: data.summary.labor_gap,
      riskSites: data.summary.high_risk_sites,
    };
  }, [data]);
  const visibleDcs = useMemo(
    () => (filter === "risk" ? data?.dcs.filter((dc) => dc.sla_risk >= 0.1) ?? [] : data?.dcs ?? []),
    [data, filter],
  );

  if (error) return <div className="rounded-2xl border border-red-200 bg-red-50 p-6 text-red-700">{error}</div>;
  if (loading || !data || !stats) {
    return (
      <div className="flex h-64 items-center justify-center rounded-2xl border bg-white p-6 text-slate-500 shadow-soft">
        <Loader2 className="mr-2 h-4 w-4 animate-spin" /> Loading forecasts...
      </div>
    );
  }

  return (
    <div className="space-y-6">
      <header className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <div className="flex items-center gap-3">
            <TrendingUp className="h-6 w-6 text-blue-600" />
            <h2 className="text-3xl font-semibold tracking-tight">Demand forecast</h2>
          </div>
          <p className="mt-2 text-sm text-slate-500">Select a distribution center to inspect staffing coverage.</p>
        </div>
        <div className="flex gap-2">
          <button onClick={() => setFilter("all")} className={buttonClass(filter === "all")}>
            All DCs ({data.dcs.length})
          </button>
          <button onClick={() => setFilter("risk")} className={buttonClass(filter === "risk")}>
            At risk ({stats.riskSites})
          </button>
        </div>
      </header>

      <section className="grid grid-cols-1 gap-3 sm:grid-cols-3">
        <Metric label="Weekly lines" value={stats.weeklyLines.toLocaleString()} />
        <Metric label="Labor gap" value={`${stats.laborGap} workers`} />
        <Metric label="Risk sites" value={`${stats.riskSites} DCs`} />
      </section>

      <section className="grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-3">
        {visibleDcs.map((dc) => (
          <DcCard key={dc.dc_id} dc={dc} onSelect={setSelectedDc} />
        ))}
      </section>
    </div>
  );
}

function DcCard({ dc, onSelect }: { dc: DcForecastCard; onSelect: (dcId: string) => void }) {
  const shortage = Number(dc.staffing.shortage_workers ?? 0);
  const peak = dc.peak_shift;
  return (
    <article className="group rounded-3xl border border-slate-200 bg-white p-5 shadow-sm transition hover:border-blue-200 hover:shadow-soft">
      <div className="flex items-start justify-between gap-3">
        <div>
          <div className="flex items-center gap-2">
            <Warehouse className="h-5 w-5 text-blue-600" />
            <h3 className="font-semibold">{dc.name}</h3>
          </div>
          <div className="mt-1 text-sm text-slate-500">
            {dc.city}, {dc.country}
          </div>
        </div>
        <span className={`rounded-full px-2 py-1 text-xs font-semibold ${dc.sla_risk >= 0.1 ? "bg-amber-100 text-amber-800" : "bg-green-100 text-green-800"}`}>
          {dc.sla_risk >= 0.1 ? "At risk" : "Steady"}
        </span>
      </div>

      <div className="mt-4 grid grid-cols-3 gap-2 text-sm">
        <MiniStat label="Lines" value={dc.weekly_lines.toLocaleString()} />
        <MiniStat label="Baseline gap" value={String(dc.labor_gap)} />
        <MiniStat label="Optimized gap" value={String(shortage)} />
      </div>

      <ForecastMiniChart dc={dc} />

      <div className="mt-4 flex items-center justify-between gap-3">
        <div className="text-xs text-slate-500">
          Peak {peak?.date?.slice(5)} {peak?.shift}: <span className="font-semibold text-slate-700">{Number(peak?.forecast_lines ?? 0).toLocaleString()}</span>
        </div>
        <Link onClick={() => onSelect(dc.dc_id)} to={`/staffing?dc=${dc.dc_id}`} className="inline-flex items-center gap-1 rounded-full bg-slate-950 px-3 py-2 text-sm font-semibold text-white">
          Drill in <ArrowRight className="h-4 w-4" />
        </Link>
      </div>
    </article>
  );
}

function ForecastMiniChart({ dc }: { dc: DcForecastCard }) {
  const data = dc.forecast.slice(0, 21);
  const width = 420;
  const height = 128;
  const pad = 16;
  const max = Math.max(...data.flatMap((point) => [Number(point.forecast_lines), Number(point.baseline_capacity_lines ?? point.baseline_lines)]), 1) * 1.08;
  const x = (idx: number) => pad + (idx / Math.max(data.length - 1, 1)) * (width - pad * 2);
  const y = (value: number) => height - pad - (value / max) * (height - pad * 2);
  const forecastPath = data.map((point, idx) => `${idx === 0 ? "M" : "L"}${x(idx)},${y(Number(point.forecast_lines))}`).join(" ");
  const baselinePath = data.map((point, idx) => `${idx === 0 ? "M" : "L"}${x(idx)},${y(Number(point.baseline_capacity_lines ?? point.baseline_lines))}`).join(" ");
  return (
    <div className="mt-4 rounded-2xl bg-slate-50 p-3">
      <svg viewBox={`0 0 ${width} ${height}`} className="h-32 w-full">
        {[0, 1, 2].map((row) => (
          <line key={row} x1={pad} x2={width - pad} y1={pad + row * 38} y2={pad + row * 38} stroke="#e2e8f0" strokeDasharray="3 6" />
        ))}
        <path d={baselinePath} fill="none" stroke="#f59e0b" strokeWidth={2.5} />
        <path d={forecastPath} fill="none" stroke="#2563eb" strokeWidth={3} />
        {data.map((point, idx) => (
          <circle key={`${point.date}-${point.shift}`} cx={x(idx)} cy={y(Number(point.forecast_lines))} r={2.5} fill="#2563eb" />
        ))}
      </svg>
      <div className="mt-1 flex items-center gap-4 text-[11px] text-slate-500">
        <span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-blue-600" /> Forecast</span>
        <span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-amber-500" /> Baseline staffing</span>
      </div>
    </div>
  );
}

function Metric({ label, value }: { label: string; value: string }) {
  return (
    <div className="rounded-2xl border bg-white p-4 shadow-sm">
      <div className="text-xs uppercase tracking-wide text-slate-500">{label}</div>
      <div className="mt-1 text-2xl font-semibold tabular-nums">{value}</div>
    </div>
  );
}

function MiniStat({ label, value }: { label: string; value: string }) {
  return (
    <div className="rounded-xl bg-slate-50 p-2">
      <div className="text-[10px] uppercase tracking-wide text-slate-500">{label}</div>
      <div className="mt-1 font-semibold tabular-nums">{value}</div>
    </div>
  );
}

function buttonClass(active: boolean) {
  return [
    "rounded-full px-3 py-2 text-sm font-semibold transition",
    active ? "bg-slate-950 text-white" : "bg-white text-slate-600 ring-1 ring-slate-200 hover:text-slate-950",
  ].join(" ");
}
