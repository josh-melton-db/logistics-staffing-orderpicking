import { NavLink, Navigate, Route, Routes, useLocation } from "react-router-dom";
import { BarChart3, Boxes, Users } from "lucide-react";
import ForecastPage from "@/pages/ForecastPage";
import StaffingPage from "@/pages/StaffingPage";
import PickingPage from "@/pages/PickingPage";
import { DemoDataProvider, useDemoData } from "@/lib/demo-store";
import databricksLogo from "@/assets/databricks_logo.svg";

const nav = [
  { to: "/forecast", label: "Forecast", icon: BarChart3 },
  { to: "/staffing", label: "Staffing", icon: Users },
  { to: "/picking", label: "Live Picking", icon: Boxes },
];

export default function App() {
  return (
    <DemoDataProvider>
      <AppShell />
    </DemoDataProvider>
  );
}

function AppShell() {
  const { selectedDcCard } = useDemoData();
  const location = useLocation();
  const showDcContext = (location.pathname.startsWith("/staffing") || location.pathname.startsWith("/picking")) && Boolean(selectedDcCard);
  return (
    <div className="min-h-screen bg-slate-50 text-slate-950">
      <header className="sticky top-0 z-20 border-b border-white/10 bg-[#1B3139] text-white shadow-lg">
        <div className="mx-auto grid max-w-7xl grid-cols-[1fr_auto_1fr] items-center gap-6 px-6 py-3">
          <div className="flex min-w-0 items-center gap-3">
            <img src={databricksLogo} alt="Databricks" className="h-8 w-auto shrink-0" />
            <div className="h-8 border-l border-white/20" />
            <div>
              <div className="text-lg font-bold leading-tight">Order Picking Execution</div>
              <div className="text-xs text-white/80">Forecast · Staff · Execute</div>
            </div>
          </div>
          <div className="min-h-9 min-w-56 justify-self-center">
            {showDcContext ? (
              <div className="py-2 text-center text-sm font-semibold text-white/85">
                {selectedDcCard?.name}
              </div>
            ) : null}
          </div>
          <nav className="flex justify-end gap-2">
            {nav.map((item) => {
              const Icon = item.icon;
              return (
                <NavLink
                  key={item.to}
                  to={item.to}
                  className={({ isActive }) =>
                    [
                      "flex items-center gap-2 rounded-md border px-3 py-1.5 text-sm font-medium transition",
                      isActive ? "border-white/30 bg-white/15 text-white" : "border-transparent text-white/80 hover:bg-white/10 hover:text-white",
                    ].join(" ")
                  }
                >
                  <Icon className="h-4 w-4" />
                  {item.label}
                </NavLink>
              );
            })}
          </nav>
        </div>
      </header>
      <main className="mx-auto max-w-7xl px-6 py-8">
        <Routes>
          <Route path="/" element={<Navigate to="/forecast" replace />} />
          <Route path="/network" element={<Navigate to="/forecast" replace />} />
          <Route path="/forecast" element={<ForecastPage />} />
          <Route path="/staffing" element={<StaffingPage />} />
          <Route path="/picking" element={<PickingPage />} />
        </Routes>
      </main>
    </div>
  );
}
