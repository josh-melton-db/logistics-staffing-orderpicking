import { createContext, useContext, useEffect, useMemo, useState, type ReactNode } from "react";
import { api, type BootstrapPayload, type DcForecastCard } from "@/lib/api";

interface DemoStore {
  data: BootstrapPayload | null;
  loading: boolean;
  error: string | null;
  selectedDc: string;
  selectedDcCard: DcForecastCard | null;
  setSelectedDc: (dcId: string) => void;
}

const DemoDataContext = createContext<DemoStore | null>(null);

export function DemoDataProvider({ children }: { children: ReactNode }) {
  const [data, setData] = useState<BootstrapPayload | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [selectedDc, setSelectedDc] = useState("DE-CEN");

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    api.bootstrap()
      .then((payload) => {
        if (cancelled) return;
        setData(payload);
        setSelectedDc((current) =>
          payload.forecast.dcs.some((dc) => dc.dc_id === current)
            ? current
            : payload.forecast.primary_dc_id,
        );
      })
      .catch((err) => {
        if (!cancelled) setError(err instanceof Error ? err.message : String(err));
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, []);

  const selectedDcCard = useMemo(
    () => data?.forecast.dcs.find((dc) => dc.dc_id === selectedDc) ?? null,
    [data, selectedDc],
  );

  return (
    <DemoDataContext.Provider value={{ data, loading, error, selectedDc, selectedDcCard, setSelectedDc }}>
      {children}
    </DemoDataContext.Provider>
  );
}

export function useDemoData() {
  const context = useContext(DemoDataContext);
  if (!context) {
    throw new Error("useDemoData must be used inside DemoDataProvider");
  }
  return context;
}
