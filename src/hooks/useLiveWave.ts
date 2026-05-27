import { useEffect, useState } from "react";
import { subscribeToSse } from "@/lib/sse";
import { api, type LiveKpis, type LiveQueueItem, type LiveWorker, type WaveRoutes } from "@/lib/api";

export type { LiveKpis, LiveQueueItem, LiveWorker };

export interface LiveWaveState {
  workers: LiveWorker[];
  queue: LiveQueueItem[];
  routes: WaveRoutes["routes"];
  kpis: LiveKpis | null;
  connected: boolean;
}

const initial: LiveWaveState = { workers: [], queue: [], routes: [], kpis: null, connected: false };

export function useLiveWave(sessionId?: string | null, sseUrl?: string | null): LiveWaveState {
  const [state, setState] = useState<LiveWaveState>(initial);

  useEffect(() => {
    if (!sessionId) {
      setState(initial);
      return;
    }
    const activeSessionId = sessionId;
    let cancelled = false;

    const applyPayload = (payload: {
      workers?: LiveWorker[];
      queue?: LiveQueueItem[];
      routes?: WaveRoutes["routes"];
      kpis?: LiveKpis | null;
    }) => {
      setState((prev) => ({
        workers: payload.workers ?? prev.workers,
        queue: payload.queue ?? prev.queue,
        routes: payload.routes ?? prev.routes,
        kpis: payload.kpis ?? prev.kpis,
        connected: true,
      }));
    };

    async function refresh() {
      try {
        const payload = await api.liveState(activeSessionId);
        if (cancelled) return;
        applyPayload(payload);
      } catch {
        if (!cancelled) setState((prev) => ({ ...prev, connected: false }));
      }
    }

    async function markActive() {
      if (document.visibilityState !== "visible") return;
      try {
        await api.markSessionActive(activeSessionId);
      } catch {
        if (!cancelled) setState((prev) => ({ ...prev, connected: false }));
      }
    }

    void refresh();
    void markActive();
    const interval = window.setInterval(refresh, 2000);
    const activityInterval = window.setInterval(() => {
      void markActive();
    }, 15_000);
    const onVisible = () => {
      if (document.visibilityState === "visible") void markActive();
    };
    window.addEventListener("focus", onVisible);
    document.addEventListener("visibilitychange", onVisible);

    const unsubscribe = sseUrl ? subscribeToSse(sseUrl, {
      snapshot: () => {
        void refresh();
      },
      wave_delta: () => {
        void refresh();
      },
      heartbeat: () => {
        setState((prev) => ({ ...prev, connected: true }));
      },
    }) : undefined;

    return () => {
      cancelled = true;
      if (interval) window.clearInterval(interval);
      window.clearInterval(activityInterval);
      window.removeEventListener("focus", onVisible);
      document.removeEventListener("visibilitychange", onVisible);
      if (unsubscribe) unsubscribe();
    };
  }, [sessionId, sseUrl]);

  return state;
}
