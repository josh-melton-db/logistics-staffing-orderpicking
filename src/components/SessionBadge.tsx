import { useEffect, useMemo, useState } from "react";
import type { CreateSessionResponse } from "@/lib/api";

export default function SessionBadge({ session }: { session: CreateSessionResponse | null }) {
  const [now, setNow] = useState(Date.now());

  useEffect(() => {
    const id = window.setInterval(() => setNow(Date.now()), 1000);
    return () => window.clearInterval(id);
  }, []);

  const remaining = useMemo(() => {
    if (!session) return null;
    const ms = new Date(session.ttl_expires_at).getTime() - now;
    const hours = Math.max(Math.floor(ms / 3_600_000), 0);
    const minutes = Math.max(Math.floor((ms % 3_600_000) / 60_000), 0);
    return `${hours}h ${minutes}m`;
  }, [now, session]);

  if (!session) {
    return <div className="rounded-full bg-slate-100 px-4 py-2 text-sm text-slate-500">Connecting...</div>;
  }

  return (
    <div className="flex items-center gap-3 rounded-full border bg-white px-4 py-2 text-sm shadow-sm">
      <span className="h-2.5 w-2.5 rounded-full bg-green-500" />
      <span className="font-medium">Live</span>
      <span className="text-slate-500">expires in {remaining}</span>
    </div>
  );
}
