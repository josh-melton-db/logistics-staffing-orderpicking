import type { CreateSessionResponse } from "@/lib/api";

const KEY_PREFIX = "logistics-operational-session";

export function waveIdForDc(dcId: string) {
  if (dcId === "DE-CEN") return "wave-de-cen-thu-am";
  return `wave-${dcId.toLowerCase()}`;
}

function keyFor(dcId: string, waveId: string) {
  return `${KEY_PREFIX}:${dcId}:${waveId}`;
}

export function loadStoredSession(dcId: string, waveId: string): CreateSessionResponse | null {
  try {
    const raw = sessionStorage.getItem(keyFor(dcId, waveId));
    return raw ? (JSON.parse(raw) as CreateSessionResponse) : null;
  } catch {
    return null;
  }
}

export function storeSession(dcId: string, waveId: string, session: CreateSessionResponse) {
  sessionStorage.setItem(keyFor(dcId, waveId), JSON.stringify(session));
}

export function clearStoredSession(dcId: string, waveId: string) {
  sessionStorage.removeItem(keyFor(dcId, waveId));
}
