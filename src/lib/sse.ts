export type SseHandler = (event: MessageEvent<string>) => void;

export function subscribeToSse(url: string, handlers: Record<string, SseHandler>) {
  const source = new EventSource(url);
  for (const [eventName, handler] of Object.entries(handlers)) {
    source.addEventListener(eventName, handler as EventListener);
  }
  return () => source.close();
}
