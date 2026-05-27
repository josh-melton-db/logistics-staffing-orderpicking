from __future__ import annotations

import asyncio
import json
from typing import AsyncIterator

from fastapi import APIRouter, HTTPException, Request
from sse_starlette.sse import EventSourceResponse


router = APIRouter(prefix="/api/stream", tags=["stream"])


@router.get("/{session_id}/wave")
async def wave_stream(session_id: str, request: Request) -> EventSourceResponse:
    state = request.app.state.simulator.get(session_id)
    if not state:
        raise HTTPException(status_code=404, detail="Live session not found")
    request.app.state.simulator.mark_browser_active(session_id)

    async def events() -> AsyncIterator[dict[str, str]]:
        heartbeat = 0
        snapshot = state.snapshot
        if snapshot:
            yield {"event": "snapshot", "data": json.dumps(snapshot)}
        while not await request.is_disconnected():
            try:
                event = await asyncio.wait_for(state.queue.get(), timeout=30)
                request.app.state.simulator.mark_browser_active(session_id)
                yield {
                    "id": event["id"],
                    "event": event["event"],
                    "data": json.dumps(event["data"]),
                }
            except asyncio.TimeoutError:
                heartbeat += 1
                request.app.state.simulator.mark_browser_active(session_id)
                yield {"event": "heartbeat", "data": json.dumps({"heartbeat": heartbeat})}

    return EventSourceResponse(events())
