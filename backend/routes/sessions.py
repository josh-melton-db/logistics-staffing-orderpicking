from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

from backend.errors import AppDependencyError, dependency_http_exception


router = APIRouter(prefix="/api/sessions", tags=["sessions"])


class CreateSessionRequest(BaseModel):
    wave_id: str
    dc_id: str
    start_simulator: bool = True


class RushOrderRequest(BaseModel):
    picker_ids: list[str] | None = None


class ShiftApprovalRequest(BaseModel):
    dc_id: str
    shift_date: str
    shift_name: str


def _user_email(request: Request) -> str | None:
    forwarded = request.headers.get("x-forwarded-email")
    if forwarded:
        return forwarded
    user = request.headers.get("x-databricks-user-name")
    return user


@router.post("")
async def create_session(payload: CreateSessionRequest, request: Request) -> dict[str, Any]:
    session_service = request.app.state.sessions
    try:
        session = await session_service.create(
            wave_id=payload.wave_id,
            dc_id=payload.dc_id,
            user_email=_user_email(request),
            start_simulator=payload.start_simulator,
        )
    except AppDependencyError as exc:
        raise dependency_http_exception(exc) from exc
    return {
        "session_id": session.session_id,
        "branch_id": session.branch_id,
        "branch_endpoint": session.branch_endpoint,
        "sse_url": f"/api/stream/{session.session_id}/wave",
        "wave_id": session.wave_id,
        "dc_id": session.dc_id,
        "ttl_expires_at": session.ttl_expires_at.isoformat(),
        "status": session.status,
        "simulator_started": session.simulator_started,
    }


@router.get("/{session_id}")
async def get_session(session_id: str, request: Request) -> dict[str, Any]:
    session = await request.app.state.sessions.get(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")
    return {
        "session_id": session.session_id,
        "branch_id": session.branch_id,
        "branch_endpoint": session.branch_endpoint,
        "sse_url": f"/api/stream/{session.session_id}/wave",
        "wave_id": session.wave_id,
        "dc_id": session.dc_id,
        "status": session.status,
        "ttl_expires_at": session.ttl_expires_at.isoformat(),
        "simulator_started": session.simulator_started,
    }


@router.post("/{session_id}/start")
async def start_session(session_id: str, request: Request) -> dict[str, Any]:
    try:
        started = await request.app.state.sessions.start_simulator(session_id)
    except AppDependencyError as exc:
        raise dependency_http_exception(exc) from exc
    if not started:
        raise HTTPException(status_code=404, detail="Session not found")
    return {"status": "started"}


@router.delete("/{session_id}")
async def end_session(session_id: str, request: Request) -> dict[str, Any]:
    try:
        ended = await request.app.state.sessions.end(session_id)
    except AppDependencyError as exc:
        raise dependency_http_exception(exc) from exc
    if not ended:
        raise HTTPException(status_code=404, detail="Session not found")
    return {"status": "ended"}


@router.post("/{session_id}/rush-order")
async def rush_order(session_id: str, request: Request, payload: RushOrderRequest | None = None) -> dict[str, Any]:
    picker_ids = payload.picker_ids if payload else None
    ok = await request.app.state.sessions.inject_rush_order(session_id, picker_ids=picker_ids)
    if not ok:
        raise HTTPException(status_code=404, detail="Session not found")
    return {"status": "queued"}


@router.post("/{session_id}/activity")
async def browser_activity(session_id: str, request: Request) -> dict[str, Any]:
    active = await request.app.state.sessions.mark_browser_active(session_id)
    if not active:
        raise HTTPException(status_code=404, detail="Session not found")
    return {"status": "active"}


@router.post("/{session_id}/shift-approvals")
async def approve_shift(session_id: str, request: Request, payload: ShiftApprovalRequest) -> dict[str, Any]:
    try:
        approval = await request.app.state.sessions.approve_shift(
            session_id,
            dc_id=payload.dc_id,
            shift_date=payload.shift_date,
            shift_name=payload.shift_name,
        )
    except AppDependencyError as exc:
        raise dependency_http_exception(exc) from exc
    if not approval:
        raise HTTPException(status_code=404, detail="Session not found")
    return {"approval": approval}


@router.get("/{session_id}/shift-approvals")
async def shift_approvals(session_id: str, request: Request) -> dict[str, Any]:
    try:
        approvals = await request.app.state.sessions.list_shift_approvals(session_id)
    except AppDependencyError as exc:
        raise dependency_http_exception(exc) from exc
    if approvals is None:
        raise HTTPException(status_code=404, detail="Session not found")
    return {"approvals": approvals}


@router.get("/{session_id}/live-state")
async def live_state(session_id: str, request: Request) -> dict[str, Any]:
    try:
        state = await request.app.state.sessions.live_state(session_id)
    except AppDependencyError as exc:
        raise dependency_http_exception(exc) from exc
    if state is None:
        raise HTTPException(status_code=404, detail="Session not found")
    return state
