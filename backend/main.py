from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from backend.config import get_settings
from backend.errors import AppDependencyError
from backend.routes import api, sessions, stream
from backend.services.branch_manager import BranchManager
from backend.services.lakebase import LakebasePoolManager
from backend.services.sessions import SessionService
from backend.services.simulator import SimulatorRegistry
from backend.services.sql import DatabricksSqlService


DIST_DIR = Path(__file__).resolve().parent.parent / "dist"


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    app.state.settings = settings
    app.state.sql = DatabricksSqlService(settings)
    pools = None if settings.demo_mode else LakebasePoolManager(settings)
    app.state.lakebase_pools = pools
    app.state.branch_manager = BranchManager(settings, pools)
    app.state.simulator = SimulatorRegistry(pools, settings, sql=app.state.sql)
    app.state.sessions = SessionService(
        settings=settings,
        branch_manager=app.state.branch_manager,
        simulator=app.state.simulator,
        pools=pools,
    )
    yield
    if pools:
        await pools.close_all()


app = FastAPI(title="Logistics Staffing And Picking", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(api.router)
app.include_router(sessions.router)
app.include_router(stream.router)


@app.exception_handler(AppDependencyError)
async def dependency_error_handler(request: Request, exc: AppDependencyError) -> JSONResponse:
    return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail()})


@app.get("/api/health")
async def health() -> dict[str, object]:
    settings = app.state.settings
    return {
        "ok": True,
        "catalog": settings.catalog,
        "schema": settings.schema_name,
        "demo_mode": settings.demo_mode,
        "lakebase_project_id": settings.lakebase_project_id,
    }


if DIST_DIR.exists():
    app.mount("/assets", StaticFiles(directory=DIST_DIR / "assets"), name="assets")


@app.get("/{path:path}", response_model=None)
async def spa_fallback(path: str):
    index = DIST_DIR / "index.html"
    if index.exists() and not path.startswith("api/"):
        return FileResponse(index)
    port = os.environ.get("DATABRICKS_APP_PORT", "8000")
    return {
        "message": "Logistics Staffing And Picking API is running",
        "local_frontend": f"Run npm run dev and open the Vite server; API is on port {port}.",
    }
