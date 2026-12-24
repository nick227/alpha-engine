"""FastAPI research API. Bind loopback. CadenceDesk is the authenticated public edge."""
from __future__ import annotations

from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app.research.job_store import JOBS_DB, connect
from app.research.research_api.auth import require_service
from app.research.research_api.datasets import router as datasets_router
from app.research.research_api.examples import router as examples_router
from app.research.research_api.jobs import router as jobs_router
from app.research.research_api.results import router as results_router
from app.research.research_api.saved import router as saved_router
from app.research.warehouse import DB

app = FastAPI(title="Alpha Engine Research API", version="research_api/v1")
app.state.warehouse = DB
app.state.jobs_db = JOBS_DB


@app.middleware("http")
async def service_auth(request: Request, call_next):
    try:
        require_service(request)
    except Exception as exc:
        status = getattr(exc, "status_code", 401)
        detail = getattr(exc, "detail", "unauthorized")
        return JSONResponse(status_code=status, content={"error": detail})
    return await call_next(request)


@app.get("/health")
def health() -> dict[str, str]:
    connect().close()
    return {"status": "ok", "contract": "research_api/v1"}


app.include_router(datasets_router, prefix="/research/v1")
app.include_router(jobs_router, prefix="/research/v1")
app.include_router(results_router, prefix="/research/v1")
app.include_router(saved_router, prefix="/research/v1")
app.include_router(examples_router, prefix="/research/v1")


def configure(*, warehouse: Path, jobs_db: Path) -> None:
    from app.research import job_store as JS
    from app.research import owner_store as OS

    app.state.warehouse = warehouse
    app.state.jobs_db = jobs_db
    JS.JOBS_DB = jobs_db
    OS.PRIVATE_ROOT = warehouse.parent / "private"
