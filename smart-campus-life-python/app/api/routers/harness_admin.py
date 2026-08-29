"""Administrator-facing inspection and read-only replay for the Agent Harness."""

from pathlib import Path

from fastapi import APIRouter, Depends
from fastapi.responses import FileResponse
from sqlalchemy.orm import Session

from app.api.result import fail, ok
from app.api.routers.admin import require_admin
from app.api.routers.agent import get_harness_run, harness_catalog, replay_harness_run
from app.db import get_db
from app.schemas import HarnessReplayRequest, UserResponse

router = APIRouter(prefix="/admin/harness", tags=["agent harness"])
CONSOLE_PATH = Path(__file__).resolve().parents[2] / "static" / "harness-console.html"


@router.get("/catalog")
def catalog(_: UserResponse = Depends(require_admin)) -> dict:
    return ok(harness_catalog())


@router.get("/runs/{trace_id}")
def run_detail(trace_id: str, _: UserResponse = Depends(require_admin)) -> dict:
    run = get_harness_run(trace_id)
    return ok(run) if run else fail("Harness 执行记录不存在或已过期")


@router.post("/runs/{trace_id}/replay")
def replay_run(
    trace_id: str,
    payload: HarnessReplayRequest,
    _: UserResponse = Depends(require_admin),
    db: Session = Depends(get_db),
) -> dict:
    response, error = replay_harness_run(trace_id, db, use_configured_model=payload.mode == "configured")
    if error:
        return error
    return ok({"sourceTraceId": trace_id, "replay": response})


@router.get("/console", include_in_schema=False)
def console() -> FileResponse:
    """The page carries no data; its API calls still require an admin token."""
    return FileResponse(CONSOLE_PATH, media_type="text/html")
