"""管理员触发和查看校园助手评测结果的可选接口。"""

from fastapi import APIRouter, Depends
from sqlalchemy.orm import Session

from app.api.result import fail, ok
from app.api.routers.admin import require_admin
from app.core.agent_evaluation import CASES, run_evaluation
from app.db import get_db
from app.schemas import AgentEvaluationRunRequest, UserResponse

router = APIRouter(prefix="/admin/agent/evaluations", tags=["agent evaluations"])


@router.get("/cases")
def cases(_: UserResponse = Depends(require_admin)) -> dict:
    return ok(CASES)


@router.post("/run")
def run(
    payload: AgentEvaluationRunRequest | None = None,
    _: UserResponse = Depends(require_admin),
    db: Session = Depends(get_db),
) -> dict:
    try:
        return ok(run_evaluation(payload or AgentEvaluationRunRequest(), db))
    except ValueError as error:
        return fail(str(error))
