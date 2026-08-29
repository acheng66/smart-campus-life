import logging
import time
from contextlib import asynccontextmanager
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from app.api.routers import (
    admin,
    agent,
    agent_evaluations,
    blogs,
    comments,
    follows,
    health,
    harness_admin,
    knowledge,
    shop_types,
    shops,
    uploads,
    users,
    voucher_orders,
    vouchers,
)
from app.api.result import fail
from app.core.agent_runtime import recover_stale_workflows
from app.core.config import allowed_cors_origins, get_settings, project_path

settings = get_settings()
logger = logging.getLogger("smart-campus-life.request")


@asynccontextmanager
async def lifespan(_: FastAPI):
    """Do not replay interrupted Agent requests; retain their terminal diagnostic state."""
    try:
        recover_stale_workflows(agent.redis_client)
    except Exception:
        logger.warning("Agent stale-workflow recovery skipped", exc_info=True)
    yield


app = FastAPI(title=settings.app_name, version="0.1.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=allowed_cors_origins(settings.cors_origins),
    allow_credentials=True,
    allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
    allow_headers=["Authorization", "Content-Type", "X-Request-ID"],
    expose_headers=["X-Request-ID", "X-Agent-Trace-Id", "X-Agent-Conversation-Id"],
)
image_dir = project_path(settings.upload_dir) / "blogs"
image_dir.mkdir(parents=True, exist_ok=True)
app.mount("/blogs", StaticFiles(directory=image_dir), name="blog-images")


@app.middleware("http")
async def request_trace(request: Request, call_next):
    """Attach a safe correlation ID without logging bodies, tokens, or query data."""
    request_id = request.headers.get("X-Request-ID") or uuid4().hex
    started_at = time.perf_counter()
    try:
        response = await call_next(request)
    except Exception:
        logger.exception("request_id=%s method=%s path=%s failed", request_id, request.method, request.url.path)
        raise
    response.headers["X-Request-ID"] = request_id
    elapsed_ms = round((time.perf_counter() - started_at) * 1000)
    logger.info(
        "request_id=%s method=%s path=%s status=%s duration_ms=%s",
        request_id,
        request.method,
        request.url.path,
        response.status_code,
        elapsed_ms,
    )
    return response


@app.exception_handler(HTTPException)
async def http_exception_handler(_: Request, error: HTTPException) -> JSONResponse:
    return JSONResponse(status_code=error.status_code, content=fail(str(error.detail)))


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(_: Request, __: RequestValidationError) -> JSONResponse:
    return JSONResponse(status_code=422, content=fail("请求参数不正确"))


@app.get("/", include_in_schema=False)
def root() -> RedirectResponse:
    return RedirectResponse(url="/docs")


app.include_router(health.router)
app.include_router(admin.router)
app.include_router(harness_admin.router)
if settings.agent_evaluation_enabled:
    app.include_router(agent_evaluations.router)
app.include_router(agent.router)
app.include_router(blogs.router)
app.include_router(comments.router)
app.include_router(follows.router)
app.include_router(knowledge.router)
app.include_router(shop_types.router)
app.include_router(shops.router)
app.include_router(uploads.router)
app.include_router(users.router)
app.include_router(voucher_orders.router)
app.include_router(vouchers.router)
