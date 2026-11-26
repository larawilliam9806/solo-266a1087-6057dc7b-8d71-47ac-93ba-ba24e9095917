from __future__ import annotations

from typing import Any

from fastapi import FastAPI, Header, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from . import __version__
from .errors import (
    BatchNotFoundError,
    InvalidReportStateError,
    OperationNotFoundError,
    PlanNotFoundError,
    ScheduleValidationError,
)
from .scheduler import plan_from_dict
from .service import PlanService

service = PlanService()

app = FastAPI(
    title="Local Object Storage EC Repair Scheduler",
    description=(
        "Erasure-coding stripe repair planner with capacity, node bandwidth, "
        "pair-link bandwidth, batch reporting, retry idempotency, and source reuse."
    ),
    version=__version__,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(ScheduleValidationError)
async def validation_exception_handler(_: Request, exc: ScheduleValidationError) -> JSONResponse:
    return JSONResponse(
        status_code=422,
        content={
            "error": "INVALID_SCHEDULING_REQUEST",
            "message": exc.message,
            "details": exc.details,
        },
    )


@app.exception_handler(PlanNotFoundError)
async def plan_not_found_handler(_: Request, exc: PlanNotFoundError) -> JSONResponse:
    return JSONResponse(
        status_code=404,
        content={"error": "PLAN_NOT_FOUND", "message": f"plan not found: {exc}"},
    )


@app.exception_handler(BatchNotFoundError)
async def batch_not_found_handler(_: Request, exc: BatchNotFoundError) -> JSONResponse:
    return JSONResponse(
        status_code=404,
        content={"error": "BATCH_NOT_FOUND", "message": f"batch not found: {exc}"},
    )


@app.exception_handler(OperationNotFoundError)
async def operation_not_found_handler(_: Request, exc: OperationNotFoundError) -> JSONResponse:
    return JSONResponse(
        status_code=404,
        content={
            "error": "OPERATION_NOT_FOUND",
            "message": (
                f"operation {exc} has no committed write in this plan; "
                "only successfully reported writes can be registered as lost"
            ),
        },
    )


@app.exception_handler(InvalidReportStateError)
async def invalid_state_handler(_: Request, exc: InvalidReportStateError) -> JSONResponse:
    return JSONResponse(
        status_code=409,
        content={
            "error": exc.code,
            "message": exc.message,
            "details": exc.details,
        },
    )


@app.get("/")
async def root() -> dict[str, Any]:
    return {
        "service": "ec-repair-scheduler",
        "version": __version__,
        "docs": "/docs",
        "health": "/healthz",
        "endpoints": {
            "evaluate": "POST /api/schedule",
            "create_plan": "POST /api/v1/plans",
            "get_plan": "GET /api/v1/plans/{plan_id}",
            "report_batch": "POST /api/v1/plans/{plan_id}/batches/{batch_id}/report",
            "retry_batch": "POST /api/v1/plans/{plan_id}/batches/{batch_id}/retry",
            "register_lost_shard": "POST /api/v1/plans/{plan_id}/lost-shards",
            "list_lost_shards": "GET /api/v1/plans/{plan_id}/lost-shards",
        },
    }


@app.get("/health")
@app.get("/healthz")
@app.get("/api/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


# Stateless evaluation: returns the plan/blocker but does not create report state.
@app.post("/schedule")
@app.post("/repair/schedule")
@app.post("/api/schedule")
@app.post("/api/v1/schedule")
@app.post("/api/repair/schedule")
async def evaluate_schedule(payload: dict[str, Any]) -> dict[str, Any]:
    return plan_from_dict(payload)


@app.post("/plans")
@app.post("/plan")
@app.post("/api/plan")
@app.post("/api/plans")
@app.post("/api/v1/plans")
@app.post("/api/v1/repair-plans")
@app.post("/repair/plan")
@app.post("/repair-plans")
@app.post("/api/repair/plan")
@app.post("/api/repair/plans")
@app.post("/api/repair-plans")
@app.post("/api/repair-plan/generate")
async def create_plan(payload: dict[str, Any]) -> dict[str, Any]:
    return await service.create_plan(payload)


@app.get("/plans")
@app.get("/api/plans")
@app.get("/api/v1/plans")
@app.get("/api/v1/repair-plans")
@app.get("/repair-plans")
@app.get("/api/repair-plans")
async def list_plans() -> list[dict[str, Any]]:
    return await service.list_plans()


@app.get("/plans/{plan_id}")
@app.get("/plan/{plan_id}")
@app.get("/api/plans/{plan_id}")
@app.get("/api/plan/{plan_id}")
@app.get("/api/v1/plans/{plan_id}")
@app.get("/api/v1/repair-plans/{plan_id}")
@app.get("/repair/{plan_id}")
@app.get("/repair-plans/{plan_id}")
@app.get("/api/repair-plans/{plan_id}")
async def get_plan(plan_id: str) -> dict[str, Any]:
    return await service.get_plan(plan_id)


@app.get("/api/v1/plans/{plan_id}/batches/{batch_id}")
@app.get("/plans/{plan_id}/batches/{batch_id}")
async def get_batch(plan_id: str, batch_id: str) -> dict[str, Any]:
    plan = await service.get_plan(plan_id)
    for batch in plan.get("batches", []):
        if batch["batch_id"] == batch_id or str(batch.get("sequence")) == batch_id:
            return batch
    raise BatchNotFoundError(batch_id)


async def _report(
    plan_id: str,
    batch_id: str | None,
    payload: dict[str, Any] | None,
    idempotency_key: str | None,
    x_idempotency_key: str | None,
) -> dict[str, Any]:
    return await service.report_batch(
        plan_id,
        batch_id,
        payload or {},
        idempotency_key=idempotency_key or x_idempotency_key,
    )


@app.post("/api/v1/plans/{plan_id}/batches/{batch_id}/report")
@app.post("/api/v1/repair-plans/{plan_id}/batches/{batch_id}/report")
@app.post("/api/plans/{plan_id}/batches/{batch_id}/report")
@app.post("/plans/{plan_id}/batches/{batch_id}/report")
@app.post("/repair/{plan_id}/batches/{batch_id}/report")
@app.post("/repair-plans/{plan_id}/batches/{batch_id}/report")
@app.put("/api/v1/plans/{plan_id}/batches/{batch_id}/report")
async def report_batch(
    plan_id: str,
    batch_id: str,
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    return await _report(plan_id, batch_id, payload, idempotency_key, x_idempotency_key)


# Batch id may be in the body for clients that prefer a flat report endpoint.
@app.post("/api/v1/plans/{plan_id}/report")
@app.post("/api/v1/repair-plans/{plan_id}/report")
@app.post("/api/plans/{plan_id}/report")
@app.post("/plans/{plan_id}/report")
@app.post("/repair-plans/{plan_id}/report")
@app.post("/repair/{plan_id}/report")
async def report_plan_flat(
    plan_id: str,
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    body = payload or {}
    return await _report(
        plan_id,
        body.get("batch_id") or body.get("batch"),
        body,
        idempotency_key,
        x_idempotency_key,
    )


@app.post("/report")
@app.post("/reports")
@app.post("/api/report")
@app.post("/api/reports")
@app.post("/batch/report")
@app.post("/api/batch/report")
@app.post("/api/repair/report")
async def report_by_body(
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    body = payload or {}
    plan_id = body.get("plan_id")
    if not plan_id:
        raise ScheduleValidationError("plan_id is required")
    return await _report(
        str(plan_id),
        body.get("batch_id") or body.get("batch"),
        body,
        idempotency_key,
        x_idempotency_key,
    )


@app.post("/retry")
@app.post("/api/retry")
@app.post("/api/batch/retry")
@app.post("/api/reports/retry")
async def retry_by_body(
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    body = payload or {}
    plan_id = body.get("plan_id")
    if not plan_id:
        raise ScheduleValidationError("plan_id is required")
    return await service.retry_batch(
        str(plan_id),
        body.get("batch_id") or body.get("batch"),
        body,
        idempotency_key or x_idempotency_key,
    )


@app.post("/api/v1/plans/{plan_id}/batches/{batch_id}/retry")
@app.post("/api/v1/repair-plans/{plan_id}/batches/{batch_id}/retry")
@app.post("/api/plans/{plan_id}/batches/{batch_id}/retry")
@app.post("/plans/{plan_id}/batches/{batch_id}/retry")
@app.post("/repair/{plan_id}/batches/{batch_id}/retry")
async def retry_batch(
    plan_id: str,
    batch_id: str,
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    key = idempotency_key or x_idempotency_key
    return await service.retry_batch(plan_id, batch_id, payload or {}, key)


@app.post("/api/v1/plans/{plan_id}/retry")
@app.post("/api/v1/repair-plans/{plan_id}/retry")
@app.post("/api/plans/{plan_id}/retry")
@app.post("/plans/{plan_id}/retry")
@app.post("/repair-plans/{plan_id}/retry")
@app.post("/repair/{plan_id}/retry")
async def retry_flat(
    plan_id: str,
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    body = payload or {}
    return await service.retry_batch(
        plan_id,
        body.get("batch_id") or body.get("batch"),
        body,
        idempotency_key or x_idempotency_key,
    )


@app.post("/api/v1/plans/{plan_id}/lost-shards")
@app.post("/api/v1/repair-plans/{plan_id}/lost-shards")
@app.post("/api/plans/{plan_id}/lost-shards")
@app.post("/plans/{plan_id}/lost-shards")
@app.post("/api/v1/plans/{plan_id}/losses")
@app.post("/api/v1/plans/{plan_id}/shard-losses")
async def register_lost_shard(
    plan_id: str,
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    body = payload or {}
    return await service.register_lost_shard(
        plan_id,
        body.get("operation_id") or body.get("operation"),
        body,
        idempotency_key or x_idempotency_key,
    )


# Flat form: plan_id and operation_id both travel in the body.
@app.post("/api/lost-shards")
@app.post("/api/losses")
@app.post("/lost-shards")
@app.post("/api/repair/lost-shards")
async def register_lost_shard_flat(
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    body = payload or {}
    plan_id = body.get("plan_id")
    if not plan_id:
        raise ScheduleValidationError("plan_id is required")
    return await service.register_lost_shard(
        str(plan_id),
        body.get("operation_id") or body.get("operation"),
        body,
        idempotency_key or x_idempotency_key,
    )


@app.get("/api/v1/plans/{plan_id}/lost-shards")
@app.get("/api/v1/repair-plans/{plan_id}/lost-shards")
@app.get("/api/plans/{plan_id}/lost-shards")
@app.get("/plans/{plan_id}/lost-shards")
@app.get("/api/v1/plans/{plan_id}/losses")
async def list_lost_shards(plan_id: str) -> dict[str, Any]:
    return await service.list_lost_shards(plan_id)
