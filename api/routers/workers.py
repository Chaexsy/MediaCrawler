"""Worker inspection and fenced controls using the shared queue transaction."""

from typing import Literal
import json
import os
from datetime import date, datetime
from uuid import UUID

from fastapi import APIRouter, HTTPException, Request, Query
from sqlalchemy import select
from api.services import workbuddy_sync
from config.task_filters import LOCAL_TIME
from pydantic import BaseModel, Field, ConfigDict

from api.routers.tasks import checked
from api.services.task_store import get_task_repository

router = APIRouter(prefix="/workers", tags=["workers"])


@router.get('/douyin-pc/status')
async def douyin_pc_status():
    from api.services.douyin_pc import status
    async with get_task_repository().sessions() as db:
        return await status(db, details=True)


class PCControlRequest(BaseModel):
    model_config = ConfigDict(extra='forbid')
    action: Literal['start', 'stop']
    expected_version: str = Field(min_length=1, max_length=80)
    request_id: UUID
    affected_task_ids: list[UUID] = Field(default_factory=list)


@router.post('/douyin-pc/control', status_code=202)
async def control_pc(command: PCControlRequest, request: Request):
    from api.services.douyin_pc import control
    check_origin(request)
    return await checked(control(get_task_repository(), command))


def check_origin(request):
    origin = request.headers.get('origin', '')
    allowed = os.getenv('GLIMMER_WORKBENCH_ORIGIN', 'http://10.101.2.39:8791')
    if origin != allowed or origin != f"{request.url.scheme}://{request.headers.get('host')}":
        raise HTTPException(403, '请从内网工作台管理本地 Worker')


class ImportControl(BaseModel):
    model_config = ConfigDict(extra='forbid')
    action: Literal['start', 'stop']
    request_id: UUID
    expected_version: int


class ImportSync(BaseModel):
    model_config = ConfigDict(extra='forbid')
    request_id: UUID
    start: date | None = None
    end: date | None = None


@router.get('/workbuddy-pc/status')
async def import_status():
    async with get_task_repository().sessions() as db:
        return await workbuddy_sync.status(db)


@router.post('/workbuddy-pc/control', status_code=202)
async def import_control(command: ImportControl, request: Request):
    check_origin(request)
    return await checked(workbuddy_sync.command(get_task_repository(), command.action, str(command.request_id),
                                                version=command.expected_version))


@router.post('/workbuddy-pc/sync', status_code=202)
async def import_sync(command: ImportSync, request: Request):
    check_origin(request)
    start, end = command.start, command.end
    if bool(start) != bool(end) or start and not start <= end <= datetime.now(LOCAL_TIME).date():
        raise HTTPException(422, '请选择有效的补扫起止日期，最晚可选今天')
    return await checked(workbuddy_sync.command(get_task_repository(), 'sync', str(command.request_id),
                                                start=start and start.isoformat(), end=end and end.isoformat()))


@router.get('/workbuddy-pc/runs')
async def import_runs(limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0)):
    run = workbuddy_sync.Run
    async with get_task_repository().sessions() as db:
        rows = list(await db.scalars(select(run).order_by(run.created_at.desc(), run.batch.desc()).offset(offset).limit(limit + 1)))
        return dict(items=[workbuddy_sync.describe(r) for r in rows[:limit]], more=len(rows) > limit)


@router.get("/{instance}/environment")
async def environment(instance: str):
    from database.task_models import RuntimeHeartbeat
    repo = get_task_repository()
    await checked(repo.get_worker(instance))
    async with repo.sessions() as db:
        row = await db.get(RuntimeHeartbeat, instance)
        return json.loads(row.environment_json or "{}")


class AdmissionRequest(BaseModel):
    accepting_tasks: bool


class AssignmentActionRequest(BaseModel):
    task_id: str = Field(min_length=1, max_length=36)
    shard_id: str = Field(min_length=1, max_length=36)
    attempt: int = Field(ge=1)
    action: Literal["pause", "stop"]


@router.get("")
async def list_workers(include_offline: bool = False):
    return await get_task_repository().list_workers(include_offline)


@router.get("/{instance}")
async def get_worker(instance: str):
    return await checked(get_task_repository().get_worker(instance))


@router.patch("/{instance}")
async def set_admission(instance: str, request: AdmissionRequest):
    return await checked(
        get_task_repository().set_worker_accepting(instance, request.accepting_tasks)
    )


@router.post("/{instance}/task-action")
async def task_action(instance: str, request: AssignmentActionRequest):
    return await checked(
        get_task_repository().action(
            request.task_id,
            request.action,
            worker_assignment=(instance, request.shard_id, request.attempt),
        )
    )
