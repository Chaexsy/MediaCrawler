"""Worker inspection and fenced controls using the shared queue transaction."""

from typing import Literal
import json

from fastapi import APIRouter
from pydantic import BaseModel, Field

from api.routers.tasks import checked
from api.services.task_store import get_task_repository

router = APIRouter(prefix="/workers", tags=["workers"])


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
