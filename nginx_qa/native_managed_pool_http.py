"""Server Edition managed execution API (separate namespace-aware contract)."""
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field

from nginx_qa.native_managed_pool import ManagedAttempt, NativeManagedProcessAdapter
from nginx_qa.native_supervisor import SupervisorRejected, SupervisorUnavailable
from nginx_qa.native_supervisor_http import Identifier, authorize

router = APIRouter(prefix="/api/v1/managed-supervisor/pool", tags=["native managed pool"],
                   dependencies=[Depends(authorize)])


class Prepare(BaseModel):
    model_config = ConfigDict(extra="forbid")
    generation: Identifier
    project: Identifier
    sprint: Identifier
    assignment: Identifier
    process: Identifier
    job: Identifier
    cpu_percent: Annotated[int, Field(strict=True, ge=1, le=6400)]
    memory_bytes: Annotated[int, Field(strict=True, ge=16777216, le=1099511627776)]
    process_count: Annotated[int, Field(strict=True, ge=4, le=65536)]
    wall_time_seconds: Annotated[int, Field(strict=True, ge=1, le=86400)]
    max_attempts: Annotated[int, Field(strict=True, ge=1, le=10)]
    port: Annotated[int, Field(strict=True, ge=1024, le=65535)]
    health_path: Annotated[str, Field(min_length=1, max_length=128)]
    startup_seconds: Annotated[int, Field(strict=True, ge=1, le=300)] = 15
    backoff_seconds: Annotated[int, Field(strict=True, ge=0, le=3600)] = 5
    # V3 artifacts are admitted only by the cutover controller, not arbitrary
    # HTTP requests. Nullable fields preserve compatibility with asdict().
    artifact: None = None
    git_head: None = None
    git_branch: None = None
    git_cwd: None = None


class Run(BaseModel):
    model_config = ConfigDict(extra="forbid")
    generation: Identifier


def call(operation, *args):
    try:
        return getattr(NativeManagedProcessAdapter(), operation)(*args)
    except SupervisorRejected as exc:
        code = 404 if exc.code == "unknown_run" else 409
        if exc.code == "no_capacity":
            code = 429
        if exc.code == "invalid_command":
            code = 422
        raise HTTPException(code, exc.code) from exc
    except SupervisorUnavailable as exc:
        raise HTTPException(503, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc


@router.get("/status")
def pool_status():
    return call("pool_status")


@router.post("/prepare", status_code=202)
def prepare(body: Prepare):
    return call("prepare", ManagedAttempt(**body.model_dump()))


@router.post("/launch", status_code=202)
def launch(body: Run):
    return call("launch_prepared", body.generation)


@router.post("/stop", status_code=202)
def stop(body: Run):
    return call("stop", body.generation)


@router.get("/runs/{generation}")
def run_status(generation: Identifier):
    return call("reconcile", generation)


@router.get("/runs/{generation}/checkpoints")
def checkpoints(generation: Identifier):
    return call("checkpoints", generation)
