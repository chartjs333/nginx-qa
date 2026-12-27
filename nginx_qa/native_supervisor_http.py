"""Authenticated, Server Edition-only control surface for the native supervisor."""
import hmac
import os
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, ConfigDict, Field

from nginx_qa.native_supervisor import SupervisorRejected, SupervisorUnavailable, request

router = APIRouter(prefix="/api/v1/managed-supervisor", tags=["native managed supervisor"])


def authorize(authorization: Annotated[str | None, Header()] = None):
    token = os.environ.get("NGINX_QA_SUPERVISOR_TOKEN", "")
    if len(token) < 32:
        # Existing deployments can use the Docker-operator CLI without enabling HTTP.
        raise HTTPException(503, "native supervisor HTTP control is not configured")
    if not hmac.compare_digest((authorization or "").encode(), ("Bearer " + token).encode()):
        raise HTTPException(401, "supervisor administrator token required", headers={"WWW-Authenticate": "Bearer"})


Identifier = Annotated[str, Field(min_length=1, max_length=96, pattern=r"^[A-Za-z0-9_-]+$")]


class Start(BaseModel):
    model_config = ConfigDict(extra="forbid")
    job: Identifier
    generation: Identifier
    previous: Identifier


class Stop(BaseModel):
    model_config = ConfigDict(extra="forbid")
    generation: Identifier


def invoke(operation, **kwargs):
    try:
        return request(operation, **kwargs)
    except SupervisorRejected as exc:
        raise HTTPException(404 if exc.code == "unknown_job" else 409, exc.code) from exc
    except SupervisorUnavailable as exc:
        raise HTTPException(503, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc


@router.get("/status", dependencies=[Depends(authorize)])
def status():
    return invoke("status")


@router.post("/start", status_code=202, dependencies=[Depends(authorize)])
def start(body: Start):
    return invoke("start", **body.model_dump())


@router.post("/stop", status_code=202, dependencies=[Depends(authorize)])
def stop(body: Stop):
    return invoke("stop", **body.model_dump())
