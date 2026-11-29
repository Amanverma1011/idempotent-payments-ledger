import re
from typing import Annotated

from fastapi import Depends, Header, HTTPException, Request
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine

from app.config import Settings

_CLIENT_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")
_KEY_RE = re.compile(r"^[A-Za-z0-9_.:-]{8,255}$")


def get_engine(request: Request) -> AsyncEngine:
    engine: AsyncEngine = request.app.state.engine
    return engine


def get_redis(request: Request) -> Redis:
    redis: Redis = request.app.state.redis
    return redis


def get_app_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


def client_id(x_client_id: Annotated[str, Header()] = "anonymous") -> str:
    """In production this comes from the authenticated API key / mTLS identity, not a header."""
    if not _CLIENT_RE.match(x_client_id):
        raise HTTPException(status_code=400, detail="invalid X-Client-Id")
    return x_client_id


def idempotency_key(idempotency_key: Annotated[str | None, Header()] = None) -> str:
    if idempotency_key is None:
        raise HTTPException(
            status_code=400, detail="Idempotency-Key header is required for money movement"
        )
    if not _KEY_RE.match(idempotency_key):
        raise HTTPException(
            status_code=400, detail="Idempotency-Key must be 8-255 chars of [A-Za-z0-9_.:-]"
        )
    return idempotency_key


EngineDep = Annotated[AsyncEngine, Depends(get_engine)]
RedisDep = Annotated[Redis, Depends(get_redis)]
SettingsDep = Annotated[Settings, Depends(get_app_settings)]
ClientDep = Annotated[str, Depends(client_id)]
IdemKeyDep = Annotated[str, Depends(idempotency_key)]
