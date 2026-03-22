from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from workflow_platform.broker import Broker, RedisBroker
from workflow_platform.config import Settings, get_settings


def build_engine(settings: Settings | None = None) -> AsyncEngine:
    config = settings or get_settings()
    return create_async_engine(config.database_url, future=True, echo=False)


def build_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


def build_broker(settings: Settings | None = None) -> Broker:
    config = settings or get_settings()
    return RedisBroker(config.redis_url)

