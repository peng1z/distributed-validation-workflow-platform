from __future__ import annotations

from collections.abc import AsyncGenerator

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase

from workflow_platform.config import Settings, get_settings


class Base(DeclarativeBase):
    pass


def build_engine_and_session_factory(
    settings: Settings | None = None,
) -> tuple:
    config = settings or get_settings()
    engine = create_async_engine(config.database_url, future=True, echo=False)
    session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    return engine, session_factory


async def get_db_session(session_factory: async_sessionmaker[AsyncSession]) -> AsyncGenerator[AsyncSession, None]:
    async with session_factory() as session:
        yield session
