from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from workflow_platform.broker import Broker
from workflow_platform.config import Settings


@dataclass
class AppContext:
    session_factory: async_sessionmaker[AsyncSession]
    broker: Broker
    settings: Settings
