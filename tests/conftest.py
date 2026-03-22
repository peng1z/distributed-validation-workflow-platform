from __future__ import annotations

from pathlib import Path
import sys

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "shared"))
sys.path.insert(0, str(ROOT / "services" / "api"))

from app import create_app  # noqa: E402
from workflow_platform.broker import InMemoryBroker  # noqa: E402
from workflow_platform.config import Settings  # noqa: E402
from workflow_platform.db import Base  # noqa: E402
from workflow_platform.service_context import AppContext  # noqa: E402


@pytest.fixture
async def test_harness(tmp_path):
    db_path = tmp_path / "workflow-test.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    settings = Settings(
        database_url=f"sqlite+aiosqlite:///{db_path}",
        redis_url="redis://unused:6379/0",
        default_worker_concurrency=1,
        admin_api_key="admin-test-key",
        operator_api_keys={"operator-demo": "operator-test-key", "other-operator": "other-test-key"},
        worker_api_keys={"worker-general-1": "worker-test-key"},
        registered_workers={
            "worker-general-1": {
                "hostname": "worker-general-1",
                "capabilities": {"os": "linux", "runtime": "python3.11", "gpu": False},
                "concurrency_limit": 1,
            }
        },
    )
    broker = InMemoryBroker()
    app = create_app(settings=settings, engine=engine, session_factory=session_factory, broker=broker)
    app.state.context = AppContext(session_factory=session_factory, broker=broker, settings=settings)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver") as client:
        yield {
            "client": client,
            "broker": broker,
            "session_factory": session_factory,
            "settings": settings,
            "operator_headers": {"Authorization": "Bearer operator-test-key"},
            "other_operator_headers": {"Authorization": "Bearer other-test-key"},
            "admin_headers": {"Authorization": "Bearer admin-test-key"},
            "worker_headers": {"Authorization": "Bearer worker-test-key"},
        }

    await broker.close()
    await engine.dispose()
