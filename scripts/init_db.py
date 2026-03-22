from __future__ import annotations

import asyncio

from workflow_platform.bootstrap import build_engine
from workflow_platform.db import Base


async def main() -> None:
    engine = build_engine()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())

