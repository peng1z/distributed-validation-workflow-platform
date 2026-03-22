from __future__ import annotations

import asyncio
from collections import defaultdict, deque
from typing import Protocol

from redis import asyncio as redis_asyncio


class Broker(Protocol):
    async def notify_submission(self, run_id: str) -> None: ...

    async def enqueue_assignment(self, worker_id: str, run_id: str) -> None: ...

    async def dequeue_assignment(self, worker_id: str, timeout_sec: int = 1) -> str | None: ...

    async def close(self) -> None: ...


class RedisBroker:
    def __init__(self, url: str) -> None:
        self.client = redis_asyncio.from_url(url, decode_responses=True)

    async def notify_submission(self, run_id: str) -> None:
        await self.client.lpush("queue:submitted_runs", run_id)

    async def enqueue_assignment(self, worker_id: str, run_id: str) -> None:
        await self.client.rpush(f"queue:worker:{worker_id}", run_id)

    async def dequeue_assignment(self, worker_id: str, timeout_sec: int = 1) -> str | None:
        result = await self.client.blpop([f"queue:worker:{worker_id}"], timeout=timeout_sec)
        if result is None:
            return None
        _, run_id = result
        return run_id

    async def close(self) -> None:
        await self.client.close()


class InMemoryBroker:
    def __init__(self) -> None:
        self._worker_queues: dict[str, deque[str]] = defaultdict(deque)
        self._submission_events: list[str] = []
        self._event = asyncio.Event()

    async def notify_submission(self, run_id: str) -> None:
        self._submission_events.append(run_id)
        self._event.set()

    async def enqueue_assignment(self, worker_id: str, run_id: str) -> None:
        self._worker_queues[worker_id].append(run_id)
        self._event.set()

    async def dequeue_assignment(self, worker_id: str, timeout_sec: int = 1) -> str | None:
        async def _wait() -> None:
            while not self._worker_queues[worker_id]:
                self._event.clear()
                await self._event.wait()

        try:
            await asyncio.wait_for(_wait(), timeout=timeout_sec)
        except TimeoutError:
            return None
        return self._worker_queues[worker_id].popleft()

    async def close(self) -> None:
        return None

