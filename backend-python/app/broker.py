import asyncio
from collections import deque
from typing import Any


class EventBroker:
    """In-memory event history and bounded async subscriber queues."""

    def __init__(self, history_limit: int = 1000, queue_limit: int = 250):
        self.history: deque[dict[str, Any]] = deque(maxlen=history_limit)
        self.subscribers: set[asyncio.Queue] = set()
        self.queue_limit = queue_limit
        self._lock = asyncio.Lock()

    async def publish(self, event: dict[str, Any]) -> None:
        self.history.append(event)

        async with self._lock:
            subscribers = list(self.subscribers)

        for queue in subscribers:
            if queue.full():
                try:
                    queue.get_nowait()
                    queue.task_done()
                except asyncio.QueueEmpty:
                    pass

            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                # A slow subscriber must never block telemetry ingestion.
                continue

    async def subscribe(self) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue(maxsize=self.queue_limit)

        async with self._lock:
            self.subscribers.add(queue)

        return queue

    async def unsubscribe(self, queue: asyncio.Queue) -> None:
        async with self._lock:
            self.subscribers.discard(queue)

    def recent(self, limit: int = 100) -> list[dict[str, Any]]:
        return list(self.history)[-limit:]

    def clear(self) -> None:
        self.history.clear()


broker = EventBroker()
