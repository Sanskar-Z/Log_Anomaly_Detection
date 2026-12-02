from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field
from typing import Any, Iterable

LEVEL_RANKS: dict[str, int] = {
    "DEBUG": 10,
    "INFO": 20,
    "WARN": 30,
    "WARNING": 30,
    "ERROR": 40,
    "CRITICAL": 40,
    "FATAL": 40,
}


def level_to_rank(level: str | None) -> int:
    if not level:
        return 0
    return LEVEL_RANKS.get(level.strip().upper(), 0)


@dataclass
class Subscriber:
    """Per-client SSE subscription backed by a bounded asyncio.Queue."""

    client_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    queue: asyncio.Queue[dict[str, Any]] = field(
        default_factory=lambda: asyncio.Queue(maxsize=1000)
    )
    dropped: int = 0
    min_level_rank: int = 0
    only_anomalies: bool = False

    def matches(self, entry: dict[str, Any]) -> bool:
        if self.only_anomalies and entry.get("prediction") != "Anomaly":
            return False
        if self.min_level_rank > 0:
            entry_rank = level_to_rank(entry.get("log_level"))
            if entry_rank < self.min_level_rank:
                return False
        return True

    def push_drop_oldest(self, event: dict[str, Any]) -> bool:
        """Enqueue an event, dropping the oldest queued event if full."""
        if self.queue.full():
            try:
                self.queue.get_nowait()
                self.dropped += 1
            except asyncio.QueueEmpty:
                pass
        try:
            self.queue.put_nowait(event)
            return True
        except asyncio.QueueFull:
            self.dropped += 1
            return False


class StreamBroker:
    """In-memory pub/sub broker managing bounded per-client SSE queues."""

    def __init__(self, max_queue_size: int = 1000) -> None:
        self.max_queue_size = max(1, max_queue_size)
        self._subscribers: dict[str, Subscriber] = {}
        self._total_dropped: int = 0

    @property
    def connected_clients(self) -> int:
        return len(self._subscribers)

    @property
    def total_dropped(self) -> int:
        return self._total_dropped

    def subscribe(
        self,
        *,
        min_level: str | None = None,
        only_anomalies: bool = False,
        last_event_id: int | None = None,
        replay_entries: Iterable[dict[str, Any]] = (),
    ) -> Subscriber:
        sub = Subscriber(
            queue=asyncio.Queue(maxsize=self.max_queue_size),
            min_level_rank=level_to_rank(min_level),
            only_anomalies=only_anomalies,
        )
        if last_event_id is not None:
            matching = [
                entry
                for entry in replay_entries
                if int(entry.get("seq", 0)) > last_event_id and sub.matches(entry)
            ]
            if len(matching) > self.max_queue_size:
                overflow = len(matching) - self.max_queue_size
                sub.dropped += overflow
                self._total_dropped += overflow
                matching = matching[-self.max_queue_size :]
            for entry in matching:
                sub.push_drop_oldest(
                    {"event": "log", "id": int(entry["seq"]), "data": entry}
                )
        self._subscribers[sub.client_id] = sub
        return sub

    def unsubscribe(self, subscriber: Subscriber | str) -> None:
        client_id = subscriber.client_id if isinstance(subscriber, Subscriber) else subscriber
        self._subscribers.pop(client_id, None)

    def publish_log(self, entry: dict[str, Any]) -> None:
        if not self._subscribers:
            return
        event = {"event": "log", "id": int(entry.get("seq", 0)), "data": entry}
        for sub in list(self._subscribers.values()):
            if not sub.matches(entry):
                continue
            before_dropped = sub.dropped
            sub.push_drop_oldest(event)
            if sub.dropped > before_dropped:
                self._total_dropped += sub.dropped - before_dropped
