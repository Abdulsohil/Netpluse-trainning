"""At-least-once outbox delivery with bounded exponential retry."""

from __future__ import annotations

import random
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.sagas.models import OutboxEvent, utc_now


OutboxPublisher = Callable[[str, str, dict], None]


@dataclass(frozen=True)
class DispatchResult:
    published: int = 0
    retried: int = 0
    dead_lettered: int = 0


class OutboxDispatcher:
    def __init__(
        self,
        session: Session,
        max_attempts: int = 5,
        base_delay_seconds: float = 1.0,
        max_delay_seconds: float = 60.0,
        random_value: Callable[[], float] = random.random,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least one")
        self._session = session
        self._max_attempts = max_attempts
        self._base_delay_seconds = base_delay_seconds
        self._max_delay_seconds = max_delay_seconds
        self._random_value = random_value

    def dispatch_pending(
        self,
        publish: OutboxPublisher,
        limit: int = 100,
        now: datetime | None = None,
    ) -> DispatchResult:
        current_time = now or utc_now()
        events = self._session.scalars(
            select(OutboxEvent)
            .where(OutboxEvent.status == "PENDING", OutboxEvent.available_at <= current_time)
            .order_by(OutboxEvent.created_at, OutboxEvent.event_id)
            .limit(limit)
        ).all()
        published = retried = dead_lettered = 0
        for event in events:
            try:
                publish(event.event_id, event.event_type, event.payload_json)
            except Exception as error:
                event.attempts += 1
                event.last_error = str(error)
                if event.attempts >= self._max_attempts:
                    event.status = "DEAD"
                    dead_lettered += 1
                else:
                    delay = min(
                        self._base_delay_seconds * (2 ** (event.attempts - 1)),
                        self._max_delay_seconds,
                    ) * (0.5 + self._random_value())
                    event.available_at = current_time + timedelta(seconds=delay)
                    retried += 1
            else:
                event.status = "PUBLISHED"
                event.published_at = current_time
                published += 1
            self._session.commit()
        return DispatchResult(published, retried, dead_lettered)