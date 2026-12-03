"""Event-driven offline incident escalation choreography."""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Callable
from datetime import datetime, timezone
from time import sleep
from typing import Literal, Protocol
from uuid import uuid4

from pydantic import BaseModel, Field


class EventEnvelope(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    correlation_id: str
    causation_id: str | None = None
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class ProbeMarkedOffline(EventEnvelope):
    event_type: Literal["ProbeMarkedOffline"] = "ProbeMarkedOffline"
    device_id: str


class IncidentOpened(EventEnvelope):
    event_type: Literal["IncidentOpened"] = "IncidentOpened"
    incident_id: str
    device_id: str


class EscalationNotified(EventEnvelope):
    event_type: Literal["EscalationNotified"] = "EscalationNotified"
    incident_id: str


class EscalationFailed(EventEnvelope):
    event_type: Literal["EscalationFailed"] = "EscalationFailed"
    incident_id: str
    reason: str


ChoreographyEvent = ProbeMarkedOffline | IncidentOpened | EscalationNotified | EscalationFailed
EventHandler = Callable[[ChoreographyEvent], None]


class EventBusInterface(Protocol):
    def subscribe(self, event_type: str, handler: EventHandler) -> None: ...

    def publish(self, event: ChoreographyEvent) -> bool: ...


class InProcessEventBus:
    def __init__(self) -> None:
        self._subscribers: dict[str, list[EventHandler]] = defaultdict(list)
        self._pending: deque[ChoreographyEvent] = deque()
        self._seen_event_ids: set[str] = set()
        self._dispatching = False
        self.emitted: list[ChoreographyEvent] = []

    def subscribe(self, event_type: str, handler: EventHandler) -> None:
        self._subscribers[event_type].append(handler)

    def publish(self, event: ChoreographyEvent) -> bool:
        if event.event_id in self._seen_event_ids:
            return False
        self._seen_event_ids.add(event.event_id)
        self.emitted.append(event)
        self._pending.append(event)
        if self._dispatching:
            return True
        self._dispatching = True
        try:
            while self._pending:
                current = self._pending.popleft()
                for handler in self._subscribers[current.event_type]:
                    handler(current)
        finally:
            self._dispatching = False
        return True


class IncidentService:
    def __init__(self, bus: EventBusInterface) -> None:
        self._bus = bus
        self.incidents: dict[str, dict[str, str | bool]] = {}
        bus.subscribe("ProbeMarkedOffline", self._open_incident)
        bus.subscribe("EscalationFailed", self._compensate_escalation)

    def _open_incident(self, event: ChoreographyEvent) -> None:
        if not isinstance(event, ProbeMarkedOffline):
            return
        incident_id = str(uuid4())
        self.incidents[incident_id] = {
            "device_id": event.device_id,
            "status": "OPEN",
            "auto_paging": True,
        }
        self._bus.publish(
            IncidentOpened(
                correlation_id=event.correlation_id,
                causation_id=event.event_id,
                incident_id=incident_id,
                device_id=event.device_id,
            )
        )

    def _compensate_escalation(self, event: ChoreographyEvent) -> None:
        if not isinstance(event, EscalationFailed):
            return
        incident = self.incidents.get(event.incident_id)
        if incident is not None:
            incident["status"] = "ESCALATION_UNDELIVERED"
            incident["auto_paging"] = False


class NotificationService:
    def __init__(
        self,
        bus: EventBusInterface,
        send_notification: Callable[[IncidentOpened], None],
        max_attempts: int = 3,
        retry_sleep: Callable[[float], None] = sleep,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least one")
        self._bus = bus
        self._send_notification = send_notification
        self._max_attempts = max_attempts
        self._retry_sleep = retry_sleep
        bus.subscribe("IncidentOpened", self._notify)

    def _notify(self, event: ChoreographyEvent) -> None:
        if not isinstance(event, IncidentOpened):
            return
        last_error: Exception | None = None
        for attempt in range(self._max_attempts):
            try:
                self._send_notification(event)
                last_error = None
                break
            except Exception as error:
                last_error = error
                if attempt + 1 < self._max_attempts:
                    self._retry_sleep(min(0.25 * (2**attempt), 2.0))
        if last_error is not None:
            self._bus.publish(
                EscalationFailed(
                    correlation_id=event.correlation_id,
                    causation_id=event.event_id,
                    incident_id=event.incident_id,
                    reason=str(last_error),
                )
            )
            return
        self._bus.publish(
            EscalationNotified(
                correlation_id=event.correlation_id,
                causation_id=event.event_id,
                incident_id=event.incident_id,
            )
        )