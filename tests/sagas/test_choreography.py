from app.sagas.choreography import (
    EscalationFailed,
    InProcessEventBus,
    IncidentService,
    NotificationService,
    ProbeMarkedOffline,
)


def test_notification_failure_compensates_and_propagates_trace_ids() -> None:
    bus = InProcessEventBus()
    incidents = IncidentService(bus)
    calls = 0

    def fail_notification(event) -> None:
        nonlocal calls
        calls += 1
        raise RuntimeError("webhook unavailable")

    NotificationService(bus, fail_notification, retry_sleep=lambda _: None)
    offline = ProbeMarkedOffline(correlation_id="correlation-42", device_id="RTR-42")
    bus.publish(offline)

    opened = next(event for event in bus.emitted if event.event_type == "IncidentOpened")
    failed = next(event for event in bus.emitted if event.event_type == "EscalationFailed")
    incident = incidents.incidents[opened.incident_id]
    assert calls == 3
    assert {event.correlation_id for event in bus.emitted} == {offline.correlation_id}
    assert opened.causation_id == offline.event_id
    assert failed.causation_id == opened.event_id
    assert incident["status"] == "ESCALATION_UNDELIVERED"
    assert incident["auto_paging"] is False

    event_count = len(bus.emitted)
    assert bus.publish(failed) is False
    assert len(bus.emitted) == event_count


def test_notification_retry_success_emits_terminal_event() -> None:
    bus = InProcessEventBus()
    IncidentService(bus)
    calls = 0

    def succeed_after_two_failures(event) -> None:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise RuntimeError("temporary gateway issue")

    NotificationService(bus, succeed_after_two_failures, retry_sleep=lambda _: None)
    bus.publish(ProbeMarkedOffline(correlation_id="correlation-ok", device_id="RTR-OK"))

    assert calls == 3
    assert any(event.event_type == "EscalationNotified" for event in bus.emitted)
    assert not any(event.event_type == "EscalationFailed" for event in bus.emitted)


def test_event_bus_ignores_duplicate_event_id() -> None:
    bus = InProcessEventBus()
    offline = ProbeMarkedOffline(correlation_id="correlation-dup", device_id="RTR-DUP")

    assert bus.publish(offline) is True
    assert bus.publish(offline) is False
    assert bus.emitted == [offline]


def test_escalation_failed_schema_can_be_redelivered_safely() -> None:
    event = EscalationFailed(
        correlation_id="correlation-schema",
        incident_id="incident-1",
        reason="delivery exhausted",
    )
    assert event.event_type == "EscalationFailed"