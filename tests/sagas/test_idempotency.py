from datetime import timedelta

from sqlalchemy import func, select

from app.sagas.models import OutboxEvent, ProbeSlotReservation, SagaExecution, SagaIdempotency
from app.sagas.orchestrator import TargetOnboardingSaga
from app.sagas.outbox import OutboxDispatcher
from app.sagas.steps import DEFAULT_STEPS
from app.sagas.models import utc_now


def test_duplicate_step_delivery_allocates_one_slot_and_event(
    db_session, device_payload
) -> None:
    saga = TargetOnboardingSaga(db_session, sleep=lambda _: None)
    execution = saga.start(device_payload)
    first = saga._run_step(execution.saga_id, DEFAULT_STEPS[1], 1, "FORWARD")
    second = saga._run_step(execution.saga_id, DEFAULT_STEPS[1], 1, "FORWARD")

    assert first == second
    assert db_session.scalar(select(func.count()).select_from(ProbeSlotReservation)) == 1
    assert db_session.scalar(
        select(func.count())
        .select_from(OutboxEvent)
        .where(OutboxEvent.event_type == "ProbeSlotAssigned")
    ) == 1
    assert db_session.get(
        SagaIdempotency, f"{execution.saga_id}:assign_probe_slot:FORWARD"
    ).status == "SUCCEEDED"


def test_unexecuted_step_compensation_records_no_op(db_session) -> None:
    saga_id = "saga-no-op"
    execution = SagaExecution(
        saga_id=saga_id,
        correlation_id="correlation-no-op",
        workflow_type="TargetOnboardingSaga",
        status="RUNNING",
        current_step_index=0,
        payload_json={
            "saga_id": saga_id,
            "device_id": "RTR-UNALLOCATED",
            "name": "router",
            "device_type": "router",
            "ip_address": "10.20.0.2",
            "status": "online",
            "location": None,
        },
    )
    db_session.add(execution)
    db_session.commit()
    saga = TargetOnboardingSaga(db_session, sleep=lambda _: None)

    result = saga._run_step(saga_id, DEFAULT_STEPS[1], 1, "COMPENSATE")

    assert result["no_op"] is True
    assert db_session.get(
        SagaIdempotency, f"{saga_id}:assign_probe_slot:COMPENSATE"
    ).status == "NO_OP_COMPENSATED"


def test_outbox_retries_delivery_with_same_event_id(db_session) -> None:
    event = OutboxEvent(
        event_id="event-retry",
        idempotency_key="outbox-retry-key",
        event_type="ProbeSlotAssigned",
        aggregate_id="saga-retry",
        payload_json={"device_id": "RTR-RETRY"},
    )
    db_session.add(event)
    db_session.commit()
    calls: list[str] = []

    def publish(event_id: str, event_type: str, payload: dict) -> None:
        calls.append(event_id)
        if len(calls) == 1:
            raise RuntimeError("broker unavailable")

    dispatcher = OutboxDispatcher(db_session, random_value=lambda: 0.0)
    first_time = utc_now() + timedelta(seconds=1)
    first = dispatcher.dispatch_pending(publish, now=first_time)
    assert first.retried == 1
    assert event.status == "PENDING" and event.attempts == 1

    second = dispatcher.dispatch_pending(publish, now=first_time + timedelta(seconds=2))
    assert second.published == 1
    assert calls == ["event-retry", "event-retry"]
    assert event.status == "PUBLISHED"