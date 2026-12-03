from sqlalchemy import select
from sqlalchemy.orm import Session

from app.db.models import DeviceRow
from app.sagas.models import (
    AlertRule,
    OutboxEvent,
    ProbeSlotReservation,
    SagaDeadLetter,
    SagaExecution,
    SagaStepLog,
)
from app.sagas.orchestrator import TargetOnboardingSaga
from app.sagas.steps import DEFAULT_STEPS, SagaStepError


class FailingAlertStep:
    name = "enable_alert_rule"
    compensation_name = "disable_alert_rule"
    event_type = "AlertRuleEnabled"

    def execute(self, session: Session, payload: dict) -> dict:
        raise SagaStepError("injected alert configuration failure")

    def compensate(self, session: Session, payload: dict) -> dict:
        return {"no_op": True}


class FlakyReleaseStep:
    name = "assign_probe_slot"
    compensation_name = "release_probe_slot"
    event_type = "ProbeSlotAssigned"

    def __init__(self, failures: int) -> None:
        self.failures = failures
        self.calls = 0

    def execute(self, session: Session, payload: dict) -> dict:
        return DEFAULT_STEPS[1].execute(session, payload)

    def compensate(self, session: Session, payload: dict) -> dict:
        self.calls += 1
        if self.calls <= self.failures:
            raise SagaStepError("simulated database deadlock")
        return DEFAULT_STEPS[1].compensate(session, payload)


def test_happy_path_completes_and_commits_each_step(db_session, device_payload) -> None:
    execution = TargetOnboardingSaga(db_session, sleep=lambda _: None).start(
        device_payload, correlation_id="correlation-happy"
    )

    assert execution.status == "COMPLETED"
    assert db_session.get(DeviceRow, device_payload["device_id"]).status == "active"
    assert db_session.scalar(
        select(ProbeSlotReservation).where(
            ProbeSlotReservation.device_id == device_payload["device_id"]
        )
    ) is not None
    rule = db_session.scalar(
        select(AlertRule).where(AlertRule.device_id == device_payload["device_id"])
    )
    assert rule is not None and rule.enabled
    assert db_session.scalar(
        select(OutboxEvent).where(OutboxEvent.event_type == "ProbeSlotAssigned")
    ) is not None


def test_step_three_failure_compensates_completed_steps_lifo(db_session, device_payload) -> None:
    steps = (*DEFAULT_STEPS[:2], FailingAlertStep())
    execution = TargetOnboardingSaga(db_session, steps=steps, sleep=lambda _: None).start(
        device_payload
    )

    assert execution.status == "ROLLED_BACK"
    node = db_session.get(DeviceRow, device_payload["device_id"])
    assert node is not None and node.status == "deprovisioned"
    assert db_session.scalar(
        select(ProbeSlotReservation).where(
            ProbeSlotReservation.device_id == device_payload["device_id"]
        )
    ) is None
    compensation_names = db_session.scalars(
        select(SagaStepLog.step_name)
        .where(
            SagaStepLog.saga_id == execution.saga_id,
            SagaStepLog.direction == "COMPENSATE",
        )
        .order_by(SagaStepLog.id)
    ).all()
    assert compensation_names == ["release_probe_slot", "deactivate_node"]


def test_transient_compensation_failure_succeeds_on_third_attempt(
    db_session, device_payload
) -> None:
    release = FlakyReleaseStep(failures=2)
    steps = (DEFAULT_STEPS[0], release, FailingAlertStep())
    execution = TargetOnboardingSaga(db_session, steps=steps, sleep=lambda _: None).start(
        device_payload
    )

    assert execution.status == "ROLLED_BACK"
    assert release.calls == 3


def test_dead_letter_recovery_resumes_failed_compensation(db_session, device_payload) -> None:
    release = FlakyReleaseStep(failures=3)
    steps = (DEFAULT_STEPS[0], release, FailingAlertStep())
    saga = TargetOnboardingSaga(db_session, steps=steps, sleep=lambda _: None)
    execution = saga.start(device_payload)

    assert execution.status == "COMPENSATION_FAILED"
    dead_letter = db_session.scalar(
        select(SagaDeadLetter).where(SagaDeadLetter.saga_id == execution.saga_id)
    )
    assert dead_letter is not None
    assert dead_letter.failed_step_index == 1
    assert dead_letter.step_name == "release_probe_slot"
    assert "deadlock" in dead_letter.exception_trace
    intervention = db_session.scalar(
        select(OutboxEvent).where(OutboxEvent.event_type == "SagaInterventionRequired")
    )
    assert intervention is not None and intervention.priority == "HIGH"

    recovered = saga.resume_failed_compensation(execution.saga_id)
    assert recovered.status == "ROLLED_BACK"
    assert release.calls == 4
    assert dead_letter.resolved_at is not None