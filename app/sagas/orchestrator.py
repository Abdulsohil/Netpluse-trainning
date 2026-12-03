"""Synchronous target-onboarding saga with durable compensation recovery."""

from __future__ import annotations

import logging
import random
import time
import traceback
from collections.abc import Callable, Sequence
from datetime import datetime
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import DeviceCreate
from app.sagas.models import (
    OutboxEvent,
    SagaDeadLetter,
    SagaExecution,
    SagaIdempotency,
    SagaStepLog,
    utc_now,
)
from app.sagas.steps import DEFAULT_STEPS, SagaStep

logger = logging.getLogger(__name__)


class TargetOnboardingSaga:
    def __init__(
        self,
        session: Session,
        steps: Sequence[SagaStep] = DEFAULT_STEPS,
        max_compensation_attempts: int = 3,
        sleep: Callable[[float], None] = time.sleep,
        random_value: Callable[[], float] = random.random,
    ) -> None:
        if max_compensation_attempts < 1:
            raise ValueError("max_compensation_attempts must be at least one")
        self._session = session
        self._steps = tuple(steps)
        self._max_compensation_attempts = max_compensation_attempts
        self._sleep = sleep
        self._random_value = random_value

    def start(self, payload: dict, correlation_id: str | None = None) -> SagaExecution:
        normalized_payload = DeviceCreate.model_validate(payload).model_dump(mode="json")
        saga_id = str(uuid4())
        normalized_payload["saga_id"] = saga_id
        execution = SagaExecution(
            saga_id=saga_id,
            correlation_id=correlation_id or str(uuid4()),
            workflow_type="TargetOnboardingSaga",
            status="PENDING",
            current_step_index=0,
            payload_json=normalized_payload,
        )
        self._session.add(execution)
        self._session.commit()
        execution.status = "RUNNING"
        self._session.commit()

        for index, step in enumerate(self._steps):
            try:
                self._run_step(execution.saga_id, step, index, "FORWARD")
            except Exception as error:
                self._session.rollback()
                self._record_failure(execution.saga_id, step, index, "FORWARD", error)
                return self._compensate(execution.saga_id, through_index=index - 1)

        execution = self._session.get(SagaExecution, saga_id)
        execution.status = "COMPLETED"
        execution.current_step_index = len(self._steps)
        self._session.commit()
        logger.info(
            "Saga completed",
            extra={"correlation_id": execution.correlation_id, "saga_id": saga_id},
        )
        return execution

    def resume_failed_compensation(self, saga_id: str) -> SagaExecution:
        execution = self._session.get(SagaExecution, saga_id)
        if execution is None:
            raise ValueError(f"Saga {saga_id} does not exist")
        if execution.status != "COMPENSATION_FAILED":
            raise ValueError(f"Saga {saga_id} is not awaiting compensation recovery")
        dead_letter = self._session.scalar(
            select(SagaDeadLetter)
            .where(SagaDeadLetter.saga_id == saga_id, SagaDeadLetter.resolved_at.is_(None))
            .order_by(SagaDeadLetter.id.desc())
        )
        if dead_letter is None:
            raise ValueError(f"Saga {saga_id} has no unresolved dead letter")
        return self._compensate(
            saga_id,
            through_index=dead_letter.failed_step_index,
            dead_letter=dead_letter,
        )

    def _run_step(self, saga_id: str, step: SagaStep, index: int, direction: str) -> dict:
        idempotency_key = f"{saga_id}:{step.name}:{direction}"
        existing = self._session.get(SagaIdempotency, idempotency_key)
        if existing is not None and existing.status in {"SUCCEEDED", "NO_OP_COMPENSATED"}:
            self._session.commit()
            return existing.result_json

        execution = self._session.get(SagaExecution, saga_id)
        action_name = step.name if direction == "FORWARD" else step.compensation_name
        started_at = utc_now()
        try:
            result = (
                step.execute(self._session, execution.payload_json)
                if direction == "FORWARD"
                else step.compensate(self._session, execution.payload_json)
            )
            status = (
                "NO_OP_COMPENSATED"
                if direction == "COMPENSATE" and result.get("no_op")
                else "SUCCEEDED"
            )
            self._session.add(
                SagaIdempotency(
                    idempotency_key=idempotency_key,
                    status=status,
                    result_json=result,
                )
            )
            self._session.add(
                SagaStepLog(
                    saga_id=saga_id,
                    step_index=index,
                    step_name=action_name,
                    direction=direction,
                    status=status,
                    started_at=started_at,
                    finished_at=utc_now(),
                )
            )
            event_type = step.event_type if direction == "FORWARD" else f"{step.event_type}Compensated"
            self._session.add(
                OutboxEvent(
                    event_id=str(uuid4()),
                    idempotency_key=idempotency_key,
                    event_type=event_type,
                    aggregate_id=saga_id,
                    payload_json={
                        "saga_id": saga_id,
                        "correlation_id": execution.correlation_id,
                        "step_name": step.name,
                        "action_name": action_name,
                        "direction": direction,
                        "result": result,
                    },
                )
            )
            execution.current_step_index = index
            self._session.commit()
            logger.info(
                "Saga step committed",
                extra={
                    "correlation_id": execution.correlation_id,
                    "saga_id": saga_id,
                    "step_name": action_name,
                    "direction": direction,
                },
            )
            return result
        except IntegrityError:
            self._session.rollback()
            cached = self._session.get(SagaIdempotency, idempotency_key)
            if cached is not None and cached.status in {"SUCCEEDED", "NO_OP_COMPENSATED"}:
                return cached.result_json
            raise
        except Exception:
            self._session.rollback()
            raise

    def _record_failure(
        self,
        saga_id: str,
        step: SagaStep,
        index: int,
        direction: str,
        error: Exception,
    ) -> None:
        execution = self._session.get(SagaExecution, saga_id)
        action_name = step.name if direction == "FORWARD" else step.compensation_name
        self._session.add(
            SagaStepLog(
                saga_id=saga_id,
                step_index=index,
                step_name=action_name,
                direction=direction,
                status="FAILED",
                started_at=utc_now(),
                finished_at=utc_now(),
                error_reason=str(error),
            )
        )
        execution.error_reason = str(error)
        execution.status = "COMPENSATING"
        execution.current_step_index = index
        self._session.commit()
        logger.exception(
            "Saga action failed",
            exc_info=error,
            extra={"correlation_id": execution.correlation_id, "saga_id": saga_id, "step_name": action_name},
        )

    def _compensate(
        self,
        saga_id: str,
        through_index: int,
        dead_letter: SagaDeadLetter | None = None,
    ) -> SagaExecution:
        execution = self._session.get(SagaExecution, saga_id)
        execution.status = "COMPENSATING"
        self._session.commit()
        forward_steps = self._session.scalars(
            select(SagaStepLog)
            .where(
                SagaStepLog.saga_id == saga_id,
                SagaStepLog.direction == "FORWARD",
                SagaStepLog.status == "SUCCEEDED",
                SagaStepLog.step_index <= through_index,
            )
            .order_by(SagaStepLog.step_index.desc())
        ).all()
        compensated = set(
            self._session.scalars(
                select(SagaStepLog.step_index).where(
                    SagaStepLog.saga_id == saga_id,
                    SagaStepLog.direction == "COMPENSATE",
                    SagaStepLog.status.in_(["SUCCEEDED", "NO_OP_COMPENSATED"]),
                )
            ).all()
        )

        for forward in forward_steps:
            if forward.step_index in compensated:
                continue
            step = self._steps[forward.step_index]
            succeeded = False
            last_error: Exception | None = None
            for attempt in range(self._max_compensation_attempts):
                try:
                    self._run_step(saga_id, step, forward.step_index, "COMPENSATE")
                    succeeded = True
                    break
                except Exception as error:
                    self._session.rollback()
                    last_error = error
                    self._record_failure(saga_id, step, forward.step_index, "COMPENSATE", error)
                    if attempt + 1 < self._max_compensation_attempts:
                        delay = min(0.25 * (2**attempt), 2.0) * (0.5 + self._random_value())
                        self._sleep(delay)
            if not succeeded:
                execution = self._mark_compensation_failed(
                    saga_id, step, forward.step_index, last_error
                )
                return execution

        execution = self._session.get(SagaExecution, saga_id)
        execution.status = "ROLLED_BACK"
        if dead_letter is not None:
            dead_letter.resolved_at = utc_now()
        self._session.commit()
        logger.info(
            "Saga rolled back",
            extra={"correlation_id": execution.correlation_id, "saga_id": saga_id},
        )
        return execution

    def _mark_compensation_failed(
        self,
        saga_id: str,
        step: SagaStep,
        index: int,
        error: Exception | None,
    ) -> SagaExecution:
        execution = self._session.get(SagaExecution, saga_id)
        error = error or RuntimeError("Compensation failed without an exception")
        execution.status = "COMPENSATION_FAILED"
        execution.error_reason = str(error)
        self._session.add(
            SagaDeadLetter(
                saga_id=saga_id,
                failed_step_index=index,
                step_name=step.compensation_name,
                exception_trace="".join(
                    traceback.format_exception(type(error), error, error.__traceback__)
                ),
                payload_json=execution.payload_json,
            )
        )
        self._session.add(
            OutboxEvent(
                event_id=str(uuid4()),
                idempotency_key=f"{saga_id}:intervention:{index}:{uuid4()}",
                event_type="SagaInterventionRequired",
                aggregate_id=saga_id,
                priority="HIGH",
                payload_json={
                    "saga_id": saga_id,
                    "correlation_id": execution.correlation_id,
                    "failed_step_index": index,
                    "step_name": step.compensation_name,
                },
                status="PENDING",
            )
        )
        self._session.commit()
        return execution