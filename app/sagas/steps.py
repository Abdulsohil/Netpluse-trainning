"""Forward and compensating actions for target onboarding."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.db.models import DeviceRow
from app.sagas.models import AlertRule, ProbeSlotReservation


class SagaStepError(Exception):
    """Raised when a saga action cannot safely complete."""


class SagaStep(Protocol):
    name: str
    compensation_name: str
    event_type: str

    def execute(self, session: Session, payload: dict) -> dict: ...

    def compensate(self, session: Session, payload: dict) -> dict: ...


@dataclass(frozen=True)
class RegisterNode:
    name: str = "register_node"
    compensation_name: str = "deactivate_node"
    event_type: str = "NodeRegistered"

    def execute(self, session: Session, payload: dict) -> dict:
        device_id = payload["device_id"]
        if session.get(DeviceRow, device_id) is not None:
            raise SagaStepError(f"Device {device_id} already exists")
        session.add(
            DeviceRow(
                device_id=device_id,
                name=payload["name"],
                device_type=payload["device_type"],
                ip_address=payload["ip_address"],
                status="provisioning",
                location=payload.get("location"),
            )
        )
        return {"device_id": device_id, "status": "provisioning"}

    def compensate(self, session: Session, payload: dict) -> dict:
        device = session.get(DeviceRow, payload["device_id"])
        if device is None:
            return {"no_op": True, "reason": "node was not registered"}
        device.status = "deprovisioned"
        return {"device_id": device.device_id, "status": device.status}


@dataclass(frozen=True)
class AssignProbeSlot:
    name: str = "assign_probe_slot"
    compensation_name: str = "release_probe_slot"
    event_type: str = "ProbeSlotAssigned"

    def execute(self, session: Session, payload: dict) -> dict:
        session.add(
            ProbeSlotReservation(
                saga_id=payload["saga_id"],
                device_id=payload["device_id"],
                ip_address=payload["ip_address"],
            )
        )
        return {"device_id": payload["device_id"], "ip_address": payload["ip_address"]}

    def compensate(self, session: Session, payload: dict) -> dict:
        reservation = session.scalar(
            select(ProbeSlotReservation).where(
                ProbeSlotReservation.saga_id == payload["saga_id"],
                ProbeSlotReservation.device_id == payload["device_id"],
            )
        )
        if reservation is None:
            return {"no_op": True, "reason": "probe slot was not reserved"}
        session.delete(reservation)
        return {"device_id": payload["device_id"], "released": True}


@dataclass(frozen=True)
class EnableAlertRule:
    name: str = "enable_alert_rule"
    compensation_name: str = "disable_alert_rule"
    event_type: str = "AlertRuleEnabled"

    def execute(self, session: Session, payload: dict) -> dict:
        device_id = payload["device_id"]
        device = session.get(DeviceRow, device_id)
        if device is None:
            raise SagaStepError(f"Device {device_id} does not exist")
        rule = session.scalar(select(AlertRule).where(AlertRule.device_id == device_id))
        if rule is None:
            session.add(AlertRule(device_id=device_id, enabled=True))
        else:
            rule.enabled = True
        device.status = "active"
        return {"device_id": device_id, "enabled": True}

    def compensate(self, session: Session, payload: dict) -> dict:
        rule = session.scalar(select(AlertRule).where(AlertRule.device_id == payload["device_id"]))
        if rule is None or not rule.enabled:
            return {"no_op": True, "reason": "alert rule was not enabled"}
        rule.enabled = False
        return {"device_id": payload["device_id"], "enabled": False}


DEFAULT_STEPS: tuple[SagaStep, ...] = (RegisterNode(), AssignProbeSlot(), EnableAlertRule())