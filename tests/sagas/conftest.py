from collections.abc import Iterator

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.db.models import Base


@pytest.fixture
def db_session() -> Iterator[Session]:
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine, expire_on_commit=False) as session:
        yield session
    engine.dispose()


@pytest.fixture
def device_payload() -> dict[str, str]:
    return {
        "device_id": "RTR-SAGA-1",
        "name": "Saga test router",
        "device_type": "router",
        "ip_address": "10.20.0.1",
    }