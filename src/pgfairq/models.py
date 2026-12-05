from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel
from sqlalchemy import CheckConstraint, DateTime, Index, String, Text, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class TaskStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"


class TaskInput(BaseModel):
    """What a client submits to the queue. The engine assigns id/status/timestamps."""

    context_id: str
    payload: dict[str, Any]


class Task(BaseModel):
    """A full task row as handed to a worker handler. Built from the claimed DB row."""

    id: str
    context_id: str
    status: str
    created_by: str
    payload: dict[str, Any]
    failure_reason: str | None = None
    created_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    priority: str = "standard"


class ContextProgress(BaseModel):
    created_by: str
    total: int
    done: int
    failed: int

    @property
    def is_finished(self) -> bool:
        return self.done + self.failed == self.total


class FailureReason(BaseModel):
    id: str
    failure_reason: str


_STATUS_VALUES = ", ".join(f"'{s.value}'" for s in TaskStatus)


def build_task_model(table_name: str) -> type:
    """Create the mapped ORM row class bound to `table_name`. This is the single source of
    truth for the table's DDL (used by PgFairQ.create_table via the class's metadata). Each
    call gets its own declarative base so differing (or repeated) table names never collide
    in one process."""

    class _Base(DeclarativeBase):
        pass

    class TaskRow(_Base):
        __tablename__ = table_name
        __table_args__ = (
            CheckConstraint(f"status IN ({_STATUS_VALUES})", name=f"{table_name}_status_check"),
            Index(f"{table_name}_ctx_started_idx", "context_id", "started_at"),
            Index(f"{table_name}_pending_idx", "created_at", postgresql_where=text("status = 'pending'")),
            Index(f"{table_name}_running_idx", "started_at", postgresql_where=text("status = 'running'")),
            Index(f"{table_name}_ctx_created_by", "context_id", "created_by"),
        )

        id: Mapped[str] = mapped_column(Text, primary_key=True, server_default=text("gen_random_uuid()::text"))
        context_id: Mapped[str] = mapped_column(Text, nullable=False)
        status: Mapped[str] = mapped_column(String(20), nullable=False, server_default=TaskStatus.PENDING.value)
        created_by: Mapped[str] = mapped_column(Text, nullable=False)
        payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
        failure_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
        created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
        started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
        finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
        priority: Mapped[str] = mapped_column(String(50), nullable=False, server_default="standard")

    return TaskRow
