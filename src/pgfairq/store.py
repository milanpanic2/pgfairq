from sqlalchemy.ext.asyncio import AsyncSession

from pgfairq.models import ContextProgress, FailureReason, TaskInput
from pgfairq.repository import TaskRepository


class TaskStore:
    """Public management API over a task table. Clients get exactly these four
    operations — the claim/state-transition methods the engine uses stay internal
    on TaskRepository, which is not exported from the package."""

    def __init__(self, table_name: str):
        self._repo = TaskRepository(table_name)

    async def add_tasks_bulk(self, session: AsyncSession, tasks: list[TaskInput], created_by: str) -> None:
        await self._repo.add_tasks_bulk(session, tasks, created_by)

    async def get_progress(self, session: AsyncSession, context_id: str) -> ContextProgress:
        return await self._repo.get_progress(session, context_id)

    async def get_failure_reasons(self, session: AsyncSession, context_id: str) -> list[FailureReason]:
        return await self._repo.get_failure_reasons(session, context_id)

    async def retry_all_failed_tasks(self, session: AsyncSession, context_id: str) -> None:
        await self._repo.retry_all_failed_tasks(session, context_id)
