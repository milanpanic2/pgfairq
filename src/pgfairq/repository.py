import json

from sqlalchemy import RowMapping, text
from sqlalchemy.ext.asyncio import AsyncSession

from pgfairq.models import ContextProgress, FailureReason, TaskInput, TaskStatus, build_task_model


class TaskRepository:
    def __init__(self, table_name: str):
        self.table_name = table_name

    async def create_table(self, session: AsyncSession) -> None:
        """Materialize this table and its indexes if absent (idempotent). Table.create is
        sync-only DDL, so it runs through the connection's run_sync bridge — unlike the query
        methods here, there is no awaitable session API that also emits the indexes."""
        model = build_task_model(self.table_name)
        conn = await session.connection()
        await conn.run_sync(model.__table__.create, checkfirst=True)

    async def add_tasks_bulk(self, session: AsyncSession, tasks: list[TaskInput], created_by: str) -> None:
        # payload is a dict in memory; the asyncpg jsonb codec encodes a JSON *string*, so dump it here.
        sql = text(f"""INSERT INTO {self.table_name} (context_id, status, payload, created_by)
                       VALUES (:context_id, 'pending', :payload, :created_by)""")
        await session.execute(sql,
                              [{"context_id": task.context_id,
                                "payload": json.dumps(task.payload),
                                "created_by": created_by}
                               for task in tasks])

    async def get_progress(self, session: AsyncSession, context_id: str) -> ContextProgress:
        sql = text(f"""SELECT max(created_by)                           AS created_by,
                              count(*)                                  AS total,
                              count(*) FILTER (WHERE status = 'done')   AS done,
                              count(*) FILTER (WHERE status = 'failed') AS failed
                       FROM {self.table_name}
                       WHERE context_id = :context_id""")
        counts = (await session.execute(sql, {"context_id": context_id})).mappings().one()
        return ContextProgress(**counts)

    async def get_failure_reasons(self, session: AsyncSession, context_id: str) -> list[FailureReason]:
        sql = text(f"""SELECT id, failure_reason
                       FROM {self.table_name}
                       WHERE context_id = :context_id AND status = 'failed'
                       ORDER BY finished_at DESC""")
        rows = (await session.execute(sql, {"context_id": context_id})).mappings().all()
        return [FailureReason(**row) for row in rows]

    async def retry_all_failed_tasks(self, session: AsyncSession, context_id: str) -> None:
        sql = text(f"""UPDATE {self.table_name}
                       SET status = 'pending', failure_reason = '', started_at = NULL, finished_at = NULL
                       WHERE context_id = :context_id AND status = 'failed'""")
        await session.execute(sql, {"context_id": context_id})

    async def claim_one(self, session: AsyncSession, sql_claim: str) -> RowMapping | None:
        """Runs the chosen claim query (FIFO / longest-idle) against this table - async safe."""
        sql = text(sql_claim.format(table_name=self.table_name))
        return (await session.execute(sql)).mappings().first()

    async def claim_for_retry(self, session: AsyncSession, retry_interval: float) -> RowMapping | None:
        """Outputs an element that is with 'running' status older than the given retry_interval
        Note: retry_interval should be longer than expected longest time for a task to finish.
        Otherwise, a running task is retried"""
        sql = text(f"""
            UPDATE {self.table_name} t
            SET started_at = now()
            WHERE t.id = (
                SELECT t2.id
                FROM {self.table_name} t2
                WHERE t2.status = 'running'
                  AND t2.started_at < now() - (:retry_interval * interval '1 minute')
                ORDER BY t2.started_at ASC
                FOR UPDATE OF t2 SKIP LOCKED
                LIMIT 1
            )
            RETURNING t.*;""")
        return (await session.execute(sql, {"retry_interval": retry_interval})).mappings().first()

    async def update_state_and_count(self, session: AsyncSession, task_id: str, context_id: str,
                                     status: TaskStatus, failure_reason: str = "") -> ContextProgress:
        """Helper function that acquires lock on context_id,
        so no 2 or more concurrent tasks can read same counts after updating. - async safe
        task_id - task to update status of, context_id - task is part of this context, so lock on it,
        status - to which status to update, failure_reason = is set only if task failed, for easier debug"""
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:context_id))"),
            {"context_id": context_id})
        await session.execute(
            text(f"""UPDATE {self.table_name}
                     SET status = :status, failure_reason = :failure_reason, finished_at = now()
                     WHERE context_id = :context_id AND id = :task_id"""),
            {"context_id": context_id, "task_id": task_id, "status": status, "failure_reason": failure_reason})
        counts = await self.get_progress(session, context_id)
        return counts

    async def fail_whole_context(self, session: AsyncSession, context_id: str, failure_reason: str) -> None:
        """Helper function used to set all tasks' statuses to 'failed' for a given context_id"""
        sql = text(f"""UPDATE {self.table_name} t
                       SET status = 'failed', failure_reason = :failure_reason
                       WHERE t.context_id = :context_id""")
        await session.execute(sql, {"context_id": context_id, "failure_reason": failure_reason})
