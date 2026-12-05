# pgfairq

A small, Postgres-backed task queue with **weighted-fair** scheduling. Tasks belong to a
`context_id` (e.g. a user, a batch, a tenant); workers claim work with a pluggable SQL strategy so
no single context can starve the others.

Built on `asyncpg` + SQLAlchemy async sessions. The claim logic is intentionally raw Postgres SQL
(`FOR UPDATE SKIP LOCKED`, `LATERAL`, advisory locks) so many workers across many processes can
drain the same table safely.

## Claim strategies

- `LONGEST_IDLE_CLAIM` — longest-idle-context first: fair across contexts.
- `FIFO_CLAIM` — oldest task first.

## Usage

```python
from sqlalchemy.ext.asyncio import async_sessionmaker
from pgfairq import PgFairQ, TaskStore, TaskInput, Task, LONGEST_IDLE_CLAIM

TABLE = "transcription_tasks"
store = TaskStore(TABLE)

async def handler(task: Task) -> None:
    ...  # do the work; raising marks the task failed

engine = PgFairQ(session_factory, TABLE, LONGEST_IDLE_CLAIM, handler, metrics_enabled=True)
await engine.create_table()

# submit work
await store.add_tasks_bulk(session, [TaskInput(context_id="ctx-1", payload={...})], created_by="user-1")

# drain it
async with engine.run_workers(count=4):
    ...
```

Install OpenTelemetry metrics support with `pip install pgfairq[metrics]`.
