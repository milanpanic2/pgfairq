# pgfairq

A small, Postgres-backed task queue with **weighted-fair** scheduling. Tasks belong to a
`context_id` (e.g. a user, a batch, a tenant); workers claim work with a pluggable SQL strategy so
no single context can starve the others.

Built on `asyncpg` + SQLAlchemy async sessions. The claim logic is intentionally raw Postgres SQL
(`FOR UPDATE SKIP LOCKED`, `LATERAL`, advisory locks) so many workers across many processes can
drain the same table safely. Additionally, a custom SQL query can be given in parameters.

## Claim strategies

- `LONGEST_IDLE_CLAIM` — longest-idle-context first: fair across contexts.
- `FIFO_CLAIM` — oldest task first.
Note: PgFairQ can be instantiated 2 or more times with different claims for best results.

## Usage

Adding the following to the project consuming the library
[tool.uv.sources]
pgfairq = { git = "https://github.com/milanpanic2/pgfairq.git", branch = "main" }
```python
from sqlalchemy.ext.asyncio import async_sessionmaker
from pgfairq import PgFairQ, TaskStore, TaskInput, Task, LONGEST_IDLE_CLAIM

TABLE = "transcription_tasks"
store = TaskStore(TABLE)

# submit work through task input - payload is custom type explained below
await store.add_tasks_bulk(session, [TaskInput(context_id="ctx-1", payload={...})], created_by="user-1")

async def handler(task: Task) -> None:
    # working with data in the handler function - payload is a jsonb type, so it can be cast
    request_data = MyCustomTaskData.model_validate(task.payload)
    ...  # do the work; raising marks the task failed

# for functions without dependencies
engine = PgFairQ(session_factory, TABLE, FIFO_CLAIM, handler, metrics_enabled=True)
await engine.create_table() # create the tasks database if it doesn't exist

# for functions with dependencies
handler_with_deps = partial(handler, db_session=db_session, object_store=object_store)
engine = PgFairQ(session_factory, TABLE, LONGEST_IDLE_CLAIM, handler_with_deps, metrics_enabled=True)
await engine.create_table() # create the tasks database if it doesn't exist

# A custom SQL claim can be given for different claim order:
engine = PgFairQ(session_factory,
                 TABLE,
                 LONGEST_IDLE_CLAIM, # <- replace with custom SQL claim.
                 handler_with_deps,
                 metrics_enabled=True)
# Note: For best performance consider adding table indexing that the custom SQL claim affects. For that purpose
# consider contributing to the library, or feel free to make custom repository

# drain it
async with engine.run_workers(count=4):
    ...
```
Install optional OpenTelemetry metrics support with `pip install pgfairq[metrics]`, or by adding `pgfairq[metrics]` to
pyproject dependencies
```python
# pgfairq internal metrics if dependency installed:
TASKS_TOTAL = _meter.create_counter(
    "pgfairq_tasks",
    description="pgfairq tasks finished, labelled by table and status (done/failed)",
)
TASK_DURATION = _meter.create_histogram(
    "pgfairq_task_duration", unit="s",
     description="Per-task handler wall time, labelled by table",
)
TASKS_INFLIGHT = _meter.create_up_down_counter(
    "pgfairq_tasks_inflight",
    description="pgfairq tasks currently being handled, labelled by table",
)
```
