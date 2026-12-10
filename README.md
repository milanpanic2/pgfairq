# pgfairq

A small, Postgres-backed task queue with **weighted-fair** scheduling. Tasks belong to a
`context_id` (e.g. a user, a batch, a tenant); workers claim work with a pluggable SQL strategy so
no single context can starve the others.

Built on `asyncpg` + SQLAlchemy async sessions. The claim logic is intentionally raw Postgres SQL
(`FOR UPDATE SKIP LOCKED`, `LATERAL`, advisory locks) so many workers across many processes can
drain the same table safely. Additionally, a custom SQL query can be given in constructor parameters.

## Claim strategies

- `LONGEST_IDLE_CLAIM` — longest-idle-context first: fair across contexts
- `FIFO_CLAIM` — oldest task first.

Note: PgFairQ can be instantiated 2 or more times with different claims for best results.

e.g. 2 workers claim with the FIFO query, while 2 other workers claim with the longest idle context query.
That way users with a lot of tasks don't block users with smaller number of tasks, while the earliest long contexts
don't get starved from a lot of newly arrived, because the FIFO workers are making them smaller.

## Usage

Add the following to the project consuming the library:
```toml
[tool.uv.sources]
pgfairq = { git = "https://github.com/milanpanic2/pgfairq.git", branch = "main" }
```

The flow, top to bottom:

1. Build an async session factory the workers use for DB access
2. Write the handler callback each worker runs for its claimed task
3. Construct `PgFairQ` and create the backing table
4. Queue tasks with a `TaskStore`, then run the workers to drain them

```python
from functools import partial
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
from pgfairq import PgFairQ, TaskStore, TaskInput, Task, LONGEST_IDLE_CLAIM, FIFO_CLAIM

TABLE = "transcription_tasks"

# 1. Async session factory the workers create DB sessions from.
sa_engine = create_async_engine("postgresql+asyncpg://user:pass@localhost/db")
session_factory = async_sessionmaker(sa_engine, expire_on_commit=False)

# 2. The callback each worker runs for every task it claims.
async def handler(task: Task) -> None:
    custom_data = MyCustomTaskData.model_validate(task.payload)  # payload is JSONB - cast it back to whatever you queued
    ...  # do the work; raising an error marks the task as failed

# 3. PgFairQ configures and starts the workers that drain the queue.
engine = PgFairQ(session_factory, # <- session factory the workers obtain tasks with
                 TABLE, # <- the table that the TaskStore queues tasks to (e.g. 'transcription_tasks')
                 LONGEST_IDLE_CLAIM, # <- pre-written SQL claim policy; can be replaced with a custom SQL claim
                 handler, # <- callback executed by each worker for the claimed task
                 metrics_enabled=False) # <- enables sending metrics, see below
await engine.create_table()  # creates the backing table if it doesn't exist

# 4. Queue tasks via a TaskStore, then run the workers.
store = TaskStore(TABLE)
async with session_factory.begin() as session:
    await store.add_tasks_bulk(session,
                               [TaskInput(context_id="ctx-1", # <- the context (job) the task belongs to (e.g. a user, a batch, a tenant)
                                          payload={...})], # <- JSONB payload, read back in the handler
                               created_by="user-1") # <- task creator (3rd positional arg of add_tasks_bulk)

async with engine.run_workers(count=4): # <- how many concurrent workers to run
    ...
```

### Handlers with dependencies

The handler takes a single `Task`. To give it dependencies (a client, an object store, ...), bind them
with `partial` before passing it to `PgFairQ`:

```python
handler_with_deps = partial(handler, object_store=object_store)
engine = PgFairQ(session_factory, TABLE, LONGEST_IDLE_CLAIM, handler_with_deps)
```

> **Tip:** for simplicity: don't think about finalization in the queue - finalize lazily.
> The engine deliberately marks a task done after it's handler returns, so the outcomes should be checked and result built at get time.

### Running the workers

`run_workers` is an async context manager. The workers run for the lifetime of the context and are
cancelled and drained on exit, so keep the context open for as long as you want work processed:

```python
# Long-running service: hold it open until shutdown.
async with engine.run_workers(count=4):
    await stop_event.wait()  # or serve forever with: asyncio.Event().wait()

# On demand: run until the queue for a context is empty, then stop.
async with engine.run_workers(count=4):
    while True:
        await asyncio.sleep(1)
        async with session_factory.begin() as session:
            progress = await store.get_progress(session, context_id="ctx-1")
        if progress.pending + progress.running == 0:
            break
```

> For a custom SQL claim, add table indexing the claim relies on for best performance. Consider
> contributing it back, writing a custom repository, or using Alembic to alter the `TABLE`.

## Optional metrics

Install OpenTelemetry metrics support with `pip install pgfairq[metrics]` (or add `pgfairq[metrics]`
to your dependencies) and pass `metrics_enabled=True`. pgfairq then emits:

| Metric                   | Type            | Meaning                                                    |
|--------------------------|-----------------|------------------------------------------------------------|
| `pgfairq_tasks`          | counter         | tasks finished, labelled by table and status (done/failed) |
| `pgfairq_task_duration`  | histogram (s)   | per-task handler wall time, labelled by table              |
| `pgfairq_tasks_inflight` | up/down counter | tasks currently being handled, labelled by table           |
