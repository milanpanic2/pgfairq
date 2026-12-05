"""OpenTelemetry metrics for pgfairq. The `opentelemetry-api` dependency is optional
(install `pgfairq[metrics]`); when it is absent, the instruments degrade to no-ops so the
engine runs fine without it. The engine only touches these when `metrics_enabled=True`."""


class _NoopInstrument:
    def add(self, *_args, **_kwargs) -> None:
        pass

    def record(self, *_args, **_kwargs) -> None:
        pass


try:
    from opentelemetry import metrics

    _meter = metrics.get_meter("pgfairq")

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
except ImportError:  # opentelemetry not installed
    TASKS_TOTAL = _NoopInstrument()
    TASK_DURATION = _NoopInstrument()
    TASKS_INFLIGHT = _NoopInstrument()
