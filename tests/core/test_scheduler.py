import typing as t

import pytest
from pytest_mock.plugin import MockerFixture
from sqlglot import exp, parse_one, parse
from sqlglot.helper import first

from sqlmesh.core.context import Context, ExecutionContext
from sqlmesh.core.environment import EnvironmentNamingInfo
from sqlmesh.core.macros import RuntimeStage
from sqlmesh.core.model import load_sql_based_model
from sqlmesh.core.model.definition import AuditResult, SqlModel
from sqlmesh.core.model.kind import (
    IncrementalByTimeRangeKind,
    IncrementalByUniqueKeyKind,
    TimeColumn,
    SCDType2ByColumnKind,
)
from sqlmesh.core.node import IntervalUnit
from sqlmesh.core.scheduler import (
    Scheduler,
    interval_diff,
    compute_interval_params,
    SnapshotToIntervals,
    EvaluateNode,
    SchedulingUnit,
    DummyNode,
)
from sqlmesh.core.signal import signal
from sqlmesh.core.snapshot import (
    Snapshot,
    SnapshotEvaluator,
    SnapshotChangeCategory,
    DeployabilityIndex,
    snapshots_to_dag,
)
from sqlmesh.utils.date import to_datetime, to_timestamp, DatetimeRanges, TimeLike
from sqlmesh.utils.errors import CircuitBreakerError, NodeAuditsErrors


@pytest.fixture
def scheduler(sushi_context_fixed_date: Context) -> Scheduler:
    return sushi_context_fixed_date.scheduler()


@pytest.fixture
def orders(sushi_context_fixed_date: Context) -> Snapshot:
    return sushi_context_fixed_date.get_snapshot("sushi.orders", raise_if_missing=True)


@pytest.fixture
def waiter_names(sushi_context_fixed_date: Context) -> Snapshot:
    return sushi_context_fixed_date.get_snapshot("sushi.waiter_names", raise_if_missing=True)


@pytest.mark.slow
def test_interval_params(scheduler: Scheduler, sushi_context_fixed_date: Context, orders: Snapshot):
    waiter_revenue = sushi_context_fixed_date.get_snapshot(
        "sushi.waiter_revenue_by_day", raise_if_missing=True
    )
    start_ds = "2022-01-01"
    end_ds = "2022-02-05"

    assert compute_interval_params([orders, waiter_revenue], start=start_ds, end=end_ds) == {
        orders: [
            (to_timestamp(start_ds), to_timestamp("2022-02-06")),
        ],
        waiter_revenue: [
            (to_timestamp(start_ds), to_timestamp("2022-02-06")),
        ],
    }


@pytest.fixture
def get_batched_missing_intervals(
    mocker: MockerFixture,
) -> t.Callable[[Scheduler, TimeLike, TimeLike, t.Optional[TimeLike]], SnapshotToIntervals]:
    def _get_batched_missing_intervals(
        scheduler: Scheduler,
        start: TimeLike,
        end: TimeLike,
        execution_time: t.Optional[TimeLike] = None,
    ) -> SnapshotToIntervals:
        merged_intervals = scheduler.merged_missing_intervals(start, end, execution_time)
        return scheduler.batch_intervals(merged_intervals, mocker.Mock(), mocker.Mock())

    return _get_batched_missing_intervals


def test_interval_params_nonconsecutive(scheduler: Scheduler, orders: Snapshot):
    start_ds = "2022-01-01"
    end_ds = "2022-02-05"

    orders.add_interval("2022-01-10", "2022-01-15")

    assert compute_interval_params([orders], start=start_ds, end=end_ds) == {
        orders: [
            (to_timestamp(start_ds), to_timestamp("2022-01-10")),
            (to_timestamp("2022-01-16"), to_timestamp("2022-02-06")),
        ]
    }


@pytest.mark.slow
def test_interval_params_missing(scheduler: Scheduler, sushi_context_fixed_date: Context):
    waiters = sushi_context_fixed_date.get_snapshot(
        "sushi.waiter_as_customer_by_day", raise_if_missing=True
    )

    start_ds = "2022-01-01"
    end_ds = "2022-03-01"
    assert compute_interval_params(
        sushi_context_fixed_date.snapshots.values(), start=start_ds, end=end_ds
    )[waiters] == [
        (to_timestamp(start_ds), to_timestamp("2022-03-02")),
    ]


@pytest.mark.slow
def test_run(sushi_context_fixed_date: Context, scheduler: Scheduler):
    adapter = sushi_context_fixed_date.engine_adapter
    snapshot = sushi_context_fixed_date.get_snapshot("sushi.items", raise_if_missing=True)
    scheduler.run(
        EnvironmentNamingInfo(),
        "2022-01-01",
        "2022-01-03",
        "2022-01-30",
    )

    assert adapter.fetchone(
        f"""
        SELECT id, name, price FROM sqlmesh__sushi.sushi__items__{snapshot.version} ORDER BY event_date LIMIT 1
    """
    ) == (0, "Hotate", 5.99)


def test_incremental_by_unique_key_kind_dag(
    mocker: MockerFixture, make_snapshot, get_batched_missing_intervals
):
    """
    Test that when given a week of data that it batches dates together.
    """
    start = to_datetime("2023-01-01")
    end = to_datetime("2023-01-07")
    unique_by_key_snapshot: Snapshot = make_snapshot(
        SqlModel(
            name="name",
            kind=IncrementalByUniqueKeyKind(unique_key=["id"]),
            owner="owner",
            dialect="",
            cron="@daily",
            start=start,
            query=parse_one("SELECT id FROM VALUES (1), (2) AS t(id)"),
        ),
    )
    snapshot_evaluator = SnapshotEvaluator(adapters=mocker.MagicMock(), ddl_concurrent_tasks=1)
    mock_state_sync = mocker.MagicMock()
    scheduler = Scheduler(
        snapshots=[unique_by_key_snapshot],
        snapshot_evaluator=snapshot_evaluator,
        state_sync=mock_state_sync,
        max_workers=2,
        default_catalog=None,
    )
    batches = get_batched_missing_intervals(scheduler, start, end, end)
    dag = scheduler._dag(batches)
    assert dag.graph == {
        EvaluateNode(
            unique_by_key_snapshot.name,
            interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-07")),
            batch_index=0,
        ): set(),
    }


def test_incremental_time_self_reference_dag(
    mocker: MockerFixture, make_snapshot, get_batched_missing_intervals
):
    """
    Test that we always process a day at a time and all future days rely on the previous day
    """
    start = to_datetime("2023-01-01")
    end = to_datetime("2023-01-07")
    incremental_self_snapshot: Snapshot = make_snapshot(
        SqlModel(
            name="name",
            kind=IncrementalByTimeRangeKind(time_column=TimeColumn(column="ds"), batch_size=1),
            owner="owner",
            dialect="",
            cron="@daily",
            start=start,
            query=parse_one("SELECT id, @end_ds as ds FROM name"),
        ),
    )
    incremental_self_snapshot.add_interval("2023-01-02", "2023-01-02")
    incremental_self_snapshot.add_interval("2023-01-05", "2023-01-05")

    snapshot_evaluator = SnapshotEvaluator(adapters=mocker.MagicMock(), ddl_concurrent_tasks=1)
    scheduler = Scheduler(
        snapshots=[incremental_self_snapshot],
        snapshot_evaluator=snapshot_evaluator,
        state_sync=mocker.MagicMock(),
        max_workers=2,
        default_catalog=None,
    )
    batches = get_batched_missing_intervals(scheduler, start, end, end)
    dag = scheduler._dag(batches)

    assert dag.graph == {
        # Only run one day at a time and each day relies on the previous days
        EvaluateNode(
            incremental_self_snapshot.name,
            interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
            batch_index=0,
        ): set(),
        EvaluateNode(
            incremental_self_snapshot.name,
            interval=(to_timestamp("2023-01-03"), to_timestamp("2023-01-04")),
            batch_index=1,
        ): {
            EvaluateNode(
                snapshot_name=incremental_self_snapshot.name,
                interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
                batch_index=0,
            ),
        },
        EvaluateNode(
            incremental_self_snapshot.name,
            interval=(to_timestamp("2023-01-04"), to_timestamp("2023-01-05")),
            batch_index=2,
        ): {
            EvaluateNode(
                snapshot_name=incremental_self_snapshot.name,
                interval=(to_timestamp("2023-01-03"), to_timestamp("2023-01-04")),
                batch_index=1,
            ),
        },
        EvaluateNode(
            snapshot_name=incremental_self_snapshot.name,
            interval=(to_timestamp("2023-01-06"), to_timestamp("2023-01-07")),
            batch_index=3,
        ): {
            EvaluateNode(
                snapshot_name=incremental_self_snapshot.name,
                interval=(to_timestamp("2023-01-04"), to_timestamp("2023-01-05")),
                batch_index=2,
            ),
        },
        DummyNode(snapshot_name=incremental_self_snapshot.name): {
            EvaluateNode(
                snapshot_name=incremental_self_snapshot.name,
                interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
                batch_index=0,
            ),
            EvaluateNode(
                snapshot_name=incremental_self_snapshot.name,
                interval=(to_timestamp("2023-01-03"), to_timestamp("2023-01-04")),
                batch_index=1,
            ),
            EvaluateNode(
                snapshot_name=incremental_self_snapshot.name,
                interval=(to_timestamp("2023-01-04"), to_timestamp("2023-01-05")),
                batch_index=2,
            ),
            EvaluateNode(
                snapshot_name=incremental_self_snapshot.name,
                interval=(to_timestamp("2023-01-06"), to_timestamp("2023-01-07")),
                batch_index=3,
            ),
        },
    }


@pytest.mark.parametrize(
    "batch_size, batch_concurrency, expected_graph",
    [
        (
            2,
            2,
            {
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-03")),
                    batch_index=0,
                ): set(),
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-03"), to_timestamp("2023-01-05")),
                    batch_index=1,
                ): set(),
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-05"), to_timestamp("2023-01-07")),
                    batch_index=2,
                ): {
                    EvaluateNode(
                        snapshot_name='"test_model"',
                        interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-03")),
                        batch_index=0,
                    ),
                },
            },
        ),
        (
            1,
            3,
            {
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
                    batch_index=0,
                ): set(),
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-02"), to_timestamp("2023-01-03")),
                    batch_index=1,
                ): set(),
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-03"), to_timestamp("2023-01-04")),
                    batch_index=2,
                ): set(),
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-04"), to_timestamp("2023-01-05")),
                    batch_index=3,
                ): {
                    EvaluateNode(
                        snapshot_name='"test_model"',
                        interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
                        batch_index=0,
                    ),
                },
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-05"), to_timestamp("2023-01-06")),
                    batch_index=4,
                ): {
                    EvaluateNode(
                        snapshot_name='"test_model"',
                        interval=(to_timestamp("2023-01-02"), to_timestamp("2023-01-03")),
                        batch_index=1,
                    ),
                },
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-06"), to_timestamp("2023-01-07")),
                    batch_index=5,
                ): {
                    EvaluateNode(
                        snapshot_name='"test_model"',
                        interval=(to_timestamp("2023-01-03"), to_timestamp("2023-01-04")),
                        batch_index=2,
                    ),
                },
            },
        ),
        (
            1,
            10,
            {
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
                    batch_index=0,
                ): set(),
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-02"), to_timestamp("2023-01-03")),
                    batch_index=1,
                ): set(),
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-03"), to_timestamp("2023-01-04")),
                    batch_index=2,
                ): set(),
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-04"), to_timestamp("2023-01-05")),
                    batch_index=3,
                ): set(),
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-05"), to_timestamp("2023-01-06")),
                    batch_index=4,
                ): set(),
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-06"), to_timestamp("2023-01-07")),
                    batch_index=5,
                ): set(),
            },
        ),
        (
            10,
            10,
            {
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-07")),
                    batch_index=0,
                ): set(),
            },
        ),
        (
            10,
            1,
            {
                EvaluateNode(
                    snapshot_name='"test_model"',
                    interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-07")),
                    batch_index=0,
                ): set(),
            },
        ),
    ],
)
def test_incremental_batch_concurrency(
    mocker: MockerFixture,
    make_snapshot,
    get_batched_missing_intervals,
    batch_size: int,
    batch_concurrency: int,
    expected_graph: t.Dict[SchedulingUnit, t.Set[SchedulingUnit]],
):
    start = to_datetime("2023-01-01")
    end = to_datetime("2023-01-07")
    snapshot: Snapshot = make_snapshot(
        SqlModel(
            name="test_model",
            kind=IncrementalByTimeRangeKind(
                time_column="ds", batch_size=batch_size, batch_concurrency=batch_concurrency
            ),
            cron="@daily",
            start=start,
            query=parse_one("SELECT 1, ds FROM source"),
        ),
    )

    snapshot_evaluator = SnapshotEvaluator(adapters=mocker.MagicMock(), ddl_concurrent_tasks=1)
    mock_state_sync = mocker.MagicMock()
    scheduler = Scheduler(
        snapshots=[snapshot],
        snapshot_evaluator=snapshot_evaluator,
        state_sync=mock_state_sync,
        max_workers=4,
        default_catalog=None,
    )

    batches = get_batched_missing_intervals(scheduler, start, end, end)
    dag = scheduler._dag(batches)
    graph = {k: v for k, v in dag.graph.items() if isinstance(k, EvaluateNode)}
    assert graph == expected_graph


def test_circuit_breaker(scheduler: Scheduler):
    with pytest.raises(CircuitBreakerError):
        scheduler.run(
            EnvironmentNamingInfo(),
            "2022-01-01",
            "2022-01-03",
            "2022-01-30",
            circuit_breaker=lambda: True,
        )


def test_intervals_with_end_date_on_model(
    mocker: MockerFixture, make_snapshot, get_batched_missing_intervals
):
    snapshot: Snapshot = make_snapshot(
        SqlModel(
            name="name",
            kind=IncrementalByTimeRangeKind(time_column="ds", batch_size=1),
            interval_unit=IntervalUnit.DAY,
            start="2023-01-01",
            end="2023-01-31",
            query=parse_one("SELECT ds FROM parent.tbl"),
        )
    )

    snapshot_evaluator = SnapshotEvaluator(adapters=mocker.MagicMock(), ddl_concurrent_tasks=1)
    scheduler = Scheduler(
        snapshots=[snapshot],
        snapshot_evaluator=snapshot_evaluator,
        state_sync=mocker.MagicMock(),
        max_workers=2,
        default_catalog=None,
    )

    # generate for 1 year to show that the returned batches should only cover
    # the range defined on the model itself
    batches = get_batched_missing_intervals(scheduler, start="2023-01-01", end="2024-01-01")[
        snapshot
    ]

    assert len(batches) == 31  # days in Jan 2023
    assert batches[0] == (to_timestamp("2023-01-01"), to_timestamp("2023-01-02"))
    assert batches[-1] == (to_timestamp("2023-01-31"), to_timestamp("2023-02-01"))

    # generate for less than 1 month to ensure that the scheduler end date
    # takes precedence over the model end date
    batches = get_batched_missing_intervals(scheduler, start="2023-01-01", end="2023-01-10")[
        snapshot
    ]

    assert len(batches) == 10
    assert batches[0] == (to_timestamp("2023-01-01"), to_timestamp("2023-01-02"))
    assert batches[-1] == (to_timestamp("2023-01-10"), to_timestamp("2023-01-11"))

    # generate for the last day of range
    batches = get_batched_missing_intervals(scheduler, start="2023-01-31", end="2023-01-31")[
        snapshot
    ]
    assert len(batches) == 1
    assert batches[0] == (to_timestamp("2023-01-31"), to_timestamp("2023-02-01"))

    # generate for future days to ensure no future batches are loaded
    snapshot_to_batches = get_batched_missing_intervals(
        scheduler, start="2023-02-01", end="2023-02-28"
    )
    assert len(snapshot_to_batches) == 0


@pytest.mark.parametrize(("skip_audits", "expected_audit_count"), [(False, 1), (True, 0)])
def test_external_model_audit(mocker, make_snapshot, skip_audits, expected_audit_count):
    model = load_sql_based_model(
        parse(  # type: ignore
            """
            MODEL (
                name test_schema.test_model,
                kind EXTERNAL,
                columns (id int),
                audits not_null(columns := id)
            );

            SELECT 1;
            """
        ),
    )

    snapshot = make_snapshot(model)
    snapshot.categorize_as(SnapshotChangeCategory.BREAKING)

    evaluator = SnapshotEvaluator(adapters=mocker.MagicMock())
    evaluator.adapter.fetchone.return_value = (0,)
    spy = mocker.spy(evaluator, "_audit")
    state_sync = mocker.MagicMock()

    scheduler = Scheduler(
        snapshots=[snapshot],
        snapshot_evaluator=evaluator,
        state_sync=state_sync,
        max_workers=2,
        default_catalog=None,
    )

    scheduler.run(
        EnvironmentNamingInfo(),
        "2022-01-01",
        "2022-01-01",
        "2022-01-30",
        skip_audits=skip_audits,
    )

    assert spy.call_count == expected_audit_count
    assert state_sync.add_interval.call_count + state_sync.add_snapshots_intervals.call_count == 1


def test_audit_failure_notifications(
    scheduler: Scheduler, waiter_names: Snapshot, mocker: MockerFixture
):
    evaluator_evaluate_mock = mocker.Mock()
    mocker.patch("sqlmesh.core.scheduler.SnapshotEvaluator.evaluate", evaluator_evaluate_mock)
    evaluator_audit_mock = mocker.Mock()
    mocker.patch("sqlmesh.core.scheduler.SnapshotEvaluator.audit", evaluator_audit_mock)
    notify_user_mock = mocker.Mock()
    mocker.patch(
        "sqlmesh.core.notification_target.NotificationTargetManager.notify_user", notify_user_mock
    )
    notify_mock = mocker.Mock()
    mocker.patch("sqlmesh.core.notification_target.NotificationTargetManager.notify", notify_mock)

    audit = first(waiter_names.model.audit_definitions.values())
    query = waiter_names.model.render_query()

    def _evaluate():
        scheduler.evaluate(
            waiter_names,
            to_datetime("2022-01-01"),
            to_datetime("2022-01-02"),
            to_datetime("2022-01-03"),
            DeployabilityIndex.all_deployable(),
            0,
        )

    evaluator_audit_mock.return_value = [
        AuditResult(
            audit=audit,
            audit_args={},
            model=waiter_names.model,
            query=query,
            count=0,
            skipped=False,
        )
    ]
    _evaluate()
    assert notify_user_mock.call_count == 0
    assert notify_mock.call_count == 0

    evaluator_audit_mock.return_value = [
        AuditResult(
            audit=audit,
            audit_args={},
            model=waiter_names.model,
            query=query,
            count=None,
            skipped=True,
        )
    ]
    _evaluate()
    assert notify_user_mock.call_count == 0
    assert notify_mock.call_count == 0

    evaluator_audit_mock.return_value = [
        AuditResult(
            audit=audit,
            audit_args={},
            model=waiter_names.model,
            query=query,
            count=1,
            skipped=False,
            blocking=False,
        )
    ]
    _evaluate()
    assert notify_user_mock.call_count == 1
    assert notify_mock.call_count == 1
    notify_user_mock.reset_mock()
    notify_mock.reset_mock()

    evaluator_audit_mock.return_value = [
        AuditResult(
            audit=audit,
            audit_args={},
            model=waiter_names.model,
            query=query,
            count=1,
            skipped=False,
        )
    ]
    with pytest.raises(NodeAuditsErrors):
        _evaluate()
    assert notify_user_mock.call_count == 1
    assert notify_mock.call_count == 1


def test_interval_diff():
    assert interval_diff([(1, 2)], []) == [(1, 2)]
    assert interval_diff([(1, 2)], [(1, 2)]) == []
    assert interval_diff([(1, 2)], [(0, 2)]) == []
    assert interval_diff([(1, 2)], [(2, 3)]) == [(1, 2)]
    assert interval_diff([(1, 2)], [(0, 1)]) == [(1, 2)]
    assert interval_diff([(1, 2), (2, 3), (3, 4)], [(1, 4)]) == []
    assert interval_diff([(1, 2), (2, 3), (3, 4)], [(1, 2)]) == [(2, 3), (3, 4)]
    assert interval_diff([(4, 5)], [(1, 2), (2, 3)]) == [(4, 5)]
    assert interval_diff(
        [(1, 2), (2, 3), (3, 4), (4, 5), (5, 6)],
        [(2, 3), (4, 6)],
    ) == [(1, 2), (3, 4)]

    assert interval_diff(
        [(1, 2), (2, 3), (3, 4)],
        [(1, 3)],
    ) == [(3, 4)]

    assert interval_diff(
        [(1, 3), (3, 4)],
        [(1, 2), (2, 3)],
    ) == [(3, 4)]

    assert interval_diff([(1, 2), (2, 3)], [(1, 2)], uninterrupted=True) == []
    assert interval_diff([(1, 2), (2, 3)], [(3, 4)], uninterrupted=True) == [(1, 2), (2, 3)]
    assert interval_diff([(1, 2), (2, 3)], [(2, 3)], uninterrupted=True) == [(1, 2)]


def test_signal_intervals(mocker: MockerFixture, make_snapshot, get_batched_missing_intervals):
    @signal()
    def signal_a(batch: DatetimeRanges, context: ExecutionContext):
        if not hasattr(context, "engine_adapter"):
            raise
        return [batch[0], batch[1]]

    @signal()
    def signal_b(batch: DatetimeRanges):
        return batch[-49:]

    signals = signal.get_registry()

    a = make_snapshot(
        load_sql_based_model(
            parse(  # type: ignore
                """
                MODEL (
                    name a,
                    kind FULL,
                    start '2023-01-01',
                    signals SIGNAL_A(),
                );

                SELECT 1 x;
                """
            ),
            signal_definitions=signals,
        ),
    )

    b = make_snapshot(
        load_sql_based_model(
            parse(  # type: ignore
                """
                MODEL (
                    name b,
                    kind FULL,
                    cron '@hourly',
                    start '2023-01-01',
                    signals SIGNAL_B(),
                );

                SELECT 2 x;
                """
            ),
            signal_definitions=signals,
        ),
        nodes={a.name: a.model},
    )

    c = make_snapshot(
        load_sql_based_model(
            parse(  # type: ignore
                """
                MODEL (
                    name c,
                    kind FULL,
                    start '2023-01-01',
                );

                SELECT * FROM a UNION SELECT * FROM b
                """
            ),
            signal_definitions=signals,
        ),
        nodes={a.name: a.model, b.name: b.model},
    )
    d = make_snapshot(
        load_sql_based_model(
            parse(  # type: ignore
                """
                MODEL (
                    name d,
                    kind FULL,
                    start '2023-01-01',
                );

                SELECT * FROM c UNION SELECT * FROM d
                """
            ),
            signal_definitions=signals,
        ),
        nodes={a.name: a.model, b.name: b.model, c.name: c.model},
    )

    snapshot_evaluator = SnapshotEvaluator(adapters=mocker.MagicMock(), ddl_concurrent_tasks=1)
    scheduler = Scheduler(
        snapshots=[a, b, c, d],
        snapshot_evaluator=snapshot_evaluator,
        state_sync=mocker.MagicMock(),
        max_workers=2,
        default_catalog=None,
    )

    batches = get_batched_missing_intervals(scheduler, "2023-01-01", "2023-01-03", None)

    assert batches == {
        a: [(to_timestamp("2023-01-01"), to_timestamp("2023-01-03"))],
        b: [(to_timestamp("2023-01-01 23:00:00"), to_timestamp("2023-01-04"))],
        # Full models and models that depend on past can't run for a discontinuous range
        c: [],
        d: [],
    }


def test_signals_snapshots_out_of_order(
    mocker: MockerFixture, make_snapshot, get_batched_missing_intervals
):
    @signal()
    def signal_base(batch: DatetimeRanges):
        return [batch[0]]

    signals = signal.get_registry()

    snapshot_a = make_snapshot(
        load_sql_based_model(
            parse(  # type: ignore
                """
                MODEL (
                    name a,
                    kind INCREMENTAL_BY_TIME_RANGE(
                      lookback 1,
                      time_column dt,
                    ),
                    start '2023-01-01',
                    signals SIGNAL_BASE(),
                );
                SELECT @start_date AS dt;
                """
            ),
            signal_definitions=signals,
        ),
    )

    snapshot_b = make_snapshot(
        load_sql_based_model(
            parse(  # type: ignore
                """
                MODEL (
                    name b,
                    kind INCREMENTAL_BY_TIME_RANGE(
                      lookback 1,
                      time_column dt,
                    ),
                    start '2023-01-01'
                );
                SELECT @start_date AS dt;
                """
            ),
            signal_definitions=signals,
        )
    )

    snapshot_c = make_snapshot(
        load_sql_based_model(
            parse(  # type: ignore
                """
                MODEL (
                    name c,
                    kind INCREMENTAL_BY_TIME_RANGE(
                      lookback 1,
                      time_column dt,
                    ),
                    start '2023-01-01',
                );
                SELECT * FROM a UNION SELECT * FROM b
                """
            ),
            signal_definitions=signals,
        ),
        nodes={snapshot_a.name: snapshot_a.model, snapshot_b.name: snapshot_b.model},
    )

    snapshot_evaluator = SnapshotEvaluator(adapters=mocker.MagicMock(), ddl_concurrent_tasks=1)
    scheduler = Scheduler(
        snapshots=[snapshot_c, snapshot_b, snapshot_a],  # reverse order
        snapshot_evaluator=snapshot_evaluator,
        state_sync=mocker.MagicMock(),
        max_workers=2,
        default_catalog=None,
    )

    batches = get_batched_missing_intervals(scheduler, "2023-01-01", "2023-01-03", None)

    assert batches == {
        snapshot_a: [(to_timestamp("2023-01-01"), to_timestamp("2023-01-02"))],
        snapshot_b: [(to_timestamp("2023-01-01"), to_timestamp("2023-01-04"))],
        snapshot_c: [(to_timestamp("2023-01-01"), to_timestamp("2023-01-02"))],
    }


@pytest.mark.parametrize(
    "batch_size, expected_batches",
    [
        (
            1,
            [
                (to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
                (to_timestamp("2023-01-02"), to_timestamp("2023-01-03")),
                (to_timestamp("2023-01-03"), to_timestamp("2023-01-04")),
            ],
        ),
        (
            None,
            [
                (to_timestamp("2023-01-01"), to_timestamp("2023-01-04")),
            ],
        ),
    ],
)
def test_scd_type_2_batch_size(
    mocker: MockerFixture,
    make_snapshot,
    get_batched_missing_intervals,
    batch_size: t.Optional[int],
    expected_batches: t.List[t.Tuple[int, int]],
):
    """
    Test that SCD_TYPE_2_BY_COLUMN models are batched correctly based on batch_size.
    With batch_size=1, we expect 3 separate batches for 3 days.
    Without a specified batch_size, we expect a single batch for the entire period.
    """
    start = to_datetime("2023-01-01")
    end = to_datetime("2023-01-04")

    # Configure kind params
    kind_params = {}
    if batch_size is not None:
        kind_params["batch_size"] = batch_size

    # Create the model and snapshot
    model = SqlModel(
        name="test_scd_model",
        kind=SCDType2ByColumnKind(columns="valid_to", unique_key=["id"], **kind_params),
        cron="@daily",
        start=start,
        query=parse_one("SELECT id, valid_from, valid_to FROM source"),
    )
    snapshot = make_snapshot(model)

    # Setup scheduler
    snapshot_evaluator = SnapshotEvaluator(adapters=mocker.MagicMock(), ddl_concurrent_tasks=1)
    scheduler = Scheduler(
        snapshots=[snapshot],
        snapshot_evaluator=snapshot_evaluator,
        state_sync=mocker.MagicMock(),
        max_workers=2,
        default_catalog=None,
    )

    # Get batches for the time period
    batches = get_batched_missing_intervals(scheduler, start, end, end)[snapshot]

    # Verify batches match expectations
    assert batches == expected_batches


def test_before_all_environment_statements_called_first(mocker: MockerFixture, make_snapshot):
    model = SqlModel(
        name="test.model_items",
        query=parse_one("SELECT id, ds FROM raw.items"),
        kind=IncrementalByTimeRangeKind(time_column=TimeColumn(column="ds")),
    )
    snapshot = make_snapshot(model)

    # to track the order of calls
    call_order = []

    mock_state_sync = mocker.MagicMock()
    mock_state_sync.get_environment_statements.return_value = [
        ("CREATE TABLE IF NOT EXISTS test_table (id INT)", RuntimeStage.BEFORE_ALL)
    ]

    def record_get_environment_statements(*args, **kwargs):
        call_order.append("get_environment_statements")
        return mock_state_sync.get_environment_statements.return_value

    mock_state_sync.get_environment_statements.side_effect = record_get_environment_statements

    mock_snapshot_evaluator = mocker.MagicMock()
    mock_adapter = mocker.MagicMock()
    mock_snapshot_evaluator.adapter = mock_adapter

    def record_get_snapshots_to_create(*args, **kwargs):
        call_order.append("get_snapshots_to_create")
        return []

    mock_snapshot_evaluator.get_snapshots_to_create.side_effect = record_get_snapshots_to_create

    mock_execute_env_statements = mocker.patch(
        "sqlmesh.core.scheduler.execute_environment_statements"
    )

    def record_execute_environment_statements(*args, **kwargs):
        call_order.append("execute_environment_statements")

    mock_execute_env_statements.side_effect = record_execute_environment_statements

    scheduler = Scheduler(
        snapshots=[snapshot],
        snapshot_evaluator=mock_snapshot_evaluator,
        state_sync=mock_state_sync,
        default_catalog=None,
    )
    merged_intervals = {
        snapshot: [
            (to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
        ],
    }

    deployability_index = DeployabilityIndex.create([snapshot])
    environment_naming_info = EnvironmentNamingInfo(name="test_env")

    scheduler.run_merged_intervals(
        merged_intervals=merged_intervals,
        deployability_index=deployability_index,
        environment_naming_info=environment_naming_info,
        run_environment_statements=True,
    )

    mock_state_sync.get_environment_statements.assert_called_once_with("test_env")
    mock_snapshot_evaluator.get_snapshots_to_create.assert_called_once()

    # execute_environment_statements is called twice
    assert mock_execute_env_statements.call_count == 2

    # first for before all and second for after all
    first_call = mock_execute_env_statements.call_args_list[0]
    assert first_call.kwargs["runtime_stage"] == RuntimeStage.BEFORE_ALL
    second_call = mock_execute_env_statements.call_args_list[1]
    assert second_call.kwargs["runtime_stage"] == RuntimeStage.AFTER_ALL

    assert "get_environment_statements" in call_order
    assert "execute_environment_statements" in call_order
    assert "get_snapshots_to_create" in call_order

    # Verify the before all environment statements are called first before get_snapshots_to_create
    env_statements_idx = call_order.index("get_environment_statements")
    execute_env_idx = call_order.index("execute_environment_statements")
    snapshots_to_create_idx = call_order.index("get_snapshots_to_create")
    assert env_statements_idx < execute_env_idx < snapshots_to_create_idx


def test_dag_transitive_deps(mocker: MockerFixture, make_snapshot):
    # Create a simple dependency chain: A <- B <- C
    snapshot_a = make_snapshot(SqlModel(name="a", query=parse_one("SELECT 1 as id")))
    snapshot_b = make_snapshot(SqlModel(name="b", query=parse_one("SELECT * FROM a")))
    snapshot_c = make_snapshot(SqlModel(name="c", query=parse_one("SELECT * FROM b")))

    snapshot_b = snapshot_b.model_copy(update={"parents": (snapshot_a.snapshot_id,)})
    snapshot_c = snapshot_c.model_copy(update={"parents": (snapshot_b.snapshot_id,)})

    snapshot_a.categorize_as(SnapshotChangeCategory.BREAKING)
    snapshot_b.categorize_as(SnapshotChangeCategory.BREAKING)
    snapshot_c.categorize_as(SnapshotChangeCategory.BREAKING)

    scheduler = Scheduler(
        snapshots=[snapshot_a, snapshot_b, snapshot_c],
        snapshot_evaluator=mocker.Mock(),
        state_sync=mocker.Mock(),
        default_catalog=None,
    )

    # Test scenario: select only A and C (skip B)
    merged_intervals = {
        snapshot_a: [(to_timestamp("2023-01-01"), to_timestamp("2023-01-02"))],
        snapshot_c: [(to_timestamp("2023-01-01"), to_timestamp("2023-01-02"))],
    }

    deployability_index = DeployabilityIndex.create([snapshot_a, snapshot_b, snapshot_c])

    full_dag = snapshots_to_dag([snapshot_a, snapshot_b, snapshot_c])

    dag = scheduler._dag(merged_intervals, snapshot_dag=full_dag)
    assert dag.graph == {
        EvaluateNode(
            snapshot_name='"a"',
            interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
            batch_index=0,
        ): set(),
        EvaluateNode(
            snapshot_name='"c"',
            interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
            batch_index=0,
        ): {
            EvaluateNode(
                snapshot_name='"a"',
                interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
                batch_index=0,
            )
        },
    }


def test_dag_materialization_completion_gates_downstream(mocker: MockerFixture, make_snapshot):
    parent = make_snapshot(
        SqlModel(
            name="parent",
            kind=IncrementalByTimeRangeKind(time_column=TimeColumn(column="ds"), batch_size=1),
            query=parse_one("SELECT 1 AS id, @end_ds AS ds"),
            audits=[("not_null", {"columns": exp.to_column("id")})],
        )
    )
    child = make_snapshot(SqlModel(name="child", query=parse_one("SELECT * FROM parent")))
    child = child.model_copy(update={"parents": (parent.snapshot_id,)})

    scheduler = Scheduler(
        snapshots=[parent, child],
        snapshot_evaluator=mocker.Mock(),
        state_sync=mocker.Mock(),
        default_catalog=None,
    )
    first_interval = (to_timestamp("2023-01-01"), to_timestamp("2023-01-02"))
    second_interval = (to_timestamp("2023-01-02"), to_timestamp("2023-01-03"))
    child_interval = (to_timestamp("2023-01-01"), to_timestamp("2023-01-03"))

    dag = scheduler._dag(
        {parent: [first_interval, second_interval], child: [child_interval]},
        terminal_audit_snapshots={parent.name},
    )

    parent_batch_0 = EvaluateNode(parent.name, first_interval, 0)
    parent_batch_1 = EvaluateNode(parent.name, second_interval, 1)
    parent_batches_complete = DummyNode(parent.name)
    child_batch = EvaluateNode(child.name, child_interval, 0)
    assert dag.graph == {
        parent_batch_0: set(),
        parent_batch_1: set(),
        parent_batches_complete: {parent_batch_0, parent_batch_1},
        child_batch: {parent_batches_complete},
    }


def test_run_audits_completed_model_before_unrelated_evaluation_backlog(
    mocker: MockerFixture, make_snapshot
):
    audited = make_snapshot(
        SqlModel(
            name="audited",
            query=parse_one("SELECT 1 AS id"),
            audits=[("not_null", {"columns": exp.to_column("id")})],
        )
    )
    unrelated = make_snapshot(SqlModel(name="unrelated", query=parse_one("SELECT 1 AS id")))
    audited.categorize_as(SnapshotChangeCategory.BREAKING)
    unrelated.categorize_as(SnapshotChangeCategory.BREAKING)

    events: t.List[str] = []
    evaluator = mocker.MagicMock()
    evaluator.get_snapshots_to_create.return_value = []
    evaluator.get_adapter.return_value.wap_enabled = False
    evaluator.evaluate.side_effect = lambda snapshot, **kwargs: events.append(
        "audited" if snapshot.snapshot_id == audited.snapshot_id else "unrelated"
    )

    def run_audit(*args, **kwargs):
        if kwargs["snapshot"].snapshot_id == audited.snapshot_id:
            events.append("audit")
        return []

    evaluator.audit.side_effect = run_audit
    scheduler = Scheduler(
        snapshots=[audited, unrelated],
        snapshot_evaluator=evaluator,
        state_sync=mocker.MagicMock(),
        console=mocker.MagicMock(),
        max_workers=1,
        default_catalog=None,
    )
    start = to_timestamp("2023-01-01")
    end = to_timestamp("2023-01-02")

    errors, skipped = scheduler.run_merged_intervals(
        merged_intervals={audited: [(start, end)], unrelated: [(start, end)]},
        deployability_index=DeployabilityIndex.all_deployable(),
        environment_naming_info=EnvironmentNamingInfo(),
        execution_time=end,
        is_run=True,
    )

    assert not errors
    assert not skipped
    assert events == ["audited", "audit", "unrelated"]


def test_audit_only_observes_one_interval_for_all_batches(mocker: MockerFixture, make_snapshot):
    from sqlmesh.core.execution_observation import observer_scope

    snapshot = make_snapshot(
        SqlModel(
            name="model",
            kind=IncrementalByTimeRangeKind(time_column=TimeColumn(column="ds"), batch_size=1),
            query=parse_one("SELECT 1 AS id, @end_ds AS ds"),
            audits=[("not_null", {"columns": exp.to_column("id")})],
        )
    )
    snapshot.categorize_as(SnapshotChangeCategory.BREAKING)
    evaluator = mocker.MagicMock()
    evaluator.get_snapshots_to_create.return_value = []
    evaluator.audit.return_value = []
    scheduler = Scheduler([snapshot], evaluator, mocker.Mock(), None, console=mocker.Mock())
    interval = (to_timestamp("2023-01-01"), to_timestamp("2023-01-03"))
    events = []

    def observe(phase, facts, error):
        if facts["kind"] == "model":
            events.append((phase, facts["action"], facts["interval"], facts["batch_index"]))

    with observer_scope(observe):
        errors, skipped = scheduler.run_merged_intervals(
            merged_intervals={snapshot: [interval]},
            deployability_index=DeployabilityIndex.all_deployable(),
            environment_naming_info=EnvironmentNamingInfo(),
            audit_only=True,
        )

    assert not errors and not skipped
    evaluator.evaluate.assert_not_called()
    evaluator.audit.assert_called_once()
    assert events == [("start", "audit_only", interval, 0), ("finish", "audit_only", interval, 0)]


def test_audit_only_dag_skips_audit_when_signal_removes_all_intervals(
    mocker: MockerFixture, make_snapshot
):
    snapshot = make_snapshot(
        SqlModel(
            name="model",
            query=parse_one("SELECT 1 AS id"),
            audits=[("not_null", {"columns": exp.to_column("id")})],
        )
    )
    scheduler = Scheduler(
        snapshots=[snapshot],
        snapshot_evaluator=mocker.Mock(),
        state_sync=mocker.Mock(),
        default_catalog=None,
    )

    dag = scheduler._dag(
        {snapshot: []},
        terminal_audit_snapshots={snapshot.name},
        audit_only=True,
    )

    assert not dag.graph


@pytest.mark.parametrize("blocking_failure", [False, True])
def test_audits_run_once_after_materialization_and_gate_intervals(
    mocker: MockerFixture, make_snapshot, blocking_failure: bool
):
    snapshot = make_snapshot(
        SqlModel(
            name="model",
            kind=IncrementalByTimeRangeKind(time_column=TimeColumn(column="ds"), batch_size=1),
            query=parse_one("SELECT 1 AS id, @end_ds AS ds"),
            audits=[("not_null", {"columns": exp.to_column("id")})],
        )
    )
    snapshot.categorize_as(SnapshotChangeCategory.BREAKING)

    events: t.List[str] = []
    evaluator = mocker.MagicMock()
    evaluator.get_snapshots_to_create.return_value = []
    evaluator.get_adapter.return_value.wap_enabled = False
    evaluator.evaluate.side_effect = lambda *args, **kwargs: events.append("evaluate")
    audit, audit_args = snapshot.node.audits_with_args[0]
    audit_result = AuditResult(
        audit=audit,
        audit_args=audit_args,
        model=snapshot.model,
        query=parse_one("SELECT 1"),
        count=1 if blocking_failure else 0,
        blocking=True,
    )

    def run_audit(*args, **kwargs):
        events.append("audit")
        return [audit_result]

    evaluator.audit.side_effect = run_audit
    state_sync = mocker.MagicMock()
    state_sync.add_snapshots_intervals.side_effect = lambda *args, **kwargs: events.append("commit")
    scheduler = Scheduler(
        snapshots=[snapshot],
        snapshot_evaluator=evaluator,
        state_sync=state_sync,
        console=mocker.MagicMock(),
        max_workers=2,
        default_catalog=None,
    )
    start = to_timestamp("2023-01-01")
    middle = to_timestamp("2023-01-02")
    end = to_timestamp("2023-01-03")

    errors, _ = scheduler.run_merged_intervals(
        merged_intervals={snapshot: [(start, end)]},
        deployability_index=DeployabilityIndex.all_deployable(),
        environment_naming_info=EnvironmentNamingInfo(),
        execution_time=end,
    )

    assert evaluator.evaluate.call_count == 2
    assert evaluator.audit.call_count == 1
    assert events[:2] == ["evaluate", "evaluate"]
    assert events[2] == "audit"
    assert evaluator.audit.call_args.kwargs["start"] == start
    assert evaluator.audit.call_args.kwargs["end"] == end
    if blocking_failure:
        assert len(errors) == 1
        state_sync.add_snapshots_intervals.assert_not_called()
        assert events == ["evaluate", "evaluate", "audit"]
    else:
        assert not errors
        state_sync.add_snapshots_intervals.assert_called_once()
        assert events == ["evaluate", "evaluate", "audit", "commit"]
        committed = state_sync.add_snapshots_intervals.call_args.args[0][0]
        assert committed.intervals == [(start, middle), (middle, end)]


def test_materialization_uses_one_wap_branch(mocker: MockerFixture, make_snapshot):
    snapshot = make_snapshot(
        SqlModel(
            name="model",
            kind=IncrementalByUniqueKeyKind(unique_key=["id"], batch_size=1),
            query=parse_one("SELECT 1 AS id"),
            audits=[("not_null", {"columns": exp.to_column("id")})],
        )
    )
    snapshot.categorize_as(SnapshotChangeCategory.BREAKING)

    events: t.List[str] = []
    evaluator = mocker.MagicMock()
    evaluator.get_snapshots_to_create.return_value = [snapshot]
    evaluator.get_adapter.return_value.wap_enabled = True
    evaluator.create_snapshot.side_effect = lambda *args, **kwargs: events.append("create")

    def evaluate(*args, **kwargs):
        events.append("evaluate")
        return kwargs["wap_id"]

    evaluator.evaluate.side_effect = evaluate
    evaluator.audit.side_effect = lambda *args, **kwargs: events.append("audit") or []
    evaluator.wap_publish_snapshot.side_effect = lambda *args, **kwargs: events.append("publish")
    scheduler = Scheduler(
        snapshots=[snapshot],
        snapshot_evaluator=evaluator,
        state_sync=mocker.MagicMock(),
        console=mocker.MagicMock(),
        max_workers=2,
        default_catalog=None,
    )
    start = to_timestamp("2023-01-01")
    end = to_timestamp("2023-01-03")

    errors, _ = scheduler.run_merged_intervals(
        merged_intervals={snapshot: [(start, end)]},
        deployability_index=DeployabilityIndex.all_deployable(),
        environment_naming_info=EnvironmentNamingInfo(),
        execution_time=end,
    )

    assert not errors
    assert events == ["create", "evaluate", "evaluate", "audit", "publish"]
    evaluator.create_snapshot.assert_called_once()
    first_batch, second_batch = evaluator.evaluate.call_args_list
    assert first_batch.kwargs["target_table_exists"] is True
    assert second_batch.kwargs["target_table_exists"] is True
    assert first_batch.kwargs["wap_id"] == second_batch.kwargs["wap_id"]
    assert evaluator.audit.call_args.kwargs["wap_id"] == first_batch.kwargs["wap_id"]
    assert evaluator.audit.call_args.kwargs["publish_wap"] is False
    evaluator.wap_publish_snapshot.assert_called_once_with(
        snapshot, first_batch.kwargs["wap_id"], DeployabilityIndex.all_deployable()
    )


def test_dag_multiple_chain_transitive_deps(mocker: MockerFixture, make_snapshot):
    # Create a more complex dependency graph:
    # A <- B <- D <- E
    # A <- C <- D <- E
    # Select A and E only
    snapshots = {}
    for name in ["a", "b", "c", "d", "e"]:
        snapshots[name] = make_snapshot(SqlModel(name=name, query=parse_one("SELECT 1 as id")))
        snapshots[name].categorize_as(SnapshotChangeCategory.BREAKING)

    # Set up dependencies
    snapshots["b"] = snapshots["b"].model_copy(update={"parents": (snapshots["a"].snapshot_id,)})
    snapshots["c"] = snapshots["c"].model_copy(update={"parents": (snapshots["a"].snapshot_id,)})
    snapshots["d"] = snapshots["d"].model_copy(
        update={"parents": (snapshots["b"].snapshot_id, snapshots["c"].snapshot_id)}
    )
    snapshots["e"] = snapshots["e"].model_copy(update={"parents": (snapshots["d"].snapshot_id,)})

    scheduler = Scheduler(
        snapshots=list(snapshots.values()),
        snapshot_evaluator=mocker.Mock(),
        state_sync=mocker.Mock(),
        default_catalog=None,
    )

    # Only provide intervals for A and E
    batched_intervals = {
        snapshots["a"]: [(to_timestamp("2023-01-01"), to_timestamp("2023-01-02"))],
        snapshots["e"]: [(to_timestamp("2023-01-01"), to_timestamp("2023-01-02"))],
    }

    # Create subdag including transitive dependencies
    full_dag = snapshots_to_dag(snapshots.values())

    dag = scheduler._dag(batched_intervals, snapshot_dag=full_dag)
    assert dag.graph == {
        EvaluateNode(
            snapshot_name='"a"',
            interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
            batch_index=0,
        ): set(),
        EvaluateNode(
            snapshot_name='"e"',
            interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
            batch_index=0,
        ): {
            EvaluateNode(
                snapshot_name='"a"',
                interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
                batch_index=0,
            )
        },
    }


def test_dag_upstream_dependency_caching_with_complex_diamond(mocker: MockerFixture, make_snapshot):
    r"""
    Test that the upstream dependency caching correctly handles a complex diamond dependency graph.

    Dependency graph:
            A (has intervals)
           / \
          B   C (no intervals - transitive)
         / \ / \
        D   E   F (no intervals - transitive)
         \ / \ /
          G   H (has intervals - selected)

    This creates multiple paths from G and H to A. Without caching, A's dependencies would be
    computed multiple times (once for each path). With caching, they should be computed once
    and reused.
    """
    snapshots = {}

    for name in ["a", "b", "c", "d", "e", "f", "g", "h"]:
        snapshots[name] = make_snapshot(SqlModel(name=name, query=parse_one("SELECT 1 as id")))
        snapshots[name].categorize_as(SnapshotChangeCategory.BREAKING)

    # A is the root
    snapshots["b"] = snapshots["b"].model_copy(update={"parents": (snapshots["a"].snapshot_id,)})
    snapshots["c"] = snapshots["c"].model_copy(update={"parents": (snapshots["a"].snapshot_id,)})

    # Middle layer: D, E, F depend on B and/or C
    snapshots["d"] = snapshots["d"].model_copy(update={"parents": (snapshots["b"].snapshot_id,)})
    snapshots["e"] = snapshots["e"].model_copy(
        update={"parents": (snapshots["b"].snapshot_id, snapshots["c"].snapshot_id)}
    )
    snapshots["f"] = snapshots["f"].model_copy(update={"parents": (snapshots["c"].snapshot_id,)})

    # Bottom layer: G and H depend on D/E and E/F respectively
    snapshots["g"] = snapshots["g"].model_copy(
        update={"parents": (snapshots["d"].snapshot_id, snapshots["e"].snapshot_id)}
    )
    snapshots["h"] = snapshots["h"].model_copy(
        update={"parents": (snapshots["e"].snapshot_id, snapshots["f"].snapshot_id)}
    )

    scheduler = Scheduler(
        snapshots=list(snapshots.values()),
        snapshot_evaluator=mocker.Mock(),
        state_sync=mocker.Mock(),
        default_catalog=None,
    )

    batched_intervals = {
        snapshots["a"]: [(to_timestamp("2023-01-01"), to_timestamp("2023-01-02"))],
        snapshots["g"]: [(to_timestamp("2023-01-01"), to_timestamp("2023-01-02"))],
        snapshots["h"]: [(to_timestamp("2023-01-01"), to_timestamp("2023-01-02"))],
    }

    full_dag = snapshots_to_dag(snapshots.values())
    dag = scheduler._dag(batched_intervals, snapshot_dag=full_dag)

    # Verify the DAG structure:
    # 1. A should be evaluated first (no dependencies)
    # 2. Both G and H should depend on A (through transitive dependencies)
    # 3. Transitive nodes (B, C, D, E, F) should not appear as separate evaluation nodes
    expected_a_node = EvaluateNode(
        snapshot_name='"a"',
        interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
        batch_index=0,
    )

    expected_g_node = EvaluateNode(
        snapshot_name='"g"',
        interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
        batch_index=0,
    )

    expected_h_node = EvaluateNode(
        snapshot_name='"h"',
        interval=(to_timestamp("2023-01-01"), to_timestamp("2023-01-02")),
        batch_index=0,
    )

    assert dag.graph == {
        expected_a_node: set(),
        expected_g_node: {expected_a_node},
        expected_h_node: {expected_a_node},
    }
