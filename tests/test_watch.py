from beautypipe.watch import Thresholds, diagnose


def sample(t, parts, produced, stored, dlq=0, throttled=None):
    """parts: {partition: (end, committed)}"""
    row = {
        "ts": 1000.0 + t,
        "partitions": {str(p): {"end": end, "committed": committed} for p, (end, committed) in parts.items()},
        "produced": produced,
        "stored": stored,
        "dead_lettered": dlq,
        "backlog": sum(end - committed for end, committed in parts.values()),
    }
    if throttled is not None:
        row["pg_throttled_usec"] = throttled
    return row


def run(seconds, parts_at, produced_at, stored_at, **kw):
    return [sample(t, parts_at(t), produced_at(t), stored_at(t), **{k: v(t) if callable(v) else v for k, v in kw.items()}) for t in range(seconds)]


TH = Thresholds(window_s=20, stuck_after_s=10)


def test_healthy_when_nothing_is_behind_and_everything_arrived():
    samples = run(30, lambda t: {0: (100 * t, 100 * t), 1: (100 * t, 100 * t)}, lambda t: 200 * t, lambda t: 200 * t)
    assert diagnose(samples, TH).cause == "healthy"


def test_slow_sink_when_every_partition_moves_and_backlog_grows():
    samples = run(30, lambda t: {0: (200 * t, 100 * t), 1: (200 * t, 100 * t)}, lambda t: 400 * t, lambda t: 200 * t)
    verdict = diagnose(samples, TH)
    assert verdict.cause == "slow-sink"
    assert all(f.ok for f in verdict.findings)


def test_stuck_partition_even_though_the_other_partition_keeps_moving():
    samples = run(30, lambda t: {0: (100 * t, 100 * t), 1: (100 * t, 50)}, lambda t: 200 * t, lambda t: 100 * t + 50)
    verdict = diagnose(samples, TH)
    assert verdict.cause == "stuck-partition"
    assert "partition 1 at offset 50" in verdict.findings[0].answer


def test_a_short_pause_is_not_a_stuck_partition():
    samples = run(8, lambda t: {0: (100 * t, 10)}, lambda t: 100 * t, lambda t: 10)
    assert diagnose(samples, TH).cause != "stuck-partition"


def test_starved_database_when_consumers_move_but_postgres_is_throttled():
    samples = run(
        30,
        lambda t: {0: (200 * t, 50 * t), 1: (200 * t, 50 * t)},
        lambda t: 400 * t,
        lambda t: 100 * t,
        throttled=lambda t: int(1.5e6 * t),
    )
    verdict = diagnose(samples, TH)
    assert verdict.cause == "starved-database"
    assert "throttled" in verdict.findings[1].answer


def test_lost_events_when_lag_is_zero_but_the_database_has_fewer_events():
    samples = run(30, lambda t: {0: (100 * t, 100 * t)}, lambda t: 100 * t, lambda t: 100 * t - min(t, 20))
    verdict = diagnose(samples, TH)
    assert verdict.cause == "lost-events"
    assert not verdict.findings[2].ok


def test_dead_lettered_events_count_as_accounted_for():
    samples = run(30, lambda t: {0: (100 * t, 100 * t)}, lambda t: 100 * t, lambda t: 100 * t - min(t, 20), dlq=lambda t: min(t, 20))
    assert diagnose(samples, TH).cause == "healthy"


def test_no_samples():
    assert diagnose([]).cause == "unknown"


def test_an_empty_topic_is_not_reported_as_healthy():
    samples = run(30, lambda t: {0: (0, 0)}, lambda t: 0, lambda t: 0)
    assert diagnose(samples, TH).cause == "unknown"
