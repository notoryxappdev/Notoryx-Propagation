from notoryx_propagation.retry import RetryPolicy


def test_backoff_saturates_without_exponent_overflow():
    policy = RetryPolicy(
        max_attempts=1_000_001,
        base_delay_seconds=5,
        max_delay_seconds=300,
    )

    assert policy.delay(1_000_000) == 300


def test_backoff_handles_zero_delay_bounds():
    assert RetryPolicy(base_delay_seconds=0, max_delay_seconds=300).delay(10**6) == 0
    assert RetryPolicy(base_delay_seconds=5, max_delay_seconds=0).delay(10**6) == 0
