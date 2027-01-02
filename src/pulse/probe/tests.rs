//! Verify probe cadence, deadline bounds, and error reporting.

use super::*;

#[test]
fn test_remaining_sleep_duration_preserves_subsecond_interval() {
    let wait_time = Duration::seconds(1);
    let runtime = Duration::milliseconds(250);

    let remaining = remaining_sleep_duration(wait_time, runtime);
    assert_eq!(remaining, std::time::Duration::from_millis(750));
}

#[test]
fn test_remaining_sleep_duration_one_millisecond_remainder() {
    // Regression test for `-i 1`: runtime just under 1s must still sleep.
    let wait_time = Duration::seconds(1);
    let runtime = Duration::milliseconds(999);

    let remaining = remaining_sleep_duration(wait_time, runtime);
    assert_eq!(remaining, std::time::Duration::from_millis(1));
}

#[test]
fn test_remaining_sleep_duration_subsecond_remainder_for_longer_interval() {
    let wait_time = Duration::seconds(2);
    let runtime = Duration::milliseconds(1500);

    let remaining = remaining_sleep_duration(wait_time, runtime);
    assert_eq!(remaining, std::time::Duration::from_millis(500));
}

#[test]
fn test_remaining_sleep_duration_floors_when_runtime_exceeds_interval() {
    // Regression: an overrunning check used to skip the sleep entirely,
    // turning the loop into a hot loop against an already-struggling
    // database. It must always back off by at least MIN_SLEEP.
    let wait_time = Duration::seconds(1);
    let runtime = Duration::milliseconds(1200);

    assert_eq!(remaining_sleep_duration(wait_time, runtime), MIN_SLEEP);
}

#[test]
fn test_remaining_sleep_duration_floors_when_runtime_matches_interval() {
    let wait_time = Duration::seconds(1);
    let runtime = Duration::seconds(1);

    assert_eq!(remaining_sleep_duration(wait_time, runtime), MIN_SLEEP);
}

#[test]
fn test_remaining_sleep_duration_never_returns_zero() {
    // Whatever the interval and however long the check took, the loop must
    // never spin without pausing.
    for every in [1_u16, 5, 30, 3600] {
        for runtime_ms in [0_i64, 1, 999, 1_000, 60_000, 7_200_000] {
            let sleep = remaining_sleep_duration(
                Duration::seconds(every.into()),
                Duration::milliseconds(runtime_ms),
            );
            assert!(
                !sleep.is_zero(),
                "every={every}s runtime={runtime_ms}ms produced a zero sleep"
            );
        }
    }
}

#[test]
fn test_check_timeout_is_never_below_statement_timeout() {
    // The server-side statement timeout is 5s; a shorter client deadline
    // would cut off statements that would have failed on their own terms.
    assert_eq!(check_timeout(1), std::time::Duration::from_secs(5));
    assert_eq!(check_timeout(5), std::time::Duration::from_secs(5));
}

#[test]
fn test_check_timeout_tracks_the_interval() {
    // A check must never outlast its own cycle.
    assert_eq!(check_timeout(30), std::time::Duration::from_secs(30));
    assert_eq!(check_timeout(600), std::time::Duration::from_secs(600));
}
