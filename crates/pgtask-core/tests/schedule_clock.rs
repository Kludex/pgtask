use std::{num::NonZeroU16, time::Duration};

use pgtask_core::{MisfirePolicy, ScheduleDefinition, ScheduleError};
use time::macros::datetime;

#[test]
fn schedule_state_remains_ordered_when_database_time_moves_backward_and_forward() {
    let schedule = ScheduleDefinition::interval(Duration::from_mins(1)).unwrap();
    let first_due = datetime!(2026-08-15 12:00:00 UTC);

    let before_due = schedule
        .materialize(first_due, datetime!(2026-08-15 11:55:00 UTC), MisfirePolicy::Latest)
        .unwrap();
    assert!(before_due.occurrences.is_empty());
    assert_eq!(before_due.next_run_at, first_due);

    let forward = schedule
        .materialize(
            before_due.next_run_at,
            datetime!(2026-08-15 12:05:00 UTC),
            MisfirePolicy::Latest,
        )
        .unwrap();
    assert_eq!(forward.occurrences, [datetime!(2026-08-15 12:05:00 UTC)]);

    let backward = schedule
        .materialize(
            forward.next_run_at,
            datetime!(2026-08-15 12:03:00 UTC),
            MisfirePolicy::Latest,
        )
        .unwrap();
    assert!(backward.occurrences.is_empty());
    assert_eq!(backward.next_run_at, forward.next_run_at);

    let recovered = schedule
        .materialize(
            backward.next_run_at,
            datetime!(2026-08-15 12:10:00 UTC),
            MisfirePolicy::Latest,
        )
        .unwrap();
    assert_eq!(recovered.occurrences, [datetime!(2026-08-15 12:10:00 UTC)]);
    assert_eq!(recovered.next_run_at, datetime!(2026-08-15 12:11:00 UTC));
}

#[test]
fn every_misfire_policy_reports_the_occurrences_it_discarded() {
    let schedule = ScheduleDefinition::interval(Duration::from_mins(1)).unwrap();
    let first_due = datetime!(2026-08-15 12:00:00 UTC);
    // Ten minutes late, so eleven occurrences are due: 12:00 through 12:10.
    let now = datetime!(2026-08-15 12:10:00 UTC);

    let skip = schedule.materialize(first_due, now, MisfirePolicy::Skip).unwrap();
    assert_eq!(skip.occurrences.len(), 1);
    assert_eq!(skip.skipped, 10);

    let latest = schedule.materialize(first_due, now, MisfirePolicy::Latest).unwrap();
    assert_eq!(latest.occurrences.len(), 1);
    assert_eq!(latest.skipped, 10);

    let bounded = schedule
        .materialize(
            first_due,
            now,
            MisfirePolicy::CatchUp {
                limit: NonZeroU16::new(4).unwrap(),
            },
        )
        .unwrap();
    assert_eq!(bounded.occurrences.len(), 4);
    assert_eq!(bounded.skipped, 7);

    let complete = schedule
        .materialize(
            first_due,
            now,
            MisfirePolicy::CatchUp {
                limit: NonZeroU16::new(64).unwrap(),
            },
        )
        .unwrap();
    assert_eq!(complete.occurrences.len(), 11);
    assert_eq!(complete.skipped, 0, "a policy that keeps up discards nothing");

    let punctual = schedule
        .materialize(now, now - time::Duration::seconds(1), MisfirePolicy::Skip)
        .unwrap();
    assert!(punctual.occurrences.is_empty());
    assert_eq!(punctual.skipped, 0, "a schedule that is not due discards nothing");
}

#[test]
fn a_cron_schedule_reports_discarded_occurrences() {
    let schedule = ScheduleDefinition::cron("0 0 * * * *").unwrap();
    let first_due = datetime!(2026-08-15 00:00:00 UTC);
    let now = datetime!(2026-08-15 05:30:00 UTC);

    let latest = schedule.materialize(first_due, now, MisfirePolicy::Latest).unwrap();
    assert_eq!(latest.occurrences.len(), 1);
    assert_eq!(latest.skipped, 5, "00:00 through 05:00 are due, one is kept");

    // A stale cursor may no longer point at an occurrence of the schedule.
    assert!(matches!(
        schedule.materialize(datetime!(2026-08-15 05:15:00 UTC), now, MisfirePolicy::Latest),
        Err(ScheduleError::NoFutureOccurrence)
    ));
}

#[test]
fn stored_cron_expressions_keep_their_existing_utc_meaning() {
    // Both day fields must match. Numeric weekday 1 is Sunday.
    let after = datetime!(2026-01-01 00:00:00 UTC);
    let schedule = ScheduleDefinition::cron("0 0 0 13 * 1").unwrap();
    assert_eq!(schedule.next_after(after).unwrap(), datetime!(2026-09-13 00:00:00 UTC));

    let schedule = ScheduleDefinition::cron("0 5-26/10 * * * *").unwrap();
    assert_eq!(
        schedule.next_after(datetime!(2026-01-01 00:25:00.500 UTC)).unwrap(),
        datetime!(2026-01-01 01:05:00 UTC)
    );
    assert!(matches!(
        schedule.next_after(datetime!(2100-12-31 23:59:59 UTC)),
        Err(ScheduleError::NoFutureOccurrence)
    ));

    // A lone start with a step runs to the end of its field, `?` stands for `*` in the day fields,
    // and months and weekdays take their three-letter names.
    for (expression, expected) in [
        ("0 5/15 * * * *", datetime!(2026-01-01 00:05:00 UTC)),
        ("0 50/15 * * * *", datetime!(2026-01-01 00:50:00 UTC)),
        ("0 0 12 ? JAN-mar Mon", datetime!(2026-01-05 12:00:00 UTC)),
    ] {
        let schedule = ScheduleDefinition::cron(expression).unwrap();
        assert_eq!(schedule.next_after(after).unwrap(), expected, "{expression}");
    }
    let schedule = ScheduleDefinition::cron("0 50/15 * * * *").unwrap();
    assert_eq!(
        schedule.next_after(datetime!(2026-01-01 00:50:00 UTC)).unwrap(),
        datetime!(2026-01-01 01:50:00 UTC)
    );

    for expression in ["0 0 0 * * 0", "0 0 0 * * 8", "0 */0 * * * *", "0 ? * * * *"] {
        assert!(
            matches!(ScheduleDefinition::cron(expression), Err(ScheduleError::InvalidCron(_))),
            "{expression}"
        );
    }
}

#[test]
fn spellings_only_the_old_parser_accepted_are_refused() {
    for expression in [
        // A full name, and the two longer abbreviations.
        "0 0 0 * january *",
        "0 0 0 * * monday",
        "0 0 0 * * tues",
        "0 0 0 * * thurs",
        // A wildcard inside a list.
        "0 0 1,* * * *",
        "0 0 0 * * ?,1",
        // A space inside a field. The old parser joined the halves; read as two fields they would
        // be valid and mean something else.
        "1, 0 0 * * *",
        "0 0 1 ,2 * *",
        "0 0 0 /5 * *",
        "0 0 1- 5 * *",
        "0 0 0 1,,15 * *",
    ] {
        assert!(
            matches!(ScheduleDefinition::cron(expression), Err(ScheduleError::InvalidCron(_))),
            "{expression}"
        );
    }
}

#[test]
fn a_fractional_millisecond_interval_is_rejected() {
    for interval in [Duration::from_micros(500), Duration::from_micros(1_500)] {
        let error = ScheduleDefinition::interval(interval).unwrap_err();
        assert!(matches!(error, ScheduleError::UnsupportedIntervalPrecision));

        let schedule = ScheduleDefinition::Interval { every: interval };
        let now = datetime!(2026-08-15 12:00:00 UTC);
        let error = schedule.materialize(now, now, MisfirePolicy::Latest).unwrap_err();
        assert!(matches!(error, ScheduleError::UnsupportedIntervalPrecision));
    }
}
