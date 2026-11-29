use std::{num::NonZeroU16, time::Duration};

use croner::{
    Cron,
    parser::{CronParser, Seconds, Year},
};
use jiff::{Timestamp, tz::TimeZone};
use thiserror::Error;
use time::{Duration as TimeDelta, OffsetDateTime};

use crate::{EnqueueRequest, ScheduleId, ScheduleName};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ScheduleDefinition {
    Interval { every: Duration },
    Cron { expression: String },
}

impl ScheduleDefinition {
    pub fn interval(every: Duration) -> Result<Self, ScheduleError> {
        interval_milliseconds(every)?;
        Ok(Self::Interval { every })
    }

    pub fn cron(expression: impl Into<String>) -> Result<Self, ScheduleError> {
        let expression = expression.into();
        parse_cron(&expression)?;
        Ok(Self::Cron { expression })
    }

    pub fn next_after(&self, after: OffsetDateTime) -> Result<OffsetDateTime, ScheduleError> {
        match self {
            Self::Interval { every } => after
                .checked_add(TimeDelta::try_from(*every).map_err(|_| ScheduleError::IntervalOutOfRange)?)
                .ok_or(ScheduleError::DateOutOfRange),
            Self::Cron { expression } => next_cron(&parse_cron(expression)?, after),
        }
    }

    /// Counts occurrences due in `first_due..=now`.
    ///
    /// An interval is arithmetic. A cron expression has to be walked, so the walk is capped: a
    /// schedule that missed more than `DUE_COUNT_LIMIT` occurrences reports the cap rather than
    /// spending unbounded time inside the materialization transaction.
    fn due_count(&self, first_due: OffsetDateTime, now: OffsetDateTime) -> Result<u64, ScheduleError> {
        match self {
            Self::Interval { every } => {
                let every_milliseconds = interval_milliseconds(*every)?;
                let elapsed_milliseconds = (now - first_due).whole_milliseconds().max(0);
                Ok(u64::try_from(elapsed_milliseconds / i128::from(every_milliseconds)).unwrap_or(0) + 1)
            }
            Self::Cron { .. } => {
                let mut count = 0_u64;
                let mut occurrence = first_due;
                while occurrence <= now && count < DUE_COUNT_LIMIT {
                    count += 1;
                    occurrence = self.next_after(occurrence)?;
                }
                Ok(count)
            }
        }
    }

    fn latest_due(&self, first_due: OffsetDateTime, now: OffsetDateTime) -> Result<OffsetDateTime, ScheduleError> {
        match self {
            Self::Interval { every } => {
                let every_milliseconds = interval_milliseconds(*every)?;
                let elapsed_milliseconds =
                    i64::try_from((now - first_due).whole_milliseconds()).map_err(|_| ScheduleError::DateOutOfRange)?;
                let intervals = elapsed_milliseconds / every_milliseconds;
                first_due
                    .checked_add(TimeDelta::milliseconds(intervals * every_milliseconds))
                    .ok_or(ScheduleError::DateOutOfRange)
            }
            Self::Cron { expression } => {
                let schedule = parse_cron(expression)?;
                let mut low = first_due.unix_timestamp().saturating_sub(1);
                let mut high = now.unix_timestamp().saturating_add(1);
                while low + 1 < high {
                    let middle = low + (high - low) / 2;
                    let middle =
                        OffsetDateTime::from_unix_timestamp(middle).map_err(|_| ScheduleError::DateOutOfRange)?;
                    let next = next_cron(&schedule, middle)?;
                    if next <= now {
                        low = middle.unix_timestamp();
                    } else {
                        high = middle.unix_timestamp();
                    }
                }
                let low = OffsetDateTime::from_unix_timestamp(low).map_err(|_| ScheduleError::DateOutOfRange)?;
                let next = next_cron(&schedule, low)?;
                if next <= now {
                    Ok(next)
                } else {
                    Err(ScheduleError::NoFutureOccurrence)
                }
            }
        }
    }

    pub fn materialize(
        &self,
        next_run_at: OffsetDateTime,
        now: OffsetDateTime,
        policy: MisfirePolicy,
    ) -> Result<Materialization, ScheduleError> {
        if next_run_at > now {
            return Ok(Materialization {
                occurrences: Vec::new(),
                next_run_at,
                skipped: 0,
            });
        }

        let occurrences = match policy {
            MisfirePolicy::Skip => vec![next_run_at],
            MisfirePolicy::Latest => vec![self.latest_due(next_run_at, now)?],
            MisfirePolicy::CatchUp { limit } => {
                let mut occurrences = Vec::with_capacity(usize::from(limit.get()));
                let mut occurrence = next_run_at;
                while occurrence <= now && occurrences.len() < usize::from(limit.get()) {
                    occurrences.push(occurrence);
                    occurrence = self.next_after(occurrence)?;
                }
                occurrences
            }
        };
        let due = self.due_count(next_run_at, now)?;
        Ok(Materialization {
            skipped: due.saturating_sub(occurrences.len() as u64),
            occurrences,
            next_run_at: self.next_after(now)?,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum MisfirePolicy {
    Skip,
    #[default]
    Latest,
    CatchUp {
        limit: NonZeroU16,
    },
}

#[derive(Clone, Debug)]
pub struct ScheduleConfig {
    pub id: ScheduleId,
    pub name: ScheduleName,
    pub definition: ScheduleDefinition,
    pub misfire_policy: MisfirePolicy,
    pub task: EnqueueRequest,
    pub start_at: Option<OffsetDateTime>,
}

impl ScheduleConfig {
    pub fn new(name: ScheduleName, definition: ScheduleDefinition, task: EnqueueRequest) -> Self {
        Self {
            id: ScheduleId::new(),
            name,
            definition,
            misfire_policy: MisfirePolicy::default(),
            task,
            start_at: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Schedule {
    pub config: ScheduleConfig,
    pub next_run_at: OffsetDateTime,
    pub paused_at: Option<OffsetDateTime>,
    pub created_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
}

/// Upper bound on the cron occurrences counted when reporting a missed window.
const DUE_COUNT_LIMIT: u64 = 10_000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Materialization {
    pub occurrences: Vec<OffsetDateTime>,
    pub next_run_at: OffsetDateTime,
    /// Due occurrences the misfire policy discarded, so a silent gap stays observable.
    pub skipped: u64,
}

#[derive(Debug, Error)]
pub enum ScheduleError {
    #[error("interval must be greater than zero")]
    ZeroInterval,
    #[error("interval must use whole-millisecond precision")]
    UnsupportedIntervalPrecision,
    #[error("interval exceeds the supported date range")]
    IntervalOutOfRange,
    #[error("cron expression must contain exactly six fields: second minute hour day-of-month month day-of-week")]
    InvalidCronFieldCount,
    #[error("invalid cron expression: {0}")]
    InvalidCron(String),
    #[error("schedule has no future occurrence")]
    NoFutureOccurrence,
    #[error("schedule date exceeds the supported range")]
    DateOutOfRange,
}

fn interval_milliseconds(every: Duration) -> Result<i64, ScheduleError> {
    if every.is_zero() {
        return Err(ScheduleError::ZeroInterval);
    }
    if !every.as_nanos().is_multiple_of(1_000_000) {
        return Err(ScheduleError::UnsupportedIntervalPrecision);
    }
    i64::try_from(every.as_millis()).map_err(|_| ScheduleError::IntervalOutOfRange)
}

fn parse_cron(expression: &str) -> Result<Cron, ScheduleError> {
    let mut fields: [&str; 6] = expression
        .split_whitespace()
        .collect::<Vec<_>>()
        .try_into()
        .map_err(|_| ScheduleError::InvalidCronFieldCount)?;
    // The old parser could consume a space inside a list or step, then use the
    // appended wildcard for the missing weekday (its year field was optional).
    let joined;
    if let Some(index) = fields.windows(2).position(|pair| {
        (pair[0].ends_with(',') && pair[1].starts_with(|ch: char| ch.is_ascii_alphanumeric()))
            || (pair[0].ends_with(|ch: char| ch.is_ascii_alphanumeric()) && pair[1].starts_with('/'))
    }) {
        joined = format!("{}{}", fields[index], fields[index + 1]);
        fields[index] = &joined;
        fields[index + 1..].rotate_left(1);
        fields[5] = "*";
    }
    let [second, minute, hour, day, month, weekday] = fields;
    let invalid = || ScheduleError::InvalidCron(expression.to_owned());
    let second = normalize_cron_field(second, 0, 59, &[]).ok_or_else(invalid)?;
    let minute = normalize_cron_field(minute, 0, 59, &[]).ok_or_else(invalid)?;
    let hour = normalize_cron_field(hour, 0, 23, &[]).ok_or_else(invalid)?;
    let day = normalize_cron_field(&day.replace('?', "*"), 1, 31, &[]).ok_or_else(invalid)?;
    let month = normalize_cron_field(
        month,
        1,
        12,
        &[
            "january",
            "february",
            "march",
            "april",
            "may",
            "june",
            "july",
            "august",
            "september",
            "october",
            "november",
            "december",
        ],
    )
    .ok_or_else(invalid)?;
    let weekday = normalize_cron_field(
        &weekday.replace('?', "*"),
        1,
        7,
        &[
            "sunday",
            "monday",
            "tuesday",
            "wednesday",
            "thursday",
            "friday",
            "saturday",
        ],
    )
    .ok_or_else(invalid)?;
    // Keep the original UTC dialect: Sunday is 1, both day fields must match,
    // and the implicit year field spans 1970 through 2100.
    CronParser::builder()
        .seconds(Seconds::Required)
        .year(Year::Required)
        .alternative_weekdays(true)
        .dom_and_dow(true)
        .build()
        .parse(&format!("{second} {minute} {hour} {day} {month} {weekday} 1970-2100"))
        .map_err(|error| ScheduleError::InvalidCron(error.to_string()))
}

fn normalize_cron_field(field: &str, min: u16, max: u16, names: &[&str]) -> Option<String> {
    let number = |value: &str| {
        let ordinal = value.parse::<u16>().ok()?;
        (value.bytes().all(|byte| byte.is_ascii_digit()) && (min..=max).contains(&ordinal)).then_some(ordinal)
    };
    let name = |value: &str| {
        let value = match value.to_ascii_lowercase().as_str() {
            "tues" => "tue",
            "thurs" => "thu",
            _ => value,
        };
        names.iter().zip(1..).find_map(|(full, ordinal)| {
            (value.eq_ignore_ascii_case(full) || value.eq_ignore_ascii_case(&full[..3])).then_some(ordinal)
        })
    };
    field
        .split(',')
        .map(|item| {
            let (range, step) = match item.split_once('/') {
                Some((range, step)) => {
                    if !step.bytes().all(|byte| byte.is_ascii_digit()) {
                        return None;
                    }
                    let step = step.parse::<u16>().ok()?;
                    if !(1..=max).contains(&step) {
                        return None;
                    }
                    (range, Some(step))
                }
                None => (item, None),
            };
            let (start, end) = if range == "*" {
                return Some(step.map_or_else(|| "*".to_owned(), |step| format!("*/{step}")));
            } else if let Some((start, end)) = range.split_once('-') {
                let bounds = || Some((number(start)?, number(end)?));
                bounds().or_else(|| Some((name(start)?, name(end)?)))?
            } else if let Some(step) = step {
                return Some(format!("{}-{max}/{step}", number(range)?));
            } else {
                return Some(number(range).or_else(|| name(range))?.to_string());
            };
            if start > end {
                return None;
            }
            Some(match step {
                Some(step) => format!("{start}-{end}/{step}"),
                None => format!("{start}-{end}"),
            })
        })
        .collect::<Option<Vec<_>>>()
        .map(|items| {
            // A bare wildcard covers the field, but validate the rest of the list too.
            if items.iter().any(|item| item == "*") {
                "*".to_owned()
            } else {
                items.join(",")
            }
        })
}

fn next_cron(schedule: &Cron, after: OffsetDateTime) -> Result<OffsetDateTime, ScheduleError> {
    let timestamp = Timestamp::from_second(after.unix_timestamp()).map_err(|_| ScheduleError::DateOutOfRange)?;
    let next = schedule
        .find_next_occurrence(&timestamp.to_zoned_datetime(TimeZone::UTC), false)
        .map_err(|_| ScheduleError::NoFutureOccurrence)?;
    OffsetDateTime::from_unix_timestamp(next.timestamp().as_second()).map_err(|_| ScheduleError::DateOutOfRange)
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU16, time::Duration};

    use super::{MisfirePolicy, ScheduleDefinition, ScheduleError};
    use time::macros::datetime;

    #[test]
    fn validates_interval_and_six_field_cron_definitions() {
        assert!(matches!(
            ScheduleDefinition::interval(Duration::ZERO),
            Err(ScheduleError::ZeroInterval)
        ));
        assert!(matches!(
            ScheduleDefinition::cron("0 * * * *"),
            Err(ScheduleError::InvalidCronFieldCount)
        ));
        assert!(matches!(
            ScheduleDefinition::cron("invalid * * * * *"),
            Err(ScheduleError::InvalidCron(_))
        ));
        assert!(matches!(
            ScheduleDefinition::cron("TZ=Europe/Madrid 0 */5 * * * *"),
            Err(ScheduleError::InvalidCronFieldCount)
        ));
        assert!(ScheduleDefinition::cron("0 */5 * * * *").is_ok());
    }

    #[test]
    fn interval_misfire_policies_are_bounded() {
        let definition = ScheduleDefinition::interval(Duration::from_secs(10)).unwrap();
        let first = datetime!(2026-01-01 00:00:00 UTC);
        let now = first + time::Duration::seconds(35);

        let skipped = definition.materialize(first, now, MisfirePolicy::Skip).unwrap();
        assert_eq!(skipped.occurrences, vec![first]);
        assert_eq!(skipped.next_run_at, first + time::Duration::seconds(45));

        let latest = definition.materialize(first, now, MisfirePolicy::Latest).unwrap();
        assert_eq!(latest.occurrences, vec![first + time::Duration::seconds(30)]);

        let caught_up = definition
            .materialize(
                first,
                now,
                MisfirePolicy::CatchUp {
                    limit: NonZeroU16::new(2).unwrap(),
                },
            )
            .unwrap();
        assert_eq!(caught_up.occurrences, vec![first, first + time::Duration::seconds(10)]);
        assert_eq!(caught_up.next_run_at, first + time::Duration::seconds(45));
    }

    #[test]
    fn cron_latest_finds_the_last_due_occurrence_without_scanning_backlog() {
        let definition = ScheduleDefinition::cron("0 */5 * * * *").unwrap();
        let first = datetime!(2026-01-01 00:00:00 UTC);
        let now = datetime!(2026-01-02 12:03:00 UTC);
        let materialized = definition.materialize(first, now, MisfirePolicy::Latest).unwrap();
        assert_eq!(materialized.occurrences, vec![datetime!(2026-01-02 12:00:00 UTC)]);
        assert_eq!(materialized.next_run_at, datetime!(2026-01-02 12:05:00 UTC));
    }

    #[test]
    fn future_schedule_is_not_materialized() {
        let definition = ScheduleDefinition::interval(Duration::from_secs(10)).unwrap();
        let now = datetime!(2026-01-01 00:00:00 UTC);
        let future = now + time::Duration::seconds(10);
        let materialized = definition.materialize(future, now, MisfirePolicy::Latest).unwrap();
        assert!(materialized.occurrences.is_empty());
        assert_eq!(materialized.next_run_at, future);
    }
}
