//! Serde for task timestamps as RFC 3339 UTC strings.
//!
//! Fractional seconds keep Chrono's widths; Python 3.10 requires three or six digits for
//! the millisecond and microsecond timestamps returned by PostgreSQL.

use serde::{Serialize, Serializer, ser::Error};
use time::{OffsetDateTime, UtcOffset, macros::format_description};

pub(crate) use time::serde::rfc3339::deserialize;

pub(crate) fn serialize<S: Serializer>(value: &OffsetDateTime, serializer: S) -> Result<S::Ok, S::Error> {
    format(*value).map_err(S::Error::custom)?.serialize(serializer)
}

fn format(value: OffsetDateTime) -> Result<String, time::error::Format> {
    let value = value.to_offset(UtcOffset::UTC);
    let nanos = value.nanosecond();
    let description = if nanos == 0 {
        format_description!("[year]-[month]-[day]T[hour]:[minute]:[second]Z")
    } else if nanos.is_multiple_of(1_000_000) {
        format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z")
    } else if nanos.is_multiple_of(1_000) {
        format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:6]Z")
    } else {
        format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:9]Z")
    };
    value.format(description)
}

pub(crate) mod option {
    use super::{Error, OffsetDateTime, Serialize, Serializer};

    pub(crate) use time::serde::rfc3339::option::deserialize;

    #[allow(clippy::ref_option, reason = "Serde passes a reference to the field")]
    pub(crate) fn serialize<S: Serializer>(value: &Option<OffsetDateTime>, serializer: S) -> Result<S::Ok, S::Error> {
        value
            .map(super::format)
            .transpose()
            .map_err(S::Error::custom)?
            .serialize(serializer)
    }
}
