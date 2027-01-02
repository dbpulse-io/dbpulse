//! JSON pulse records and UTC timestamp formatting.
#[cfg(test)]
mod tests;

use crate::timing::Sample;
use ::time::{
    OffsetDateTime, format_description::StaticFormatDescription, macros::format_description,
};
use serde::{Deserialize, Serialize};

const LOG_TIMESTAMP: StaticFormatDescription =
    format_description!("[year]-[month]-[day]T[hour]:[minute]:[second]Z");
const PULSE_TIMESTAMP: StaticFormatDescription =
    format_description!("[year]-[month]-[day]T[hour]:[minute]:[second]");

/// Current UTC time as RFC 3339 with whole seconds and a `Z` suffix.
///
/// Formatting only fails for years outside 0..=9999, which a real clock never
/// reports; an empty stamp is the fallback rather than a panic.
pub(super) fn now_rfc3339_secs() -> String {
    OffsetDateTime::now_utc()
        .format(LOG_TIMESTAMP)
        .unwrap_or_default()
}

/// UTC RFC 3339 stamp for the `time` field of a pulse record: `+00:00` offset
/// and a 3, 6 or 9 digit fraction only when the instant has one.
pub(super) fn format_rfc3339(now: OffsetDateTime) -> String {
    let fraction = match now.nanosecond() {
        0 => String::new(),
        n if n % 1_000_000 == 0 => format!(".{:03}", n / 1_000_000),
        n if n % 1_000 == 0 => format!(".{:06}", n / 1_000),
        n => format!(".{n:09}"),
    };
    let seconds = now.format(PULSE_TIMESTAMP).unwrap_or_default();
    format!("{seconds}{fraction}+00:00")
}

#[derive(Serialize, Deserialize, Debug, Default)]
pub(super) struct Pulse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) operations: Option<Vec<Sample>>,
    pub(super) runtime_ms: i64,
    pub(super) time: String,
    pub(super) version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) uptime_seconds: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) tls_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) tls_cipher: Option<String>,
    /// Read-only state, previously conveyed by appending text to `version`.
    // `default` keeps older pulse lines (written before this field existed)
    // deserializable.
    #[serde(default, skip_serializing_if = "is_false")]
    pub(super) read_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) read_only_reason: Option<String>,
}

// serde's skip_serializing_if requires fn(&T) -> bool.
#[allow(clippy::trivially_copy_pass_by_ref)]
#[inline]
const fn is_false(value: &bool) -> bool {
    !*value
}
